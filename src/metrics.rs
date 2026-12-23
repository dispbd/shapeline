//! `GET /metrics`, in Prometheus's text format: what an operator needs to see that shapeline keeps up (the
//! stream, the logs kept, the requests) and what it costs the database (the slot's WAL, from the source).

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use parking_lot::Mutex;

use crate::shape::Shapes;

/// Upper bounds of the first load histogram, in seconds.
const BUCKETS: [f64; 12] = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0];

/// What requests did, counted as they end.
#[derive(Default)]
pub struct Metrics {
    /// By kind (`first_load`, `catch_up`, `live`) and status code.
    requests: Mutex<BTreeMap<(&'static str, u16), u64>>,
    /// Live requests waiting now.
    pub live: AtomicI64,
    first_load_buckets: [AtomicU64; BUCKETS.len()],
    first_load_count: AtomicU64,
    first_load_micros: AtomicU64,
    /// Parts of first loads answered from memory (kept for the shape's clients) and read from the database.
    parts_kept: AtomicU64,
    parts_read: AtomicU64,
    /// First loads that joined a shape's shared load.
    shared_loads: AtomicU64,
}

impl Metrics {
    pub fn request(&self, kind: &'static str, status: u16) {
        *self.requests.lock().entry((kind, status)).or_default() += 1;
    }

    pub fn first_load(&self, took: Duration) {
        let s = took.as_secs_f64();
        for (b, n) in BUCKETS.iter().zip(&self.first_load_buckets) {
            if s <= *b {
                n.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.first_load_count.fetch_add(1, Ordering::Relaxed);
        self.first_load_micros.fetch_add(took.as_micros() as u64, Ordering::Relaxed);
    }

    pub fn part(&self, kept: bool) {
        if kept { &self.parts_kept } else { &self.parts_read }.fetch_add(1, Ordering::Relaxed);
    }

    pub fn shared_load(&self) {
        self.shared_loads.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a live request while it waits.
    pub fn waiting(&self) -> Waiting<'_> {
        self.live.fetch_add(1, Ordering::Relaxed);
        Waiting(self)
    }
}

pub struct Waiting<'a>(&'a Metrics);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.live.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A gauge or counter without labels.
pub fn sample(out: &mut String, name: &str, kind: &str, help: &str, value: f64) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}");
}

pub async fn handle(State(s): State<Arc<Shapes>>) -> impl IntoResponse {
    let mut out = String::new();
    let e = &s.engine;
    let m = &s.metrics;
    sample(
        &mut out,
        "shapeline_ready",
        "gauge",
        "1 once the stream has caught up with the database.",
        f64::from(u8::from(*e.ready.borrow())),
    );
    sample(
        &mut out,
        "shapeline_replication_failing",
        "gauge",
        "1 while the stream is down and being reconnected.",
        f64::from(u8::from(e.failing())),
    );
    let stats = e.stats();
    sample(
        &mut out,
        "shapeline_replication_position",
        "gauge",
        "Every change up to this position has arrived (a Postgres LSN, or a MongoDB cluster time as seconds << 32 | increment).",
        stats.head as f64,
    );
    sample(&mut out, "shapeline_tables", "gauge", "Tables (collections) followed.", stats.tables as f64);
    sample(
        &mut out,
        "shapeline_changes_kept",
        "gauge",
        "Changes kept in memory, over all tables.",
        stats.changes as f64,
    );
    sample(
        &mut out,
        "shapeline_oldest_change_age_seconds",
        "gauge",
        "Age of the oldest change kept; clients further behind load their shapes again.",
        stats.oldest.map_or(0.0, |d| d.as_secs_f64()),
    );
    sample(
        &mut out,
        "shapeline_shapes",
        "gauge",
        "Shape logs kept (shapes asked for in the last 5 minutes).",
        s.shape_count() as f64,
    );
    sample(
        &mut out,
        "shapeline_live_requests",
        "gauge",
        "Live requests waiting for a change.",
        m.live.load(Ordering::Relaxed) as f64,
    );

    let _ = writeln!(
        out,
        "# HELP shapeline_requests_total Shape requests answered, by kind and status.\n# TYPE shapeline_requests_total counter"
    );
    for ((kind, status), n) in m.requests.lock().iter() {
        let _ = writeln!(out, "shapeline_requests_total{{kind=\"{kind}\",status=\"{status}\"}} {n}");
    }

    let name = "shapeline_first_load_duration_seconds";
    let _ = writeln!(out, "# HELP {name} Time to read and answer a first load.\n# TYPE {name} histogram");
    for (b, n) in BUCKETS.iter().zip(&m.first_load_buckets) {
        let _ = writeln!(out, "{name}_bucket{{le=\"{b}\"}} {}", n.load(Ordering::Relaxed));
    }
    let count = m.first_load_count.load(Ordering::Relaxed);
    let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {count}");
    let _ = writeln!(out, "{name}_sum {}", m.first_load_micros.load(Ordering::Relaxed) as f64 / 1e6);
    let _ = writeln!(out, "{name}_count {count}");

    let name = "shapeline_first_load_parts_total";
    let _ = writeln!(
        out,
        "# HELP {name} Parts of first loads answered, from memory (kept for the shape's next clients) or read from the database.\n# TYPE {name} counter"
    );
    let _ = writeln!(out, "{name}{{from=\"memory\"}} {}", m.parts_kept.load(Ordering::Relaxed));
    let _ = writeln!(out, "{name}{{from=\"database\"}} {}", m.parts_read.load(Ordering::Relaxed));
    sample(
        &mut out,
        "shapeline_first_loads_shared_total",
        "counter",
        "First loads that joined the load of another client of the shape instead of reading the database.",
        m.shared_loads.load(Ordering::Relaxed) as f64,
    );
    sample(
        &mut out,
        "shapeline_first_load_kept_bytes",
        "gauge",
        "Bytes of first load parts kept for the next clients of their shapes (at most SNAPSHOT_MAX_MB).",
        s.first_loads.bytes() as f64,
    );

    if let Some(rss) = resident_memory() {
        sample(&mut out, "process_resident_memory_bytes", "gauge", "Resident memory size in bytes.", rss as f64);
    }
    e.source.metrics(e, &mut out).await;
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], out)
}

/// From /proc on Linux; `None` elsewhere.
fn resident_memory() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let kb = status
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))?
        .trim()
        .strip_suffix("kB")?
        .trim()
        .parse::<u64>()
        .ok()?;
    Some(kb * 1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_buckets_are_cumulative() {
        let m = Metrics::default();
        m.first_load(Duration::from_millis(7));
        m.first_load(Duration::from_millis(300));
        let at = |le: f64| m.first_load_buckets[BUCKETS.iter().position(|b| *b == le).unwrap()].load(Ordering::Relaxed);
        assert_eq!((at(0.005), at(0.01), at(0.25), at(0.5), at(30.0)), (0, 1, 1, 2, 2));
        let w = m.waiting();
        assert_eq!(m.live.load(Ordering::Relaxed), 1);
        drop(w);
        assert_eq!(m.live.load(Ordering::Relaxed), 0);
    }
}
