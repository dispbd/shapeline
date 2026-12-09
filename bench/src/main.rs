//! Load generator for any service that speaks Electric's shape protocol (shapeline, Electric).
//!
//! It runs outside the service and outside the app, so it measures the sync engine alone:
//!
//! 1. CLIENTS live clients follow SHAPES shapes (`owner = $1`), CLIENTS / SHAPES clients per shape.
//! 2. Fan-out: FANOUT sequential inserts; for each, the time from commit until every client of its shape has it.
//! 3. Load: WRITERS connections insert for SECONDS (at RATE inserts/s in all, if set) while the clients listen;
//!    inserts per second, and the time
//!    from commit until every client of the shape has a sample of those rows.
//!
//! The service's memory is sampled when SERVER_PID is set. Everything is configured by environment variables.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::Notify;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

#[derive(Default)]
struct Seen {
    /// title → (clients that have it, when the last one got it)
    rows: Mutex<HashMap<String, (usize, Instant)>>,
    changed: Notify,
    responses: AtomicU64,
    refetches: AtomicU64,
    errors: AtomicU64,
}

impl Seen {
    fn record(&self, title: &str, at: Instant) {
        let mut rows = self.rows.lock();
        let e = rows.entry(title.to_owned()).or_insert((0, at));
        e.0 += 1;
        e.1 = at;
        drop(rows);
        self.changed.notify_waiters();
    }

    /// Waits until `n` clients have `title`; returns when the last one got it.
    async fn all(&self, title: &str, n: usize, timeout: Duration) -> Option<Instant> {
        let end = Instant::now() + timeout;
        loop {
            let wait = self.changed.notified();
            if let Some(&(c, at)) = self.rows.lock().get(title) {
                if c >= n {
                    return Some(at);
                }
            }
            let left = end.checked_duration_since(Instant::now())?;
            let _ = tokio::time::timeout(left.min(Duration::from_millis(50)), wait).await;
        }
    }
}

struct Target {
    http: reqwest::Client,
    url: String,
    table: String,
    secret: Option<String>,
}

/// Follows one shape until `stop`, recording each title it receives.
async fn client(t: Arc<Target>, owner: String, seen: Arc<Seen>, loaded: tokio::sync::mpsc::UnboundedSender<()>, stop: Arc<AtomicBool>) {
    let mut offset = "-1".to_string();
    let mut handle: Option<String> = None;
    let mut cursor: Option<String> = None;
    let mut live = false;
    let mut announced = false;
    while !stop.load(Ordering::Relaxed) {
        let mut q: Vec<(&str, String)> = vec![
            ("table", t.table.clone()),
            ("where", "\"owner\" = $1".into()),
            ("params[1]", owner.clone()),
            ("offset", offset.clone()),
        ];
        if let Some(h) = &handle {
            q.push(("handle", h.clone()));
        }
        if live {
            q.push(("live", "true".into()));
            if let Some(c) = &cursor {
                q.push(("cursor", c.clone()));
            }
        }
        if let Some(s) = &t.secret {
            q.push(("secret", s.clone()));
        }
        let res = match t.http.get(format!("{}/v1/shape", t.url)).query(&q).send().await {
            Ok(r) => r,
            Err(e) => {
                // A pooled keep-alive connection the server has just closed: try again on a new one.
                if seen.errors.fetch_add(1, Ordering::Relaxed) < 1 && std::env::var("VERBOSE").is_ok() {
                    eprintln!("request failed: {e:?}");
                }
                continue;
            }
        };
        seen.responses.fetch_add(1, Ordering::Relaxed);
        if res.status() == 409 {
            seen.refetches.fetch_add(1, Ordering::Relaxed);
            (offset, handle, live) = ("-1".into(), None, false);
            continue;
        }
        if !res.status().is_success() {
            if seen.errors.fetch_add(1, Ordering::Relaxed) < 3 {
                let status = res.status();
                eprintln!("{status}: {}", res.text().await.unwrap_or_default().chars().take(300).collect::<String>());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        let h = res.headers();
        let get = |k: &str| h.get(k).and_then(|v| v.to_str().ok()).map(str::to_owned);
        handle = get("electric-handle").or(handle);
        offset = get("electric-offset").unwrap_or(offset);
        cursor = get("electric-cursor").or(cursor);
        let up_to_date = h.contains_key("electric-up-to-date");
        let body: Value = match res.json().await {
            Ok(b) => b,
            Err(_) => continue,
        };
        let now = Instant::now();
        for m in body.as_array().into_iter().flatten() {
            if let Some(title) = m.pointer("/value/title").and_then(Value::as_str) {
                seen.record(title, now);
            }
        }
        if up_to_date {
            live = true;
            if !announced {
                announced = true;
                let _ = loaded.send(());
            }
        }
    }
}

fn pct(xs: &mut [f64], p: usize) -> f64 {
    if xs.is_empty() {
        return f64::NAN;
    }
    xs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    xs[(xs.len() * p / 100).min(xs.len() - 1)]
}

fn rss_kb(pid: u32) -> Option<u64> {
    let s = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    s.lines().find(|l| l.starts_with("VmRSS:"))?.split_whitespace().nth(1)?.parse().ok()
}

#[tokio::main]
async fn main() -> Result<()> {
    let name: String = env("NAME", "service".to_string());
    let url: String = env("SYNC_URL", "http://localhost:3100".to_string());
    let db: String = env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/postgres".to_string());
    let clients: usize = env("CLIENTS", 100);
    let shapes: usize = env("SHAPES", 10);
    let writers: usize = env("WRITERS", 8);
    let seconds: u64 = env("SECONDS", 5);
    let fanout: usize = env("FANOUT", 50);
    // Inserts per second for all writers together; 0 = as fast as they can.
    let rate: f64 = env("RATE", 0.0);
    let server_pid: Option<u32> = std::env::var("SERVER_PID").ok().and_then(|p| p.parse().ok());
    let per_shape = clients / shapes;

    let connect = || async {
        let (c, conn) = tokio_postgres::connect(&db, tokio_postgres::NoTls).await.context("DATABASE_URL")?;
        tokio::spawn(conn);
        anyhow::Ok(c)
    };
    let admin = connect().await?;
    let table = format!("bench_{}", std::process::id());
    admin
        .batch_execute(&format!(
            "create table {table} (id bigint primary key, owner text not null, title text not null)"
        ))
        .await?;
    // Some rows to load, so first loads aren't empty.
    admin
        .batch_execute(&format!(
            "insert into {table} select g, 'o' || (g % {shapes}), 'seed-' || g from generate_series(1, 1000) g"
        ))
        .await?;

    let peak = Arc::new(AtomicU64::new(0));
    let sampling = Arc::new(AtomicBool::new(true));
    if let Some(pid) = server_pid {
        let (peak, sampling) = (peak.clone(), sampling.clone());
        tokio::spawn(async move {
            while sampling.load(Ordering::Relaxed) {
                if let Some(kb) = rss_kb(pid) {
                    peak.fetch_max(kb, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
    }

    let target = Arc::new(Target {
        http: reqwest::Client::builder().pool_max_idle_per_host(clients + 64).tcp_nodelay(true).build()?,
        url,
        table: table.clone(),
        secret: std::env::var("SECRET").ok(),
    });
    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicBool::new(false));
    let (loaded, mut loads) = tokio::sync::mpsc::unbounded_channel();
    let started = Instant::now();
    let mut tasks = vec![];
    for c in 0..clients {
        tasks.push(tokio::spawn(client(
            target.clone(),
            format!("o{}", c % shapes),
            seen.clone(),
            loaded.clone(),
            stop.clone(),
        )));
    }
    for _ in 0..clients {
        tokio::time::timeout(Duration::from_secs(120), loads.recv())
            .await
            .context("clients didn't load their shapes within 120 s")?;
    }
    let load_time = started.elapsed();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let rss_idle = server_pid.and_then(rss_kb);

    // Fan-out: one insert at a time.
    let mut id: i64 = 1_000_000;
    let mut fan = vec![];
    let mut missed = 0;
    for i in 0..fanout {
        id += 1;
        let title = format!("fan-{i}");
        admin
            .execute(&format!("insert into {table} values ($1, $2, $3)"), &[&id, &format!("o{}", i % shapes), &title])
            .await?;
        let committed = Instant::now();
        match seen.all(&title, per_shape, Duration::from_secs(10)).await {
            Some(at) => fan.push(at.saturating_duration_since(committed).as_secs_f64() * 1000.0),
            None => missed += 1,
        }
    }

    // Load: writers for SECONDS while the clients listen; every 20th row is timed.
    let commits = Arc::new(AtomicU64::new(0));
    let sampled = Arc::new(Mutex::new(Vec::<(String, Instant)>::new()));
    let end = Instant::now() + Duration::from_secs(seconds);
    // Writers get a runtime of their own, so thousands of busy clients don't hold them back.
    let writer_rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
    let mut ws = vec![];
    for w in 0..writers {
        let (commits, sampled, table, db) = (commits.clone(), sampled.clone(), table.clone(), db.clone());
        ws.push(writer_rt.spawn(async move {
            let (c, conn) = tokio_postgres::connect(&db, tokio_postgres::NoTls).await?;
            tokio::spawn(conn);
            let stmt = c.prepare(&format!("insert into {table} values ($1, $2, $3)")).await?;
            let mut n: i64 = 0;
            let start = Instant::now();
            while Instant::now() < end {
                if rate > 0.0 {
                    let due = start + Duration::from_secs_f64(n as f64 * writers as f64 / rate);
                    tokio::time::sleep_until(due.into()).await;
                }
                let row = 10_000_000 + w as i64 * 10_000_000 + n;
                let title = format!("w-{row}");
                c.execute(&stmt, &[&row, &format!("o{}", n as usize % shapes), &title]).await?;
                if n % 20 == 0 {
                    sampled.lock().push((title, Instant::now()));
                }
                commits.fetch_add(1, Ordering::Relaxed);
                n += 1;
            }
            anyhow::Ok(())
        }));
    }
    for w in ws {
        w.await??;
    }
    writer_rt.shutdown_background();
    let tps = commits.load(Ordering::Relaxed) as f64 / seconds as f64;
    let mut lag = vec![];
    let mut lag_missed = 0;
    // Ten seconds after the writers stop, what hasn't arrived counts as missed.
    let deadline = Instant::now() + Duration::from_secs(10);
    let samples = sampled.lock().clone();
    for (title, committed) in samples {
        match seen.all(&title, per_shape, deadline.saturating_duration_since(Instant::now())).await {
            Some(at) => lag.push(at.saturating_duration_since(committed).as_secs_f64() * 1000.0),
            None => lag_missed += 1,
        }
    }

    sampling.store(false, Ordering::Relaxed);
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        t.abort();
    }
    admin.batch_execute(&format!("drop table {table}")).await?;

    let mb = |kb: u64| format!("{:.0} MB", kb as f64 / 1024.0);
    println!(
        "| {name} | {clients} | {:.1} s | {:.1} / {:.1} ms{} | {:.0} | {:.1} / {:.1} ms{} | {} | {} | {} / {} |",
        load_time.as_secs_f64(),
        pct(&mut fan, 50),
        pct(&mut fan, 95),
        if missed > 0 { format!(" ({missed} missed)") } else { String::new() },
        tps,
        pct(&mut lag, 50),
        pct(&mut lag, 95),
        if lag_missed > 0 { format!(" ({lag_missed} missed)") } else { String::new() },
        rss_idle.map(mb).unwrap_or_default(),
        server_pid.map(|_| mb(peak.load(Ordering::Relaxed))).unwrap_or_default(),
        seen.refetches.load(Ordering::Relaxed),
        seen.errors.load(Ordering::Relaxed),
    );
    Ok(())
}
