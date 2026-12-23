//! First loads of a big shape, for any service that speaks Electric's shape protocol.
//!
//! 1. Seeds a table of ROWS rows (about 150 bytes of JSON each).
//! 2. Cold: one client loads the whole table, following the parts of the load until it is up to date.
//! 3. Warm: CLIENTS clients load the same shape at once, which the service now has.
//!
//! Each client checks that it got every row. The service's memory is sampled when SERVER_PID is set.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde::de::IgnoredAny;
use serde::Deserialize;

#[derive(Deserialize)]
struct Message {
    value: Option<IgnoredAny>,
}

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn rss_kb(pid: u32) -> Option<u64> {
    let s = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = s.lines().find(|l| l.starts_with("VmRSS:"))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

fn pct(v: &mut [f64], p: usize) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() - 1) * p / 100).min(v.len() - 1)]
}

/// Loads the shape from offset -1 until up to date; returns the rows and bytes received.
async fn load(http: reqwest::Client, url: String, table: String, errors: Arc<AtomicU64>) -> Result<(usize, usize)> {
    let mut offset = "-1".to_string();
    let mut handle: Option<String> = None;
    let (mut rows, mut bytes) = (0, 0);
    loop {
        let mut q = vec![("table", table.clone()), ("offset", offset.clone())];
        if let Some(h) = &handle {
            q.push(("handle", h.clone()));
        }
        let res = match http.get(format!("{url}/v1/shape")).query(&q).send().await {
            Ok(r) => r,
            Err(e) => {
                if errors.fetch_add(1, Ordering::Relaxed) < 3 {
                    eprintln!("request failed: {e}");
                }
                continue;
            }
        };
        if res.status() == 409 {
            if errors.fetch_add(1, Ordering::Relaxed) < 3 {
                eprintln!("409 at offset {offset}");
            }
            (offset, handle, rows) = ("-1".into(), None, 0);
            continue;
        }
        if !res.status().is_success() {
            if errors.fetch_add(1, Ordering::Relaxed) < 3 {
                eprintln!("{} at offset {offset}", res.status());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        let h = res.headers();
        let get = |k: &str| h.get(k).and_then(|v| v.to_str().ok()).map(str::to_owned);
        handle = get("electric-handle").or(handle);
        offset = get("electric-offset").context("no electric-offset")?;
        let up_to_date = h.contains_key("electric-up-to-date");
        let body = res.bytes().await?;
        bytes += body.len();
        // Skipping the values keeps the load generator's own parsing out of the measurement.
        let msgs: Vec<Message> = serde_json::from_slice(&body)?;
        rows += msgs.iter().filter(|m| m.value.is_some()).count();
        if up_to_date {
            return Ok((rows, bytes));
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let name: String = env("NAME", "service".to_string());
    let url: String = env("SYNC_URL", "http://localhost:3100".to_string());
    let db: String = env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/postgres".to_string());
    let rows: usize = env("ROWS", 100_000);
    let clients: usize = env("CLIENTS", 100);
    let server_pid: Option<u32> = std::env::var("SERVER_PID").ok().and_then(|v| v.parse().ok());

    let (admin, conn) = tokio_postgres::connect(&db, tokio_postgres::NoTls).await.context("DATABASE_URL")?;
    tokio::spawn(conn);
    let table = format!("big_{}", std::process::id());
    admin
        .batch_execute(&format!(
            "create table {table} (id bigint primary key, owner text not null, title text not null, body text not null);
             insert into {table} select i, 'o' || (i % 10), 'title ' || i, repeat('x', 80) from generate_series(1, {rows}) i;"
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
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
    }
    let rss_before = server_pid.and_then(rss_kb);
    let http = reqwest::Client::builder()
        .pool_max_idle_per_host(clients)
        .timeout(Duration::from_secs(120))
        .build()?;
    let errors = Arc::new(AtomicU64::new(0));

    let started = Instant::now();
    let (got, bytes) = load(http.clone(), url.clone(), table.clone(), errors.clone()).await?;
    let cold = started.elapsed();
    if got != rows {
        bail!("cold load got {got} rows of {rows}");
    }

    let started = Instant::now();
    let mut tasks = vec![];
    for _ in 0..clients {
        let (http, url, table, errors) = (http.clone(), url.clone(), table.clone(), errors.clone());
        tasks.push(tokio::spawn(async move {
            let r = load(http, url, table, errors).await;
            (r, started.elapsed())
        }));
    }
    let mut times = vec![];
    for t in tasks {
        let (r, took) = t.await?;
        let (got, _) = r?;
        if got != rows {
            bail!("a warm load got {got} rows of {rows}");
        }
        times.push(took.as_secs_f64());
    }
    let warm = started.elapsed();
    sampling.store(false, Ordering::Relaxed);
    admin.batch_execute(&format!("drop table {table}")).await?;

    let mb = |kb: u64| format!("{:.0} MB", kb as f64 / 1024.0);
    println!(
        "| {name} | {rows} | {:.0} MB | {:.2} s | {clients} | {:.2} s | {:.2} / {:.2} s | {} | {} | {} |",
        bytes as f64 / 1e6,
        cold.as_secs_f64(),
        warm.as_secs_f64(),
        pct(&mut times, 50),
        pct(&mut times, 95),
        rss_before.map(mb).unwrap_or_default(),
        server_pid.map(|_| mb(peak.load(Ordering::Relaxed))).unwrap_or_default(),
        errors.load(Ordering::Relaxed),
    );
    Ok(())
}
