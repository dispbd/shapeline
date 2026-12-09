//! Load generator for rules with subqueries on MongoDB: "the todos of the lists I'm a member of".
//!
//! USERS users, each a member of LISTS_PER_USER lists of MEMBERS members (so USERS * LISTS_PER_USER / MEMBERS
//! lists), TODOS todos per list. One live client per user follows
//! `{"list": {"$inSelect": {"from": "members", "select": "list", "where": {"user": $1}}}}`.
//!
//! 1. First loads of every client.
//! 2. Todos: WRITERS insert todos into random lists at RATE/s for SECONDS; every 20th is timed from insert until
//!    every member's client has it.
//! 3. Memberships: CHURN/s random users join a random list (and leave one), for SECONDS, while todos keep coming
//!    at RATE/s; each join is timed until the user's client has the list's todos.
//!
//! The service is started outside, with SUBQUERIES=index or lookup; MongoDB's operation counters and the
//! service's CPU time (SERVER_PID) are read around each phase. Prints a Markdown table row.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use mongodb::bson::{doc, Document};
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::Notify;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

#[derive(Default)]
struct Seen {
    /// title → (clients that have it, when the last one got it)
    titles: Mutex<HashMap<String, (usize, Instant)>>,
    /// (client, list) → when the client first had a todo of the list
    lists: Mutex<HashMap<(usize, i64), Instant>>,
    changed: Notify,
    refetches: AtomicU64,
    errors: AtomicU64,
}

impl Seen {
    async fn wait(&self, timeout: Duration, mut f: impl FnMut(&Seen) -> Option<Instant>) -> Option<Instant> {
        let end = Instant::now() + timeout;
        loop {
            let wait = self.changed.notified();
            if let Some(at) = f(self) {
                return Some(at);
            }
            let left = end.checked_duration_since(Instant::now())?;
            let _ = tokio::time::timeout(left.min(Duration::from_millis(50)), wait).await;
        }
    }
}

async fn client(http: reqwest::Client, url: String, me: usize, seen: Arc<Seen>, loaded: tokio::sync::mpsc::UnboundedSender<()>, stop: Arc<AtomicBool>) {
    let rule = r#"{"list": {"$inSelect": {"from": "members", "select": "list", "where": {"user": "$1"}}}}"#;
    let (mut offset, mut handle, mut cursor, mut live, mut announced) = ("-1".to_string(), None::<String>, None::<String>, false, false);
    let mut has: HashSet<String> = HashSet::new();
    while !stop.load(Ordering::Relaxed) {
        let mut q: Vec<(&str, String)> = vec![
            ("table", "todos".into()),
            ("where", rule.into()),
            ("params[1]", format!("u{me}")),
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
        let Ok(res) = http.get(format!("{url}/v1/shape")).query(&q).send().await else {
            seen.errors.fetch_add(1, Ordering::Relaxed);
            continue;
        };
        if res.status() == 409 {
            seen.refetches.fetch_add(1, Ordering::Relaxed);
            seen.lists.lock().retain(|(c, _), _| *c != me);
            (offset, handle, live) = ("-1".into(), None, false);
            continue;
        }
        if !res.status().is_success() {
            if seen.errors.fetch_add(1, Ordering::Relaxed) < 3 {
                eprintln!("{}: {}", res.status(), res.text().await.unwrap_or_default());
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
        let Ok(body) = res.json::<Value>().await else { continue };
        let now = Instant::now();
        let mut news = false;
        for m in body.as_array().into_iter().flatten() {
            match m.pointer("/headers/operation").and_then(Value::as_str) {
                Some("insert") => {}
                Some("delete") => {
                    if let Some(list) = m.pointer("/value/list").and_then(Value::as_i64) {
                        seen.lists.lock().remove(&(me, list));
                    }
                    continue;
                }
                _ => continue,
            }
            let (Some(title), Some(list)) = (
                m.pointer("/value/title").and_then(Value::as_str),
                m.pointer("/value/list").and_then(Value::as_i64),
            ) else {
                continue;
            };
            // A reload sends every row again: count each title once per client.
            if has.insert(title.to_owned()) {
                let mut t = seen.titles.lock();
                let e = t.entry(title.to_owned()).or_insert((0, now));
                e.0 += 1;
                e.1 = now;
            }
            seen.lists.lock().entry((me, list)).or_insert(now);
            news = true;
        }
        if news {
            seen.changed.notify_waiters();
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

/// The service's CPU time in seconds.
fn cpu(pid: u32) -> Option<f64> {
    let s = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rest = s.rsplit_once(')')?.1;
    let f: Vec<&str> = rest.split_whitespace().collect();
    let ticks: f64 = f.get(11)?.parse::<f64>().ok()? + f.get(12)?.parse::<f64>().ok()?;
    Some(ticks / 100.0)
}

fn rss_mb(pid: u32) -> Option<f64> {
    let s = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let kb: f64 = s.lines().find(|l| l.starts_with("VmRSS:"))?.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb / 1024.0)
}

/// MongoDB's count of queries, getMores and commands (aggregate is a command).
async fn ops(db: &mongodb::Database) -> Result<i64> {
    let s = db.run_command(doc! { "serverStatus": 1 }).await?;
    let o = s.get_document("opcounters")?;
    let n = |k: &str| o.get(k).and_then(|v| v.as_i64().or(v.as_i32().map(i64::from))).unwrap_or(0);
    Ok(n("query") + n("getmore") + n("command"))
}

#[tokio::main]
async fn main() -> Result<()> {
    let name: String = env("NAME", "service".to_string());
    let url: String = env("SYNC_URL", "http://localhost:3100".to_string());
    let mongo: String = env("MONGO_URL", "mongodb://localhost:27017/bench?directConnection=true".to_string());
    let users: usize = env("USERS", 1000);
    let per_user: usize = env("LISTS_PER_USER", 5);
    let members: usize = env("MEMBERS", 10);
    let todos_per_list: usize = env("TODOS", 20);
    let writers: usize = env("WRITERS", 8);
    let rate: f64 = env("RATE", 1000.0);
    let churn: f64 = env("CHURN", 10.0);
    let seconds: u64 = env("SECONDS", 5);
    let server_pid: Option<u32> = std::env::var("SERVER_PID").ok().and_then(|p| p.parse().ok());
    let lists = users * per_user / members;

    let mongo_client = mongodb::Client::with_uri_str(&mongo).await.context("MONGO_URL")?;
    let db = mongo_client.default_database().context("MONGO_URL must name the database")?;
    // Memberships: user u is in lists (u * per_user + k) % lists, so each list has `members` members.
    let mut member_of: Vec<Vec<i64>> = vec![vec![]; users];
    let mut list_members: Vec<Vec<usize>> = vec![vec![]; lists];
    let mut docs = vec![];
    let mut next_member = 0i64;
    for (u, mine) in member_of.iter_mut().enumerate() {
        for k in 0..per_user {
            let l = ((u * per_user + k) % lists) as i64;
            mine.push(l);
            list_members[l as usize].push(u);
            next_member += 1;
            docs.push(doc! { "_id": next_member, "user": format!("u{u}"), "list": l });
        }
    }
    // The indexes an app would have for this rule: the subquery reads members by user, and rows that move in
    // are read by list.
    db.collection::<Document>("members")
        .create_index(mongodb::IndexModel::builder().keys(doc! { "user": 1 }).build())
        .await?;
    db.collection::<Document>("todos")
        .create_index(mongodb::IndexModel::builder().keys(doc! { "list": 1 }).build())
        .await?;
    let seeding = Instant::now();
    let seeded = docs.len() + lists * todos_per_list;
    db.collection::<Document>("members").insert_many(docs).await?;
    let mut docs = vec![];
    for l in 0..lists {
        for t in 0..todos_per_list {
            docs.push(doc! { "list": l as i64, "title": format!("seed-{l}-{t}") });
        }
    }
    db.collection::<Document>("todos").insert_many(docs).await?;

    let http = reqwest::Client::builder().pool_max_idle_per_host(users + 64).tcp_nodelay(true).build()?;
    // The service reads the seed from the change stream like any write: measured (its ingest rate), and over
    // before the clients start, so the phases below see the steady state.
    db.collection::<Document>("todos").insert_one(doc! { "list": -1_i64, "title": "probe" }).await?;
    for n in 0.. {
        let filter = format!(r#"{{"title": "probe", "list": {{"$ne": {n}}}}}"#);
        let q = [("table", "todos"), ("where", filter.as_str()), ("offset", "-1")];
        if let Ok(res) = http.get(format!("{url}/v1/shape")).query(&q).send().await {
            if res.text().await.is_ok_and(|b| b.contains("probe")) {
                break;
            }
        }
        anyhow::ensure!(seeding.elapsed() < Duration::from_secs(300), "the service didn't read the seed within 300 s");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ingest = seeded as f64 / seeding.elapsed().as_secs_f64();
    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicBool::new(false));
    let (loaded, mut loads) = tokio::sync::mpsc::unbounded_channel();
    let started = Instant::now();
    let mut tasks = vec![];
    for u in 0..users {
        tasks.push(tokio::spawn(client(http.clone(), url.clone(), u, seen.clone(), loaded.clone(), stop.clone())));
    }
    for _ in 0..users {
        tokio::time::timeout(Duration::from_secs(180), loads.recv())
            .await
            .context("clients didn't load within 180 s")?;
    }
    let load_time = started.elapsed();
    let rss_loaded = server_pid.and_then(rss_mb);

    // ---- todos ----
    let writer_rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
    let run_writers = |prefix: &'static str, sampled: Arc<Mutex<Vec<(String, i64, Instant)>>>, end: Instant| {
        let mut ws = vec![];
        for w in 0..writers {
            let (todos, sampled) = (db.collection::<Document>("todos"), sampled.clone());
            ws.push(writer_rt.spawn(async move {
                let start = Instant::now();
                let mut n: u64 = 0;
                while Instant::now() < end {
                    let due = start + Duration::from_secs_f64(n as f64 * writers as f64 / rate);
                    tokio::time::sleep_until(due.into()).await;
                    let l = ((n as usize * 7919 + w * 104729) % lists) as i64;
                    let title = format!("{prefix}-{w}-{n}");
                    todos.insert_one(doc! { "list": l, "title": &title }).await?;
                    if n.is_multiple_of(20) {
                        sampled.lock().push((title, l, Instant::now()));
                    }
                    n += 1;
                }
                anyhow::Ok(n)
            }));
        }
        ws
    };
    let (ops0, cpu0) = (ops(&db).await?, server_pid.and_then(cpu));
    let sampled = Arc::new(Mutex::new(vec![]));
    let ws = run_writers("w", sampled.clone(), Instant::now() + Duration::from_secs(seconds));
    let mut inserted = 0;
    for w in ws {
        inserted += w.await??;
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    let (mut lag, mut missed) = (vec![], 0);
    let samples = sampled.lock().clone();
    for (title, l, at) in samples {
        let want = list_members[l as usize].len();
        let got = seen
            .wait(deadline.saturating_duration_since(Instant::now()), |s| {
                s.titles.lock().get(&title).filter(|e| e.0 >= want).map(|e| e.1)
            })
            .await;
        match got {
            Some(t) => {
                let ms = t.saturating_duration_since(at).as_secs_f64() * 1000.0;
                lag.push(ms)
            }
            None => {
                if missed == 0 && std::env::var("VERBOSE").is_ok() {
                    eprintln!("missed {title} (list {l}): {:?} of {want}", seen.titles.lock().get(&title).map(|e| e.0));
                }
                missed += 1
            }
        }
    }
    let (ops1, cpu1) = (ops(&db).await?, server_pid.and_then(cpu));
    let todo_ops = (ops1 - ops0) as f64 / inserted.max(1) as f64;
    let todo_cpu = cpu1.zip(cpu0).map(|(a, b)| (a - b) / seconds as f64 * 100.0);

    // ---- memberships, while todos keep coming ----
    let refetch0 = seen.refetches.load(Ordering::Relaxed);
    let sampled2 = Arc::new(Mutex::new(vec![]));
    let end = Instant::now() + Duration::from_secs(seconds);
    let ws = run_writers("c", sampled2, end);
    let members_coll = db.collection::<Document>("members");
    let mut joins = vec![];
    let mut n: u64 = 0;
    let start = Instant::now();
    while Instant::now() < end {
        tokio::time::sleep_until((start + Duration::from_secs_f64(n as f64 / churn)).into()).await;
        let u = (n as usize * 31337) % users;
        // A list the user isn't in yet.
        let l = ((u * per_user + per_user + n as usize) % lists) as i64;
        if member_of[u].contains(&l) {
            n += 1;
            continue;
        }
        next_member += 1;
        members_coll.insert_one(doc! { "_id": next_member, "user": format!("u{u}"), "list": l }).await?;
        joins.push((u, l, Instant::now()));
        member_of[u].push(l);
        // And leaves the list it joined longest ago, so the number of memberships stays the same.
        let old = member_of[u].remove(0);
        members_coll.delete_one(doc! { "user": format!("u{u}"), "list": old }).await?;
        n += 1;
    }
    for w in ws {
        w.await??;
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    let (mut join_lag, mut join_missed) = (vec![], 0);
    for (u, l, at) in joins.clone() {
        let got = seen
            .wait(deadline.saturating_duration_since(Instant::now()), |s| {
                s.lists.lock().get(&(u, l)).copied().filter(|t| *t >= at)
            })
            .await;
        match got {
            Some(t) => join_lag.push(t.saturating_duration_since(at).as_secs_f64() * 1000.0),
            None => join_missed += 1,
        }
    }
    let refetches = seen.refetches.load(Ordering::Relaxed) - refetch0;
    let rss_peak = server_pid.and_then(rss_mb);

    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        t.abort();
    }
    writer_rt.shutdown_background();
    db.drop().await?;

    let opt = |v: Option<f64>, unit: &str| v.map(|v| format!("{v:.0}{unit}")).unwrap_or_default();
    println!(
        "| {name} | {users} | {:.0}/s | {:.1} s | {:.0} | {:.1} / {:.1} ms{} | {:.2} | {} | {} | {:.1} / {:.1} ms{} | {} | {} / {} |",
        ingest,
        load_time.as_secs_f64(),
        inserted as f64 / seconds as f64,
        pct(&mut lag, 50),
        pct(&mut lag, 95),
        if missed > 0 { format!(" ({missed} missed)") } else { String::new() },
        todo_ops,
        opt(todo_cpu, " %"),
        joins.len(),
        pct(&mut join_lag, 50),
        pct(&mut join_lag, 95),
        if join_missed > 0 { format!(" ({join_missed} missed)") } else { String::new() },
        opt(rss_loaded.zip(rss_peak).map(|(a, b)| a.max(b)), " MB"),
        refetches,
        seen.errors.load(Ordering::Relaxed),
    );
    Ok(())
}
