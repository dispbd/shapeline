//! `GET /v1/shape`: Electric's shape protocol, so Electric's clients (and Bolide's) work unchanged.
//!
//! One extension: `deps`, a JSON list of `{ "table", "where", "params" }`. Each names another table that the
//! shape's `where` reads in a subquery, with the condition that picks the rows it reads. When such a row
//! changes, clients of the shape load it again, so a rule like "todos of the lists I'm a member of" stays right.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use futures::future::{BoxFuture, FutureExt, Shared};
use parking_lot::{Mutex, RwLock};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Instant;
use tokio::sync::watch;

use crate::engine::{offset_of, parse_offset, Change, Engine, Op, Pos, Row, Tracked, LAST};
use crate::predicate::{self, Predicate};
use crate::sql::{hash, inline_params, parse_columns, qualified_table};

/// Changes per response; a full page means more are waiting.
const PAGE: usize = 1000;

#[derive(Deserialize)]
struct Dep {
    table: String,
    #[serde(rename = "where", default)]
    where_: String,
    #[serde(default)]
    params: Vec<String>,
}

struct Request {
    table: String,
    columns: Option<Vec<String>>,
    where_sql: String,
    deps: Vec<Dep>,
    offset: String,
    handle: Option<String>,
    live: bool,
    cursor: u64,
}

fn parse(q: &[(String, String)]) -> Result<Request> {
    let get = |k: &str| q.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    let table = get("table").context("table is required")?.to_owned();
    let columns = get("columns").map(parse_columns).transpose()?;
    let mut params: Vec<(usize, String)> = vec![];
    for (k, v) in q {
        if let Some(n) = k.strip_prefix("params[").and_then(|k| k.strip_suffix(']')) {
            params.push((n.parse().context("params[n] takes a number")?, v.clone()));
        }
    }
    params.sort();
    let params: Vec<String> = params.into_iter().map(|(_, v)| v).collect();
    let where_sql = inline_params(get("where").unwrap_or(""), &params)?;
    let deps: Vec<Dep> = get("deps")
        .map(serde_json::from_str)
        .transpose()
        .context("deps must be a JSON list of {table, where, params}")?
        .unwrap_or_default();
    Ok(Request {
        table,
        columns,
        where_sql,
        deps,
        offset: get("offset").unwrap_or("-1").to_owned(),
        handle: get("handle").map(str::to_owned),
        live: get("live") == Some("true"),
        cursor: get("cursor").and_then(|c| c.parse().ok()).unwrap_or(0),
    })
}

#[derive(Debug, Clone)]
struct Evaluated {
    i: usize,
    new_in: bool,
    old_in: bool,
    new_row: Option<Row>,
    old_row: Option<Row>,
}

/// A condition compiled for evaluation here, or `None` where Postgres must evaluate it.
type Compiled = Option<Arc<Predicate>>;

type EvalFuture = Shared<BoxFuture<'static, Result<Arc<Vec<Evaluated>>, Arc<anyhow::Error>>>>;

pub struct Shapes {
    pub engine: Arc<Engine>,
    evaluations: Mutex<HashMap<String, EvalFuture>>,
    /// Shape logs by handle base.
    logs: Mutex<HashMap<String, Arc<ShapeLog>>>,
    /// Conditions compiled for evaluation here, by table and condition; `None` where Postgres must evaluate.
    predicates: Mutex<HashMap<(u32, String), Compiled>>,
    loads: AtomicU64,
}

impl Shapes {
    pub fn new(engine: Arc<Engine>) -> Arc<Self> {
        Arc::new(Shapes {
            engine,
            logs: Default::default(),
            evaluations: Default::default(),
            predicates: Default::default(),
            loads: AtomicU64::new(0),
        })
    }
}

// Cache headers like Electric's, so a caching proxy in front (Varnish, a CDN) collapses the requests of the
// clients of one shape into one. Every response is keyed by its URL (handle, offset, cursor), so caching it is
// safe: a live response carries a new cursor (`next_cursor`), and the next request asks for a new URL.
/// A first load: a snapshot that a client newer than a few seconds may share.
const FIRST_LOAD: &str = "public, max-age=1, stale-while-revalidate=1";
/// The changes after an offset of a shape: they never change.
const CATCH_UP: &str = "public, max-age=604800, stale-while-revalidate=2629746";
/// A live response: the next changes after an offset, or "still up to date" after the long poll.
const LIVE: &str = "public, max-age=5, stale-while-revalidate=5";

/// The cursor of a live response, like Electric's: the number of 20 s intervals since the epoch, and always past
/// the client's, so the next request is a new URL for a cache. Clients of a shape that got the same response send
/// the same cursor, so a caching proxy can still collapse their next requests into one.
fn next_cursor(asked: u64, now_secs: u64) -> u64 {
    (now_secs / 20).max(asked + 1)
}

fn error(status: StatusCode, message: impl std::fmt::Display) -> Response {
    (
        status,
        [("content-type", "application/json")],
        json!({ "message": message.to_string() }).to_string(),
    )
        .into_response()
}

fn reply(handle: &str, body: Value, headers: &[(&'static str, String)], status: StatusCode) -> Response {
    let mut h = HeaderMap::new();
    h.insert("content-type", HeaderValue::from_static("application/json"));
    h.insert(
        "cache-control",
        HeaderValue::from_static(if status == StatusCode::OK { FIRST_LOAD } else { "no-store" }),
    );
    h.insert("electric-handle", HeaderValue::from_str(handle).unwrap_or(HeaderValue::from_static("")));
    for (k, v) in headers {
        if let Ok(v) = HeaderValue::from_str(v) {
            h.insert(HeaderName::from_static(k), v);
        }
    }
    (status, h, body.to_string()).into_response()
}

fn message(key_prefix: &str, pk: &[String], op: &str, value: Row, xid: Option<u32>) -> Value {
    let mut key = key_prefix.to_owned();
    for c in pk {
        let v = match value.get(c) {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Null) | None => String::new(),
            Some(v) => v.to_string(),
        };
        key.push('/');
        key.push_str(&crate::sql::ident(&v));
    }
    let mut headers = json!({ "operation": op });
    if let Some(x) = xid {
        headers["txids"] = json!([x]);
    }
    json!({ "key": key, "value": Value::Object(value), "headers": headers })
}

/// The requested columns of `row`, in order; the primary key is always sent, since clients identify rows by it.
fn project(mut row: Row, columns: &[String]) -> Row {
    columns.iter().map(|c| (c.clone(), row.remove(c).unwrap_or(Value::Null))).collect()
}

fn up_to_date() -> Value {
    json!({ "headers": { "control": "up-to-date" } })
}

/// The search path for a table outside `public`, so a subquery's unqualified table resolves next to it.
fn search_path(schema: &str) -> Option<String> {
    (schema != "public").then(|| format!("{}, public", crate::sql::ident(schema)))
}

/// Is the transaction `xid` (32 bits, from the WAL) missing from the snapshot `xmin:xmax:xip,...`?
fn invisible(snapshot: &str, xid: u32) -> bool {
    let mut parts = snapshot.split(':');
    let (Some(xmin), Some(xmax), xip) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    let (Ok(xmin), Ok(xmax)) = (xmin.parse::<i64>(), xmax.parse::<i64>()) else {
        return false;
    };
    // Extend the 32-bit xid to the snapshot's epoch.
    let diff = xid.wrapping_sub(xmax as u32) as i32 as i64;
    let full = xmax + diff;
    if full < xmin {
        return false;
    }
    full >= xmax || xip.is_some_and(|l| l.split(',').any(|x| x.parse() == Ok(full)))
}

pub async fn handle(State(s): State<Arc<Shapes>>, Query(q): Query<Vec<(String, String)>>) -> Response {
    match serve(&s, &q).await {
        Ok(r) => r,
        Err(e) => error(StatusCode::BAD_REQUEST, format!("{e:#}")),
    }
}

async fn serve(s: &Arc<Shapes>, q: &[(String, String)]) -> Result<Response> {
    let engine = &s.engine;
    if let Some(secret) = &engine.cfg.secret {
        if !q.iter().any(|(k, v)| k == "secret" && v == secret) {
            return Ok(error(StatusCode::UNAUTHORIZED, "a valid secret is required"));
        }
    }
    let req = parse(q)?;
    // Until the stream has caught up, a first load could miss changes that are about to arrive.
    let mut ready = engine.ready.subscribe();
    if tokio::time::timeout(Duration::from_secs(30), ready.wait_for(|r| *r)).await.is_err() {
        return Ok(error(StatusCode::SERVICE_UNAVAILABLE, "the replication stream is starting"));
    }
    let table = engine.track(&qualified_table(&req.table)?).await?;
    let mut deps = vec![];
    for d in &req.deps {
        deps.push((engine.track(&qualified_table(&d.table)?).await?, inline_params(&d.where_, &d.params)?));
    }

    let system = engine.system_id.read().clone();
    let deps_key: Vec<String> = deps.iter().map(|(t, w)| format!("{}|{}", t.sql_name, w)).collect();
    let base = format!(
        "r-{}",
        hash(&format!(
            "{system}|{}|{:?}|{}|{}",
            table.sql_name,
            req.columns,
            req.where_sql,
            deps_key.join("|")
        ))
    );
    let fresh = || format!("{base}-{:x}", s.loads.fetch_add(1, Ordering::Relaxed) ^ (std::process::id() as u64) << 40);
    let refetch = || {
        tracing::debug!(table = %req.table, offset = %req.offset, "must-refetch");
        reply(&fresh(), json!([{ "headers": { "control": "must-refetch" } }]), &[], StatusCode::CONFLICT)
    };
    let key_prefix = table.sql_name.clone();
    let pk = &table.pk;
    let mut columns: Vec<String> = req.columns.clone().unwrap_or_else(|| table.columns.clone());
    for c in &columns {
        anyhow::ensure!(table.columns.contains(c), "{} has no column {c:?}", req.table);
    }
    for k in pk.iter().rev() {
        if !columns.contains(k) {
            columns.insert(0, k.clone());
        }
    }
    let columns = &columns;

    // ---- first load ----
    if req.offset == "-1" {
        tracing::debug!(table = %req.table, "first load");
        let mut pos: Pos = engine.with_log(table.oid, |_, head| (head, LAST));
        let mut db = engine.pool.get().await?;
        let tx = db
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        if let Some(path) = search_path(&table.schema) {
            tx.batch_execute(&format!("set local search_path = {path}")).await?;
        }
        let snapshot: String = tx.query_one("select pg_current_snapshot()::text", &[]).await?.get(0);
        let wh = if req.where_sql.is_empty() {
            String::new()
        } else {
            format!(" where {}", req.where_sql)
        };
        let rows = tx.query(&format!("select to_jsonb(t)::text from {} t{wh}", table.sql_name), &[]).await?;
        tx.commit().await?;
        // A transaction already in the log but not in the snapshot (it committed while the snapshot was taken)
        // must still reach this client: start before it. Later ones are sent again, which is harmless. The scan
        // can't stop at the first visible one: transactions become visible in proc array order, not commit order.
        let start = pos;
        for oid in std::iter::once(table.oid).chain(deps.iter().map(|(t, _)| t.oid)) {
            engine.with_log(oid, |log, _| {
                let mut last = u64::MAX;
                for c in &log.changes {
                    if c.pos > start {
                        break;
                    }
                    if c.pos.0 == last {
                        continue;
                    }
                    last = c.pos.0;
                    if invisible(&snapshot, c.xid) {
                        pos = pos.min((last - 1, LAST));
                        break;
                    }
                }
            });
        }
        let mut body = Vec::with_capacity(rows.len() + 1);
        for r in rows {
            let row: Row = serde_json::from_str(r.get::<_, &str>(0))?;
            body.push(message(&key_prefix, pk, "insert", project(row, columns), None));
        }
        body.push(up_to_date());
        return Ok(reply(
            &fresh(),
            Value::Array(body),
            &[
                ("electric-offset", offset_of(pos)),
                ("electric-schema", "{}".into()),
                ("electric-up-to-date", String::new()),
            ],
            StatusCode::OK,
        ));
    }

    // ---- changes since an offset ----
    if !req.handle.as_deref().unwrap_or("").starts_with(&format!("{base}-")) {
        return Ok(refetch());
    }
    let handle = req.handle.clone().unwrap_or_default();
    let Some(offset) = parse_offset(&req.offset) else {
        return Ok(error(StatusCode::BAD_REQUEST, format!("bad offset {:?}", req.offset)));
    };
    let oids: Vec<u32> = std::iter::once(table.oid).chain(deps.iter().map(|(t, _)| t.oid)).collect();
    // Older than what is kept (or from before a lost slot): start over.
    if oids.iter().any(|&o| engine.with_log(o, |log, _| log.floor > offset)) {
        return Ok(refetch());
    }
    let log = {
        let mut logs = s.logs.lock();
        match logs.get(&base) {
            Some(log) => log.clone(),
            None => {
                let log = Arc::new(ShapeLog {
                    table: table.clone(),
                    where_sql: req.where_sql.clone(),
                    columns: columns.clone(),
                    deps: deps.clone(),
                    update: Default::default(),
                    changed: watch::Sender::new(0),
                    data: RwLock::new(ShapeData {
                        start: offset,
                        done: offset,
                        entries: vec![],
                        refetch: None,
                        used: Instant::now(),
                    }),
                });
                logs.insert(base.clone(), log.clone());
                tokio::spawn(follow(s.clone(), Arc::downgrade(&log), oids.clone()));
                log
            }
        }
    };
    // Subscribe before reading, so new messages between the read and the wait still wake us. Only this shape's
    // messages wake its clients, not every commit to the table: a client (or a caching proxy in front) makes one
    // request per batch of changes that concern it.
    let mut changed = log.changed.subscribe();
    let deadline = tokio::time::Instant::now() + engine.cfg.long_poll;
    log.catch_up(s, offset).await?;
    loop {
        // Read under the lock, answer after it: the guard must not live across an await.
        let read = {
            let d = log.data.read();
            if d.refetch.is_some_and(|r| r > offset) {
                None
            } else {
                let from = d.entries.partition_point(|(p, _)| *p <= offset);
                if from == d.entries.len() && req.live && tokio::time::Instant::now() < deadline {
                    Some(None)
                } else {
                    let page = &d.entries[from..d.entries.len().min(from + PAGE)];
                    let caught_up = from + page.len() == d.entries.len();
                    // Caught up: the client is at the head, so a quiet table never falls behind what is kept.
                    let next = if caught_up {
                        d.done.max(offset)
                    } else {
                        page.last().map_or(offset, |(p, _)| *p)
                    };
                    let mut body = Vec::with_capacity(page.iter().map(|(_, b)| b.len() + 1).sum::<usize>() + 48);
                    body.push(b'[');
                    for (i, (_, m)) in page.iter().enumerate() {
                        if i > 0 {
                            body.push(b',');
                        }
                        body.extend_from_slice(m);
                    }
                    Some(Some((body, next, caught_up)))
                }
            }
        };
        let (mut body, next, caught_up) = match read {
            None => return Ok(refetch()),
            Some(None) => {
                let _ = tokio::time::timeout_at(deadline, changed.changed()).await;
                continue;
            }
            Some(Some(r)) => r,
        };
        let mut headers = vec![("electric-offset", offset_of(next))];
        if caught_up {
            if body.len() > 1 {
                body.push(b',');
            }
            body.extend_from_slice(br#"{"headers":{"control":"up-to-date"}}"#);
            headers.push(("electric-up-to-date", String::new()));
        }
        body.push(b']');
        if req.live {
            headers.push((
                "electric-cursor",
                next_cursor(req.cursor, std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs()).to_string(),
            ));
        } else {
            headers.push(("electric-schema", "{}".into()));
        }
        let cache = if req.live { LIVE } else { CATCH_UP };
        return Ok(reply_bytes(&handle, body, &headers, cache));
    }
}

/// The messages of one shape (a table, a condition, columns), computed once for all of its clients.
pub struct ShapeLog {
    table: Tracked,
    where_sql: String,
    columns: Vec<String>,
    deps: Vec<(Tracked, String)>,
    /// Held while the log is brought up to date, so clients that wake together evaluate the changes once.
    update: tokio::sync::Mutex<()>,
    /// Bumped when `entries` or `refetch` change: what live clients of the shape wait on.
    changed: watch::Sender<u64>,
    data: RwLock<ShapeData>,
}

struct ShapeData {
    /// Changes after `start` and up to `done` are in `entries`.
    start: Pos,
    done: Pos,
    /// Serialized messages, by the position of their change.
    entries: Vec<(Pos, Arc<[u8]>)>,
    /// The last change that may change which rows the shape has (a truncate, a matching row of a dep):
    /// clients before it load the shape again.
    refetch: Option<Pos>,
    used: Instant,
}

impl ShapeLog {
    /// Evaluates the changes the log doesn't have yet: those after `done`, and those after `offset` when an
    /// older client asks.
    /// Brings the log up to date for a client at `offset`, including changes from before what it has.
    async fn catch_up(&self, s: &Arc<Shapes>, offset: Pos) -> Result<()> {
        self.data.write().used = Instant::now();
        self.advance(s, Some(offset)).await.map(|_| ())
    }

    /// Adds the messages of new changes, and of changes from `offset` on when given. Says whether a client
    /// waiting at the head has something new.
    async fn advance(&self, s: &Arc<Shapes>, offset: Option<Pos>) -> Result<bool> {
        let engine = &s.engine;
        let head = engine.with_log(self.table.oid, |_, head| (head, LAST));
        {
            let mut d = self.data.write();
            let offset = offset.unwrap_or(d.start);
            // What the table's log no longer has goes here too.
            let floor = engine.with_log(self.table.oid, |log, _| log.floor);
            if d.start < floor {
                let keep = d.entries.partition_point(|(p, _)| *p <= floor);
                d.entries.drain(..keep);
                d.start = floor;
                d.done = d.done.max(floor);
            }
            if d.done >= head && d.start <= offset {
                return Ok(false);
            }
        }
        let _guard = self.update.lock().await;
        let (start, done) = {
            let d = self.data.read();
            (d.start, d.done)
        };
        let offset = offset.unwrap_or(start);
        let mut news = false;
        if offset < start {
            let (entries, refetch) = self.evaluate(s, offset, start).await?;
            let mut d = self.data.write();
            d.entries.splice(0..0, entries);
            d.start = offset;
            d.refetch = d.refetch.max(refetch);
        }
        if done < head {
            let (entries, refetch) = self.evaluate(s, done, head).await?;
            let mut d = self.data.write();
            news = !entries.is_empty() || refetch.is_some();
            d.entries.extend(entries);
            d.done = head;
            d.refetch = d.refetch.max(refetch);
        }
        if news {
            self.changed.send_modify(|v| *v += 1);
        }
        Ok(news)
    }

    /// The messages for the changes in (from, to], and the last change that makes clients load again.
    async fn evaluate(&self, s: &Arc<Shapes>, from: Pos, to: Pos) -> Result<(Vec<(Pos, Arc<[u8]>)>, Option<Pos>)> {
        let engine = &s.engine;
        let range = |oid| engine.with_log(oid, |log, _| between(&log.changes, from, to));
        let mut refetch = None;
        // A row that a subquery of the rule reads changed in a way that matters: the shape's rows may differ now.
        for (dep, where_sql) in &self.deps {
            let changes = range(dep.oid);
            for chunk in changes.chunks(PAGE) {
                for e in evaluate(s, dep, where_sql, chunk).await?.iter() {
                    let c = &chunk[e.i];
                    if c.op == Op::Truncate || e.new_in || e.old_in {
                        refetch = refetch.max(Some(c.pos));
                    }
                }
            }
        }
        let changes = range(self.table.oid);
        let mut entries = vec![];
        for chunk in changes.chunks(PAGE) {
            if let Some(t) = chunk.iter().rev().find(|c| c.op == Op::Truncate) {
                refetch = refetch.max(Some(t.pos));
            }
            for e in evaluate(s, &self.table, &self.where_sql, chunk).await?.iter() {
                let c = &chunk[e.i];
                if c.op == Op::Truncate {
                    continue;
                }
                let old_in = if c.op == Op::Update && c.old.is_none() { true } else { e.old_in };
                let m = if e.new_in {
                    let op = if c.op == Op::Update && old_in { "update" } else { "insert" };
                    message(
                        &self.table.sql_name,
                        &self.table.pk,
                        op,
                        project(e.new_row.clone().unwrap_or_default(), &self.columns),
                        Some(c.xid),
                    )
                } else if old_in && (c.old.is_some() || c.new.is_some()) {
                    let row = e.old_row.clone().or_else(|| e.new_row.clone()).unwrap_or_default();
                    message(&self.table.sql_name, &self.table.pk, "delete", project(row, &self.columns), Some(c.xid))
                } else {
                    continue;
                };
                entries.push((c.pos, Arc::from(serde_json::to_vec(&m)?)));
            }
        }
        Ok((entries, refetch))
    }
}

fn between(changes: &[Arc<Change>], from: Pos, to: Pos) -> Vec<Arc<Change>> {
    let a = changes.partition_point(|c| c.pos <= from);
    let b = changes.partition_point(|c| c.pos <= to);
    changes[a..b.max(a)].to_vec()
}

fn reply_bytes(handle: &str, body: Vec<u8>, headers: &[(&'static str, String)], cache: &'static str) -> Response {
    let mut h = HeaderMap::new();
    h.insert("content-type", HeaderValue::from_static("application/json"));
    h.insert("cache-control", HeaderValue::from_static(cache));
    h.insert("electric-handle", HeaderValue::from_str(handle).unwrap_or(HeaderValue::from_static("")));
    for (k, v) in headers {
        if let Ok(v) = HeaderValue::from_str(v) {
            h.insert(HeaderName::from_static(k), v);
        }
    }
    (StatusCode::OK, h, body).into_response()
}

/// Keeps a shape's log up to date while it is kept: evaluates each batch of commits to its tables once and wakes
/// its live clients only when the batch has messages for them.
async fn follow(s: Arc<Shapes>, log: std::sync::Weak<ShapeLog>, oids: Vec<u32>) {
    let mut versions: Vec<watch::Receiver<u64>> = oids.iter().map(|&o| s.engine.with_log(o, |l, _| l.version.subscribe())).collect();
    loop {
        // Subscribed first, then brought up to date, so a commit in between isn't missed.
        let Some(l) = log.upgrade() else { return };
        if let Err(e) = l.advance(&s, None).await {
            tracing::warn!("shape log update failed: {e:#}");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        drop(l);
        let waits = versions.iter_mut().map(|v| v.changed().boxed());
        // Wakes now and then to notice that the sweep dropped the log.
        if let Ok((Err(_), _, _)) = tokio::time::timeout(Duration::from_secs(30), futures::future::select_all(waits)).await {
            return;
        }
    }
}

/// Drops the logs of shapes nobody asked for in a while.
pub async fn sweep(s: Arc<Shapes>) {
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        s.logs.lock().retain(|_, l| l.data.read().used.elapsed() < Duration::from_secs(300));
    }
}

/// Runs a shape's where on each change's old and new row, in Postgres, so it means exactly what the first load
/// meant. Live clients of the same shape wake up together with the same changes: they share one query.
async fn evaluate(s: &Arc<Shapes>, table: &Tracked, where_sql: &str, changes: &[Arc<Change>]) -> Result<Arc<Vec<Evaluated>>> {
    let compiled = s
        .predicates
        .lock()
        .entry((table.oid, where_sql.to_owned()))
        .or_insert_with(|| predicate::compile(where_sql, &table.types).map(Arc::new))
        .clone();
    if let Some(p) = compiled {
        return Ok(Arc::new(
            changes
                .iter()
                .enumerate()
                .map(|(i, c)| Evaluated {
                    i,
                    new_in: c.new.as_ref().is_some_and(|r| p.matches(r)),
                    old_in: c.old.as_ref().is_some_and(|r| p.matches(r)),
                    new_row: c.new.clone(),
                    old_row: c.old.clone(),
                })
                .collect(),
        ));
    }
    let sql_name = &table.sql_name;
    let key = format!(
        "{sql_name}\0{where_sql}\0{}\0{}\0{}",
        offset_of(changes[0].pos),
        offset_of(changes[changes.len() - 1].pos),
        changes.len()
    );
    let fut = {
        let mut evals = s.evaluations.lock();
        if let Some(f) = evals.get(&key) {
            f.clone()
        } else {
            let payload: Vec<Value> = changes.iter().enumerate().map(|(i, c)| json!({ "i": i, "new": c.new, "old": c.old })).collect();
            let (pool, sql_name, path, cond) = (
                s.engine.pool.clone(),
                sql_name.to_owned(),
                search_path(&table.schema),
                if where_sql.is_empty() { "true".to_owned() } else { where_sql.to_owned() },
            );
            let f = async move {
                evaluate_now(&pool, &sql_name, path, &cond, Value::Array(payload).to_string())
                    .await
                    .map(Arc::new)
                    .map_err(Arc::new)
            }
            .boxed()
            .shared();
            evals.insert(key.clone(), f.clone());
            let s2 = s.clone();
            let k2 = key.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(5)).await;
                s2.evaluations.lock().remove(&k2);
            });
            f
        }
    };
    fut.await.map_err(|e| anyhow::anyhow!("{e:#}"))
}

async fn evaluate_now(pool: &deadpool_postgres::Pool, sql_name: &str, path: Option<String>, cond: &str, payload: String) -> Result<Vec<Evaluated>> {
    let record = |col: &str| format!("jsonb_populate_record(null::{sql_name}, x.{col})");
    let sql = format!(
        "select x.i,
           (x.new is not null and exists (select 1 from {rn} where {cond})) as new_in,
           (x.old is not null and exists (select 1 from {ro} where {cond})) as old_in,
           case when x.new is not null then (select to_jsonb(r) from {rn} r)::text end as new_row,
           case when x.old is not null then (select to_jsonb(r) from {ro} r)::text end as old_row
         from jsonb_to_recordset($1::text::jsonb) as x(i int, new jsonb, old jsonb) order by x.i",
        rn = record("new"),
        ro = record("old"),
    );
    let mut db = pool.get().await?;
    let rows = match path {
        None => db.query(&sql, &[&payload]).await?,
        Some(path) => {
            let tx = db.build_transaction().read_only(true).start().await?;
            tx.batch_execute(&format!("set local search_path = {path}")).await?;
            let rows = tx.query(&sql, &[&payload]).await?;
            tx.commit().await?;
            rows
        }
    };
    let parse = |s: Option<&str>| s.map(serde_json::from_str::<Row>).transpose();
    rows.iter()
        .map(|r| {
            Ok(Evaluated {
                i: r.get::<_, i32>(0) as usize,
                new_in: r.get(1),
                old_in: r.get(2),
                new_row: parse(r.get(3))?,
                old_row: parse(r.get(4))?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_visibility() {
        assert!(!invisible("100:105:", 99));
        assert!(invisible("100:105:", 105));
        assert!(invisible("100:105:102", 102));
        assert!(!invisible("100:105:102", 101));
    }

    #[test]
    fn cursor_is_shared_by_clients_and_always_moves_on() {
        assert_eq!(super::next_cursor(0, 2000), 100);
        assert_eq!(super::next_cursor(100, 2005), 101);
        assert_eq!(super::next_cursor(5, 2000), super::next_cursor(5, 2019));
    }
}
