//! `GET /v1/shape`: Electric's shape protocol, so Electric's clients (and Bolide's) work unchanged.
//!
//! One extension: `deps`, a JSON list of `{ "table", "where", "params" }`. Each names another table that the
//! shape's `where` reads in a subquery, with the condition that picks the rows it reads. When such a row
//! changes, the shape's rows are read again once and the rows that entered or left are sent as inserts and
//! deletes (where the source can read them, see `Source::rows_now`; otherwise clients load the shape again), so a
//! rule like "todos of the lists I'm a member of" stays right. (A MongoDB source finds these in the condition
//! itself and follows them with its own index: see `mongo`.)

use std::collections::{HashMap, VecDeque};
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

use crate::engine::{offset_of, parse_offset, Change, Engine, Op, Pos, Row, Tracked};
use crate::source::{Evaluated, Indexed, Matcher};
use crate::sql::{hash, parse_columns};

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
    where_: String,
    params: Vec<String>,
    deps: Vec<Dep>,
    offset: String,
    handle: Option<String>,
    live: bool,
    /// Live changes as server-sent events on one long response (`live_sse=true`), rather than a long poll each.
    sse: bool,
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
    let deps: Vec<Dep> = get("deps")
        .map(serde_json::from_str)
        .transpose()
        .context("deps must be a JSON list of {table, where, params}")?
        .unwrap_or_default();
    Ok(Request {
        table,
        columns,
        where_: get("where").unwrap_or("").to_owned(),
        params,
        deps,
        offset: get("offset").unwrap_or("-1").to_owned(),
        handle: get("handle").map(str::to_owned),
        live: get("live") == Some("true"),
        sse: get("live_sse") == Some("true") || get("experimental_live_sse") == Some("true"),
        cursor: get("cursor").and_then(|c| c.parse().ok()).unwrap_or(0),
    })
}

/// A condition compiled for evaluation here, or `None` where the database must evaluate it.
type Compiled = Option<Arc<dyn Matcher>>;

type EvalFuture = Shared<BoxFuture<'static, Result<Arc<Vec<Evaluated>>, Arc<anyhow::Error>>>>;

pub struct Shapes {
    pub engine: Arc<Engine>,
    evaluations: Mutex<HashMap<String, EvalFuture>>,
    /// Shape logs by handle base.
    logs: Mutex<HashMap<String, Arc<ShapeLog>>>,
    /// Conditions compiled for evaluation here, by table, its layout and condition; `None` where the database
    /// must evaluate.
    predicates: Mutex<HashMap<(u32, u64, String), Compiled>>,
    loads: AtomicU64,
    router: Arc<crate::route::Router>,
    pub metrics: crate::metrics::Metrics,
    /// First loads that come in parts, and the parts kept for the next clients of their shapes.
    pub first_loads: crate::parts::Loads,
}

impl Shapes {
    pub fn new(engine: Arc<Engine>) -> Arc<Self> {
        let first_loads = crate::parts::Loads::new(engine.cfg.snapshot_max_bytes, engine.cfg.snapshot_keep);
        Arc::new(Shapes {
            engine,
            first_loads,
            logs: Default::default(),
            evaluations: Default::default(),
            router: Default::default(),
            predicates: Default::default(),
            loads: AtomicU64::new(0),
            metrics: Default::default(),
        })
    }

    pub fn shape_count(&self) -> usize {
        self.logs.lock().len()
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
    message_of(key_prefix, pk, op, value, xid.as_slice())
}

/// A message whose change came with the transactions `xids` (several for rows moved by several changes).
fn message_of(key_prefix: &str, pk: &[String], op: &str, value: Row, xids: &[u32]) -> Value {
    let mut headers = json!({ "operation": op });
    if !xids.is_empty() {
        headers["txids"] = json!(xids);
    }
    json!({ "key": key_of(key_prefix, pk, &value), "value": Value::Object(value), "headers": headers })
}

/// The primary key's values of a row.
fn pk_of(pk: &[String], row: &Row) -> Row {
    pk.iter().map(|c| (c.clone(), row.get(c).cloned().unwrap_or(Value::Null))).collect()
}

/// The message key of a row: the table's name and the row's primary key.
fn key_of(key_prefix: &str, pk: &[String], row: &Row) -> String {
    let mut key = key_prefix.to_owned();
    for c in pk {
        let v = match row.get(c) {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Null) | None => String::new(),
            Some(v) => v.to_string(),
        };
        key.push('/');
        key.push_str(&crate::sql::ident(&v));
    }
    key
}

/// The requested columns of `row`, in order (all of a document's fields when `None`); the primary key is always
/// among them, since clients identify rows by it.
fn project(mut row: Row, columns: &Option<Vec<String>>) -> Row {
    match columns {
        Some(columns) => columns.iter().map(|c| (c.clone(), row.remove(c).unwrap_or(Value::Null))).collect(),
        None => row,
    }
}

/// An update of a row the client has: its key and the columns that changed, which clients merge into the row.
fn changed_only(mut row: Row, pk: &[String], changed: &[String], columns: &Option<Vec<String>>) -> Row {
    let mut out = Row::new();
    for c in pk.iter().chain(changed) {
        if columns.as_ref().is_none_or(|cols| cols.contains(c)) || pk.contains(c) {
            out.insert(c.clone(), row.remove(c).unwrap_or(Value::Null));
        }
    }
    out
}

pub async fn handle(State(s): State<Arc<Shapes>>, Query(q): Query<Vec<(String, String)>>) -> Response {
    let get = |k: &str| q.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    let kind = match (get("offset").unwrap_or("-1"), get("live")) {
        ("-1", _) => "first_load",
        (_, Some("true")) => "live",
        _ => "catch_up",
    };
    let started = Instant::now();
    let waiting = (kind == "live").then(|| s.metrics.waiting());
    let res = answer(&s, &q).await;
    drop(waiting);
    s.metrics.request(kind, res.status().as_u16());
    if kind == "first_load" && res.status() == StatusCode::OK {
        s.metrics.first_load(started.elapsed());
    }
    res
}

async fn answer(s: &Arc<Shapes>, q: &[(String, String)]) -> Response {
    match serve(s, q).await {
        Ok(r) => r,
        Err(e) => {
            let status = status_of(&e);
            let mut res = error(status, format!("{e:#}"));
            if status == StatusCode::SERVICE_UNAVAILABLE {
                tracing::warn!("shape request failed, the client will retry: {e:#}");
                res.headers_mut().insert("retry-after", HeaderValue::from_static("5"));
            }
            res
        }
    }
}

/// 400 for a request the database refused (a bad condition, a missing table), which asking again won't fix;
/// 503 for a database that can't answer now (down, restarting, overloaded), which a client retries.
fn status_of(e: &anyhow::Error) -> StatusCode {
    use mongodb::error::ErrorKind;
    let unavailable = StatusCode::SERVICE_UNAVAILABLE;
    for cause in e.chain() {
        if let Some(pg) = cause.downcast_ref::<tokio_postgres::Error>() {
            return match pg.code() {
                // Connection, resources, operator intervention (incl. statement_timeout), system errors,
                // serialization failures.
                Some(c) if matches!(&c.code()[..2], "08" | "53" | "57" | "58" | "40") => unavailable,
                Some(_) => StatusCode::BAD_REQUEST,
                // No SQLSTATE: the connection itself failed.
                None => unavailable,
            };
        }
        if cause.downcast_ref::<deadpool_postgres::PoolError>().is_some() {
            return unavailable;
        }
        if let Some(m) = cause.downcast_ref::<mongodb::error::Error>() {
            return match m.kind.as_ref() {
                // Errors of a server stepping down or shutting down, or of a time limit.
                ErrorKind::Command(c) if matches!(c.code, 6 | 7 | 50 | 89 | 91 | 189 | 262 | 9001 | 10107 | 11600 | 11602 | 13435 | 13436) => unavailable,
                ErrorKind::Command(_) | ErrorKind::InvalidArgument { .. } => StatusCode::BAD_REQUEST,
                _ => unavailable,
            };
        }
    }
    StatusCode::BAD_REQUEST
}

async fn serve(s: &Arc<Shapes>, q: &[(String, String)]) -> Result<Response> {
    let engine = &s.engine;
    let req = parse(q)?;
    // Until the stream has caught up, a first load could miss changes that are about to arrive.
    let mut ready = engine.ready.subscribe();
    if tokio::time::timeout(Duration::from_secs(30), ready.wait_for(|r| *r)).await.is_err() {
        return Ok(error(StatusCode::SERVICE_UNAVAILABLE, "the replication stream is starting"));
    }
    let source = &engine.source;
    let table = engine.track(&source.table_name(&req.table)?).await?;
    let cond = source.condition(&req.where_, &req.params)?;
    let mut deps = vec![];
    for d in &req.deps {
        deps.push((engine.track(&source.table_name(&d.table)?).await?, source.condition(&d.where_, &d.params)?));
    }
    for (t, w) in source.implicit_deps(&cond)? {
        deps.push((engine.track(&source.table_name(&t)?).await?, w));
    }

    let system = source.system_id();
    // The tables' layouts too: after a change of their columns, old handles name another shape, whose clients
    // load again.
    let deps_key: Vec<String> = deps.iter().map(|(t, w)| format!("{}|{:x}|{}", t.name, t.layout, w)).collect();
    let base = format!(
        "r-{}",
        hash(&format!(
            "{system}|{}|{:x}|{:?}|{}|{}",
            table.name,
            table.layout,
            req.columns,
            cond,
            deps_key.join("|")
        ))
    );
    let fresh = || format!("{base}-{:x}", s.loads.fetch_add(1, Ordering::Relaxed) ^ (std::process::id() as u64) << 40);
    let refetch = || {
        tracing::debug!(table = %req.table, offset = %req.offset, "must-refetch");
        reply(&fresh(), json!([{ "headers": { "control": "must-refetch" } }]), &[], StatusCode::CONFLICT)
    };
    let key_prefix = table.name.clone();
    let pk = &table.pk;
    let columns: Option<Vec<String>> = match (&req.columns, table.schemaless()) {
        (None, true) => None,
        (asked, _) => {
            let mut columns = asked.clone().unwrap_or_else(|| table.columns.clone());
            if !table.schemaless() {
                for c in &columns {
                    anyhow::ensure!(table.columns.contains(c), "{} has no column {c:?}", req.table);
                }
            }
            for k in pk.iter().rev() {
                if !columns.contains(k) {
                    columns.insert(0, k.clone());
                }
            }
            Some(columns)
        }
    };
    let columns = &columns;

    // ---- first load in parts ----
    // A shape that reads no other table loads in parts of `chunk_rows` rows: each is a response, and the offset
    // `0_k` asks for part k. (Changes have positions past 0.) The last part says up to date, with the position
    // the client follows the shape from.
    let first = req.offset == "-1";
    let part = match parse_offset(&req.offset) {
        _ if first && deps.is_empty() && source.chunks() => {
            // The shape's shared load, while its parts are kept and the changes since are still kept too.
            let oids: Vec<u32> = std::iter::once(table.id).collect();
            let (handle, joined) = s.first_loads.begin(&base, fresh(), |pos| {
                pos.is_none_or(|pos| {
                    oids.iter().all(|&o| engine.floor(o) <= pos) && s.logs.lock().get(&base).is_none_or(|l| l.data.read().refetch.is_none_or(|r| r <= pos))
                })
            });
            if joined {
                s.metrics.shared_load();
            }
            Some((handle, 0usize))
        }
        Some((0, k)) if k > 0 => match &req.handle {
            Some(h) if h.starts_with(&format!("{base}-")) => Some((h.clone(), k as usize)),
            _ => return Ok(refetch()),
        },
        _ => None,
    };
    if let Some((handle, k)) = part {
        // A kept part never changes; the answer to `offset=-1` is the shape's load for the next second only.
        let cache = |kept: bool| if kept && !first { CATCH_UP } else { FIRST_LOAD };
        let (after, before, _guard) = match s.first_loads.next(&handle, k).await {
            crate::parts::Next::Kept(p) => {
                s.metrics.part(true);
                return Ok(reply_part(&handle, &p, cache(true)));
            }
            crate::parts::Next::Read { after, before, guard } => (after, before, guard),
            crate::parts::Next::Gone => return Ok(refetch()),
        };
        tracing::debug!(table = %req.table, part = k, "first load");
        s.metrics.part(false);
        let limit = engine.cfg.chunk_rows;
        let Some(chunk) = source.load_chunk(engine, &table, &cond, after.as_deref(), limit).await? else {
            s.first_loads.forget(&handle);
            return Ok(refetch());
        };
        let pos = before.map_or(chunk.pos, |b| b.min(chunk.pos));
        let mut body = Vec::with_capacity(chunk.rows.len() * 128 + 64);
        body.push(b'[');
        for row in chunk.rows {
            if body.len() > 1 {
                body.push(b',');
            }
            serde_json::to_writer(&mut body, &message(&key_prefix, pk, "insert", project(row, columns), None))?;
        }
        let last = chunk.next.is_none();
        let offset = if last {
            if body.len() > 1 {
                body.push(b',');
            }
            body.extend_from_slice(br#"{"headers":{"control":"up-to-date"}}"#);
            offset_of(pos)
        } else {
            offset_of((0, k as u32 + 1))
        };
        body.push(b']');
        // The parts stay until the sweep drops them: behind a caching proxy, clients that shared the first part
        // ask for the later ones after this client has finished.
        let p = crate::parts::Part {
            body: body.into(),
            offset,
            last,
            pos,
        };
        let mut res = reply_part(&handle, &p, FIRST_LOAD);
        if s.first_loads.read(&handle, k, chunk.next, p) && !first {
            res.headers_mut().insert("cache-control", HeaderValue::from_static(CATCH_UP));
        }
        return Ok(res);
    }

    // ---- first load ----
    if first {
        tracing::debug!(table = %req.table, "first load");
        let (rows, pos, snapshot) = source.first_load(engine, &table, &cond, &deps).await?;
        // A rule that reads other tables starts its log here when it has none, with the rows this client got:
        // then a change of those tables right after the load moves rows instead of loading the shape again.
        if let (Some(snapshot), false) = (snapshot, deps.is_empty()) {
            if !s.logs.lock().contains_key(&base) {
                let members = Members {
                    rows: rows.iter().map(|r| (key_of(&table.name, &table.pk, r), pk_of(&table.pk, r))).collect(),
                    snapshot,
                    sent: true,
                };
                let oids: Vec<u32> = std::iter::once(table.id).chain(deps.iter().map(|(t, _)| t.id)).collect();
                start_log(s, &base, &table, &cond, columns, &deps, oids, pos, None, Some(members));
            }
        }
        let mut body = Vec::with_capacity(rows.len() * 128 + 64);
        body.push(b'[');
        for row in rows {
            serde_json::to_writer(&mut body, &message(&key_prefix, pk, "insert", project(row, columns), None))?;
            body.push(b',');
        }
        body.extend_from_slice(br#"{"headers":{"control":"up-to-date"}}]"#);
        return Ok(reply_bytes(
            &fresh(),
            body,
            &[
                ("electric-offset", offset_of(pos)),
                ("electric-schema", "{}".into()),
                ("electric-up-to-date", String::new()),
            ],
            FIRST_LOAD,
        ));
    }

    // ---- changes since an offset ----
    let ours = req.handle.as_deref().is_some_and(|h| h.starts_with(&format!("{base}-")));
    // `offset=now`: no rows, only the changes from here on (a client that has the rows some other way).
    let now = req.offset == "now";
    let (handle, offset) = if now {
        (if ours { req.handle.clone().unwrap_or_default() } else { fresh() }, engine.head())
    } else {
        if !ours {
            return Ok(refetch());
        }
        let Some(offset) = parse_offset(&req.offset) else {
            return Ok(error(StatusCode::BAD_REQUEST, format!("bad offset {:?}", req.offset)));
        };
        (req.handle.clone().unwrap_or_default(), offset)
    };
    let live = req.live && !now;
    let oids: Vec<u32> = std::iter::once(table.id).chain(deps.iter().map(|(t, _)| t.id)).collect();
    // Older than what is kept (or from before a lost slot): start over.
    if oids.iter().any(|&o| engine.floor(o) > offset) {
        return Ok(refetch());
    }
    let existing = s.logs.lock().get(&base).cloned();
    let log = match existing {
        Some(log) => log,
        None => {
            // Prepared outside the lock: an indexed rule loads what it reads from the database.
            let indexed = source.indexed(engine, &table, &cond, offset).await?;
            // A rule that reads other tables keeps the rows the shape has, to send the rows their changes move.
            // A source that can't read them makes clients load the shape again instead.
            let members = match (&indexed, deps.is_empty()) {
                (None, false) => source.rows_now(engine, &table, &cond).await?.map(|(rows, snapshot)| Members {
                    rows: rows.into_iter().map(|r| (key_of(&table.name, &table.pk, &r), pk_of(&table.pk, &r))).collect(),
                    snapshot,
                    sent: false,
                }),
                _ => None,
            };
            start_log(s, &base, &table, &cond, columns, &deps, oids.clone(), offset, indexed, members)
        }
    };
    // Subscribe before reading, so new messages between the read and the wait still wake us. Only this shape's
    // messages wake its clients, not every commit to the table: a client (or a caching proxy in front) makes one
    // request per batch of changes that concern it.
    let mut changed = log.changed.subscribe();
    let deadline = tokio::time::Instant::now() + engine.cfg.long_poll;
    // A client behind what the log keeps in memory reads from the change log on disk, a page at a time.
    let cold = !log.catch_up(s, offset).await?;
    if live && req.sse {
        // A client that must load the shape again is told now; one that must later is told when it reconnects.
        if log.data.read().page(offset, 0, b"").is_none() {
            return Ok(refetch());
        }
        return Ok(stream_live(s, log, &handle, offset, changed, req.cursor));
    }
    loop {
        let read = if cold {
            log.cold_page(s, offset, b",").await?
        } else {
            log.data.read().page(offset, PAGE, b",")
        };
        let Some((page, next, caught_up)) = read else {
            return Ok(refetch());
        };
        if page.is_empty() && caught_up && live && tokio::time::Instant::now() < deadline {
            let _ = tokio::time::timeout_at(deadline, changed.changed()).await;
            continue;
        }
        let mut body = Vec::with_capacity(page.len() + 48);
        body.push(b'[');
        body.extend_from_slice(&page);
        let mut headers = vec![("electric-offset", offset_of(next))];
        if caught_up {
            if !page.is_empty() {
                body.push(b',');
            }
            body.extend_from_slice(br#"{"headers":{"control":"up-to-date"}}"#);
            headers.push(("electric-up-to-date", String::new()));
        }
        body.push(b']');
        if live {
            headers.push((
                "electric-cursor",
                next_cursor(req.cursor, std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs()).to_string(),
            ));
        } else {
            headers.push(("electric-schema", "{}".into()));
        }
        // An answer to `offset=now` is only right now.
        let cache = if now {
            "no-store"
        } else if live {
            LIVE
        } else {
            CATCH_UP
        };
        return Ok(reply_bytes(&handle, body, &headers, cache));
    }
}

/// The shape's log, started at `start` unless it has one already.
#[allow(clippy::too_many_arguments)]
fn start_log(
    s: &Arc<Shapes>,
    base: &str,
    table: &Tracked,
    cond: &str,
    columns: &Option<Vec<String>>,
    deps: &[(Tracked, String)],
    oids: Vec<u32>,
    start: Pos,
    indexed: Option<Arc<dyn Indexed>>,
    members: Option<Members>,
) -> Arc<ShapeLog> {
    let mut logs = s.logs.lock();
    if let Some(log) = logs.get(base) {
        return log.clone();
    }
    let log = Arc::new(ShapeLog {
        table: table.clone(),
        where_sql: cond.to_owned(),
        indexed,
        columns: columns.clone(),
        deps: deps.to_vec(),
        update: Default::default(),
        changed: watch::Sender::new(0),
        wake: Default::default(),
        members: Mutex::new(members),
        data: RwLock::new(ShapeData {
            start,
            done: start,
            entries: VecDeque::new(),
            refetch: None,
            used: Instant::now(),
        }),
    });
    logs.insert(base.to_owned(), log.clone());
    tokio::spawn(follow(s.clone(), Arc::downgrade(&log), oids));
    log
}

/// The messages of one shape (a table, a condition, columns), computed once for all of its clients.
pub struct ShapeLog {
    table: Tracked,
    where_sql: String,
    /// Computes the messages itself, where the source keeps what the rule reads (see `source::Indexed`).
    indexed: Option<Arc<dyn Indexed>>,
    columns: Option<Vec<String>>,
    deps: Vec<(Tracked, String)>,
    /// Held while the log is brought up to date, so clients that wake together evaluate the changes once.
    update: tokio::sync::Mutex<()>,
    /// Bumped when `entries` or `refetch` change: what live clients of the shape wait on.
    changed: watch::Sender<u64>,
    /// Wakes the log's task for a change that may concern it, when the router knows (see `route`).
    wake: Arc<tokio::sync::Notify>,
    data: RwLock<ShapeData>,
    /// For a rule that reads other tables, where the source can read the shape's rows (`Source::rows_now`):
    /// the rows the shape has, so a change of those tables sends the rows it moved in and out.
    members: Mutex<Option<Members>>,
}

/// The rows a shape has as of its log's `done`, by key (their primary key's values).
struct Members {
    rows: HashMap<String, Row>,
    /// The snapshot `rows` were last read in: a change of another table that it saw is already in `rows`.
    snapshot: String,
    /// Whether the log has the messages for what the snapshot saw. Not when the rows were read for a new log:
    /// its clients loaded the shape before, so a change in between makes them load again.
    sent: bool,
}

struct ShapeData {
    /// Changes after `start` and up to `done` are in `entries`.
    start: Pos,
    done: Pos,
    /// Serialized messages, by the position of their change.
    entries: VecDeque<(Pos, Arc<[u8]>)>,
    /// The last change that may change which rows the shape has (a truncate, a matching row of a dep):
    /// clients before it load the shape again.
    refetch: Option<Pos>,
    used: Instant,
}

impl ShapeData {
    /// The messages after `offset`, at most about `max` of them, joined by `sep`; the offset after them; and
    /// whether they reach the head. `None` when the client must load the shape again.
    fn page(&self, offset: Pos, max: usize, sep: &[u8]) -> Option<(Vec<u8>, Pos, bool)> {
        if self.refetch.is_some_and(|r| r > offset) {
            return None;
        }
        let (body, last, all) = page_of(&self.entries, offset, max, sep);
        // Caught up: the client is at the head, so a quiet table never falls behind what is kept.
        let next = if all { self.done.max(offset) } else { last.unwrap_or(offset) };
        Some((body, next, all))
    }
}

/// The messages of `entries` after `offset`, at most about `max`, joined by `sep`; the position of the last one;
/// and whether that was all of them. A page never ends inside a position: an offset there would skip the rest.
fn page_of(entries: &VecDeque<(Pos, Arc<[u8]>)>, offset: Pos, max: usize, sep: &[u8]) -> (Vec<u8>, Option<Pos>, bool) {
    let from = entries.partition_point(|(p, _)| *p <= offset);
    let mut end = entries.len().min(from + max);
    while end < entries.len() && end > from && entries[end].0 == entries[end - 1].0 {
        end += 1;
    }
    let page = entries.range(from..end);
    let mut body = Vec::with_capacity(page.clone().map(|(_, b)| b.len() + sep.len()).sum());
    for (i, (_, m)) in page.enumerate() {
        if i > 0 {
            body.extend_from_slice(sep);
        }
        body.extend_from_slice(m);
    }
    (body, (end > from).then(|| entries[end - 1].0), end == entries.len())
}

impl ShapeLog {
    /// Brings the log up to date for a client at `offset`, including changes from before what it has when they
    /// are still in memory. Says whether the log now covers the client; if not, it reads from disk (`cold_page`).
    async fn catch_up(&self, s: &Arc<Shapes>, offset: Pos) -> Result<bool> {
        self.data.write().used = Instant::now();
        let engine = &s.engine;
        let in_memory = self.oids().all(|o| engine.with_log(o, |log, _| log.floor <= offset));
        self.advance(s, in_memory.then_some(offset)).await?;
        Ok(self.data.read().start <= offset)
    }

    /// The shape's table and the tables its rule reads.
    fn oids(&self) -> impl Iterator<Item = u32> + '_ {
        std::iter::once(self.table.id).chain(self.deps.iter().map(|(t, _)| t.id))
    }

    /// A page for a client from before what the log keeps in memory: the changes after `offset` up to the end of
    /// a segment on disk (or the log's start), evaluated for this request only. Such a page never changes, so a
    /// caching proxy keeps it; the client comes back for the next one until it reaches the log.
    async fn cold_page(&self, s: &Arc<Shapes>, offset: Pos, sep: &[u8]) -> Result<Option<(Vec<u8>, Pos, bool)>> {
        let (start, refetch) = {
            let d = self.data.read();
            (d.start, d.refetch)
        };
        if refetch.is_some_and(|r| r > offset) {
            return Ok(None);
        }
        let to = s.engine.chunk_end(offset).map_or(start, |e| e.min(start));
        if to <= offset {
            return Ok(None);
        }
        tracing::debug!(table = %self.table.name, ?offset, ?to, "a client behind memory: reading old changes");
        let (entries, refetch) = self.evaluate(s, offset, to, None, false).await?;
        if refetch.is_some() {
            return Ok(None);
        }
        let (body, last, all) = page_of(&entries.into(), offset, PAGE, sep);
        Ok(Some((body, if all { to } else { last.unwrap_or(to) }, false)))
    }

    /// Identifies the log in the router.
    fn id(&self) -> usize {
        self as *const Self as usize
    }

    /// Adds the messages of new changes, and of changes from `offset` on when given. Says whether a client
    /// waiting at the head has something new.
    async fn advance(&self, s: &Arc<Shapes>, offset: Option<Pos>) -> Result<bool> {
        let engine = &s.engine;
        let routed = self.indexed.is_some() && s.router.routed(self.table.id, self.id());
        let head = engine.with_log(self.table.id, |_, head| head);
        {
            let mut d = self.data.write();
            let offset = offset.unwrap_or(d.start);
            // What the table's log no longer has goes here too.
            let floor = engine.with_log(self.table.id, |log, _| log.floor);
            if d.start < floor {
                let gone = d.entries.partition_point(|(p, _)| *p <= floor);
                d.entries.drain(..gone);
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
            let (entries, refetch) = self.evaluate(s, offset, start, None, false).await?;
            let mut d = self.data.write();
            for e in entries.into_iter().rev() {
                d.entries.push_front(e);
            }
            d.start = offset;
            d.refetch = d.refetch.max(refetch);
        }
        // A routed shape gets the changes of its table that may concern it, up to where they were dispatched.
        let (head, hits) = match routed.then(|| s.router.take(engine, self.table.id, self.id())).flatten() {
            Some((at, hits)) => (at, Some(hits)),
            None => (head, None),
        };
        if done < head {
            let (entries, refetch) = self.evaluate(s, done, head, hits, true).await?;
            let mut d = self.data.write();
            news = !entries.is_empty() || refetch.is_some();
            d.entries.extend(entries);
            d.done = head;
            d.refetch = d.refetch.max(refetch);
        }
        // Registered (again) before the next update, with the values as of `done`: no change in between goes
        // unrouted.
        if let Some(r) = self.indexed.as_ref().and_then(|i| i.route()) {
            let done = self.data.read().done;
            s.router.register(engine, self.table.id, self.id(), r, &self.wake, done);
        }
        if news {
            self.changed.send_modify(|v| *v += 1);
        }
        Ok(news)
    }

    /// The messages for the changes in (from, to], and the last change that makes clients load again.
    /// `ahead` is true for the changes after `done`, which can move rows (see `members`); changes from before
    /// `start` (for an older client) make clients load again instead.
    async fn evaluate(&self, s: &Arc<Shapes>, from: Pos, to: Pos, hits: Option<Vec<Arc<Change>>>, ahead: bool) -> Result<(Vec<(Pos, Arc<[u8]>)>, Option<Pos>)> {
        let engine = &s.engine;
        if let Some(ix) = &self.indexed {
            let out = ix.evaluate(engine, from, to, hits).await?;
            let mut entries = vec![];
            for (c, new_in, old_in) in &out.changes {
                if let Some(m) = self.message_for(c, *new_in, *old_in, c.new.clone(), c.old.clone()) {
                    entries.push((c.pos, m));
                }
            }
            for (pos, entered, row) in out.moves {
                let op = if entered { "insert" } else { "delete" };
                let m = message(&self.table.name, &self.table.pk, op, project(row, &self.columns), None);
                entries.push((pos, Arc::from(serde_json::to_vec(&m)?)));
            }
            // By position; at one position, the rows a change moved come after the change's own message.
            entries.sort_by_key(|(p, _)| *p);
            return Ok((entries, out.refetch));
        }
        let range = |id| engine.changes(id, from, to);
        let mut refetch = None;
        let moves = ahead && self.members.lock().is_some();
        // The transactions whose changes to other tables may have moved rows in or out of the shape.
        let mut moved: Vec<u32> = vec![];
        // A row that a subquery of the rule reads changed in a way that matters: the shape's rows may differ now.
        for (dep, where_sql) in &self.deps {
            // Changes no longer kept make clients load the shape again.
            let Some(changes) = range(dep.id)? else {
                refetch = refetch.max(Some(to));
                continue;
            };
            for chunk in changes.chunks(PAGE) {
                for e in evaluate(s, dep, where_sql, chunk, to).await?.iter() {
                    let c = &chunk[e.i];
                    if !(c.op == Op::Truncate || e.new_in || e.old_in) {
                        continue;
                    }
                    let seen = self.members.lock().as_ref().map(|m| (engine.source.seen_by(&m.snapshot, c), m.sent));
                    match seen {
                        Some((false, _)) if moves && c.op != Op::Truncate => moved.push(c.xid),
                        // Already in the rows, and in the log's messages.
                        Some((true, true)) if moves && c.op != Op::Truncate => {}
                        _ => {
                            tracing::debug!(table = %self.table.name, dep = %dep.name, ?seen, moves, ahead, "rows may have moved: clients load again");
                            refetch = refetch.max(Some(c.pos))
                        }
                    }
                }
            }
        }
        let Some(changes) = range(self.table.id)? else {
            return Ok((vec![], Some(to)));
        };
        let mut entries = vec![];
        for chunk in changes.chunks(PAGE) {
            if let Some(t) = chunk.iter().rev().find(|c| c.op == Op::Truncate) {
                refetch = refetch.max(Some(t.pos));
                if let Some(m) = self.members.lock().as_mut() {
                    m.rows.clear();
                }
            }
            for e in evaluate(s, &self.table, &self.where_sql, chunk, to).await?.iter() {
                let c = &chunk[e.i];
                if let Some(m) = self.message_for(c, e.new_in, e.old_in, e.new_row.clone(), e.old_row.clone()) {
                    entries.push((c.pos, m));
                }
                if ahead {
                    self.track_member(c, e);
                }
            }
        }
        if !moved.is_empty() {
            entries.extend(self.moves(engine, to, &mut moved).await?);
        }
        Ok((entries, refetch))
    }

    fn pk_of(&self, row: &Row) -> Row {
        pk_of(&self.table.pk, row)
    }

    /// Keeps `members` in step with a change of the shape's own table.
    fn track_member(&self, c: &Change, e: &Evaluated) {
        let mut members = self.members.lock();
        let Some(m) = members.as_mut() else { return };
        let (name, pk) = (&self.table.name, &self.table.pk);
        if let Some(old) = e.old_row.as_ref().or(c.old.as_ref()) {
            m.rows.remove(&key_of(name, pk, old));
        }
        if e.new_in {
            if let Some(new) = e.new_row.as_ref().or(c.new.as_ref()) {
                m.rows.insert(key_of(name, pk, new), self.pk_of(new));
            }
        }
    }

    /// The rows that changes of other tables (by the transactions `xids`) moved into the shape or out of it, as
    /// messages at `to`, after the changes of the shape's own table there. The rows are read now, so they may
    /// already show later changes; those changes' own messages follow, and say the same again.
    async fn moves(&self, engine: &Arc<Engine>, to: Pos, xids: &mut Vec<u32>) -> Result<Vec<(Pos, Arc<[u8]>)>> {
        let Some((now, snapshot)) = engine.source.rows_now(engine, &self.table, &self.where_sql).await? else {
            return Ok(vec![]);
        };
        xids.retain(|&x| x != 0);
        xids.sort_unstable();
        xids.dedup();
        let (name, pk) = (&self.table.name, &self.table.pk);
        let now: HashMap<String, Row> = now.into_iter().map(|r| (key_of(name, pk, &r), r)).collect();
        let mut members = self.members.lock();
        let Some(m) = members.as_mut() else { return Ok(vec![]) };
        let mut out = vec![];
        for (key, row) in &now {
            if !m.rows.contains_key(key) {
                let msg = message_of(name, pk, "insert", project(row.clone(), &self.columns), xids);
                out.push((to, Arc::from(serde_json::to_vec(&msg)?)));
            }
        }
        for (key, row) in &m.rows {
            if !now.contains_key(key) {
                let msg = message_of(name, pk, "delete", row.clone(), xids);
                out.push((to, Arc::from(serde_json::to_vec(&msg)?)));
            }
        }
        m.rows = now.into_iter().map(|(k, r)| (k, self.pk_of(&r))).collect();
        m.snapshot = snapshot;
        m.sent = true;
        Ok(out)
    }

    /// The message a change makes for this shape's clients, if any.
    fn message_for(&self, c: &Change, new_in: bool, old_in: bool, new_row: Option<Row>, old_row: Option<Row>) -> Option<Arc<[u8]>> {
        if c.op == Op::Truncate {
            return None;
        }
        let xid = (c.xid != 0).then_some(c.xid);
        let (name, pk) = (&self.table.name, &self.table.pk);
        let old_in = if c.op == Op::Update && c.old.is_none() { true } else { old_in };
        let m = if new_in {
            let row = new_row.unwrap_or_default();
            if c.op == Op::Update && old_in {
                // Where the source says which fields changed, only those go: clients merge them into the row.
                let row = match &c.changed {
                    Some(changed) => changed_only(row, pk, changed, &self.columns),
                    None => project(row, &self.columns),
                };
                message(name, pk, "update", row, xid)
            } else {
                message(name, pk, "insert", project(row, &self.columns), xid)
            }
        } else if old_in && (c.old.is_some() || c.new.is_some()) {
            let row = old_row.or(new_row).unwrap_or_default();
            message(name, pk, "delete", project(row, &self.columns), xid)
        } else {
            return None;
        };
        serde_json::to_vec(&m).ok().map(Arc::from)
    }
}

/// A part of a first load, as read or as kept.
fn reply_part(handle: &str, p: &crate::parts::Part, cache: &'static str) -> Response {
    let mut headers = vec![("electric-schema", "{}".to_owned()), ("electric-offset", p.offset.clone())];
    if p.last {
        headers.push(("electric-up-to-date", String::new()));
    }
    reply_bytes(handle, p.body.clone(), &headers, cache)
}

fn reply_bytes(handle: &str, body: impl Into<axum::body::Body>, headers: &[(&'static str, String)], cache: &'static str) -> Response {
    let mut h = HeaderMap::new();
    h.insert("content-type", HeaderValue::from_static("application/json"));
    h.insert("cache-control", HeaderValue::from_static(cache));
    h.insert("electric-handle", HeaderValue::from_str(handle).unwrap_or(HeaderValue::from_static("")));
    for (k, v) in headers {
        if let Ok(v) = HeaderValue::from_str(v) {
            h.insert(HeaderName::from_static(k), v);
        }
    }
    (StatusCode::OK, h, body.into()).into_response()
}

/// How often a quiet SSE response sends a comment, so proxies keep the connection.
const KEEP_ALIVE: Duration = Duration::from_secs(15);

/// Live changes as server-sent events, like Electric's: each message is an event, and each batch ends with an
/// `up-to-date` message whose `global_last_seen_lsn` is where the client resumes (`<it>_0`) when the response
/// ends, after `SSE_TIMEOUT_MS`.
fn stream_live(s: &Arc<Shapes>, log: Arc<ShapeLog>, handle: &str, mut offset: Pos, mut changed: watch::Receiver<u64>, cursor: u64) -> Response {
    let (tx, rx) = tokio::sync::mpsc::channel::<Vec<u8>>(8);
    let end = tokio::time::Instant::now() + s.engine.cfg.sse_timeout;
    let source = s.engine.source.clone();
    let started = offset;
    let s = s.clone();
    tokio::spawn(async move {
        let mut first = true;
        loop {
            // A client behind what the log keeps in memory gets the old changes from disk first.
            let behind = log.data.read().start > offset;
            let page = if behind {
                log.cold_page(&s, offset, b"\n\ndata: ").await.unwrap_or_else(|e| {
                    tracing::warn!("can't read old changes for a live client: {e:#}");
                    None
                })
            } else {
                log.data.read().page(offset, PAGE, b"\n\ndata: ")
            };
            // The client must load the shape again: it is told when it reconnects.
            let Some((body, next, caught_up)) = page else { break };
            let mut out = vec![];
            if !body.is_empty() {
                out.extend_from_slice(b"data: ");
                out.extend_from_slice(&body);
                out.extend_from_slice(b"\n\n");
            }
            offset = next;
            if caught_up && (first || !body.is_empty()) {
                first = false;
                let lsn = source.resume_lsn(next);
                out.extend_from_slice(format!(r#"data: {{"headers":{{"control":"up-to-date","global_last_seen_lsn":"{lsn}"}}}}"#).as_bytes());
                out.extend_from_slice(b"\n\n");
            }
            if !out.is_empty() && tx.send(out).await.is_err() {
                break;
            }
            if !caught_up {
                continue;
            }
            tokio::select! {
                r = changed.changed() => if r.is_err() { break },
                _ = tokio::time::sleep(KEEP_ALIVE) => {
                    log.data.write().used = Instant::now();
                    if tx.send(b": keep-alive\n\n".to_vec()).await.is_err() {
                        break;
                    }
                }
                _ = tokio::time::sleep_until(end) => break,
                _ = tx.closed() => break,
            }
        }
    });
    let stream = futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|b| (Ok::<_, std::convert::Infallible>(b), rx)) });
    let mut h = HeaderMap::new();
    h.insert("content-type", HeaderValue::from_static("text/event-stream"));
    h.insert("cache-control", HeaderValue::from_static("no-cache"));
    // Tells nginx not to buffer the response.
    h.insert("x-accel-buffering", HeaderValue::from_static("no"));
    h.insert("electric-handle", HeaderValue::from_str(handle).unwrap_or(HeaderValue::from_static("")));
    h.insert(
        "electric-offset",
        HeaderValue::from_str(&offset_of(started)).unwrap_or(HeaderValue::from_static("")),
    );
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
    h.insert("electric-cursor", HeaderValue::from(next_cursor(cursor, now)));
    (StatusCode::OK, h, axum::body::Body::from_stream(stream)).into_response()
}

/// Keeps a shape's log up to date while it is kept: evaluates each batch of commits to its tables once and wakes
/// its live clients only when the batch has messages for them.
async fn follow(s: Arc<Shapes>, log: std::sync::Weak<ShapeLog>, oids: Vec<u32>) {
    let mut versions: Vec<watch::Receiver<u64>> = oids.iter().map(|&o| s.engine.with_log(o, |l, _| l.version.subscribe())).collect();
    let (table, id) = (oids[0], log.as_ptr() as usize);
    loop {
        // Subscribed first, then brought up to date, so a commit in between isn't missed.
        let Some(l) = log.upgrade() else { break };
        if let Err(e) = l.advance(&s, None).await {
            tracing::warn!("shape log update failed: {e:#}");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        // A routed shape wakes for its own table only when the router has a change for it.
        let routed = s.router.routed(table, id);
        let wake = l.wake.clone();
        drop(l);
        let mut waits: Vec<BoxFuture<'_, bool>> = versions
            .iter_mut()
            .skip(usize::from(routed))
            .map(|v| async { v.changed().await.is_err() }.boxed())
            .collect();
        if routed {
            waits.push(
                async move {
                    wake.notified().await;
                    false
                }
                .boxed(),
            );
        }
        // Wakes now and then to notice that the sweep dropped the log.
        if let Ok((true, _, _)) = tokio::time::timeout(Duration::from_secs(30), futures::future::select_all(waits)).await {
            break;
        }
    }
    s.router.unregister(table, id);
}

/// Drops the logs of shapes nobody asked for in a while.
pub async fn sweep(s: Arc<Shapes>) {
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        let used: std::collections::HashSet<(u32, u64, String)> = {
            let mut logs = s.logs.lock();
            logs.retain(|_, l| l.data.read().used.elapsed() < Duration::from_secs(300));
            logs.values()
                .flat_map(|l| std::iter::once((&l.table, &l.where_sql)).chain(l.deps.iter().map(|(t, w)| (t, w))))
                .map(|(t, w)| (t.id, t.layout, w.clone()))
                .collect()
        };
        s.first_loads.sweep();
        // Compiled conditions carry their params (one per user, often): keep only those of the shapes kept.
        s.predicates.lock().retain(|k, _| used.contains(k));
    }
}

/// Evaluates a shape's condition on each change's old and new row: here when it compiles, otherwise in the
/// database, so it means exactly what the first load meant. Live clients of the same shape wake up together with
/// the same changes: they share one query.
async fn evaluate(s: &Arc<Shapes>, table: &Tracked, cond: &str, changes: &[Arc<Change>], at: Pos) -> Result<Arc<Vec<Evaluated>>> {
    let source = s.engine.source.clone();
    let compiled = s
        .predicates
        .lock()
        .entry((table.id, table.layout, cond.to_owned()))
        .or_insert_with(|| source.compile(table, cond))
        .clone();
    if let Some(p) = compiled {
        return Ok(Arc::new(
            changes
                .iter()
                .enumerate()
                .map(|(i, c)| Evaluated {
                    i,
                    new_in: p.matches(c, false),
                    old_in: p.matches(c, true),
                    new_row: c.new.clone(),
                    old_row: c.old.clone(),
                })
                .collect(),
        ));
    }
    let key = format!(
        "{}\0{cond}\0{}\0{}\0{}",
        table.name,
        offset_of(changes[0].pos),
        offset_of(changes[changes.len() - 1].pos),
        changes.len()
    );
    let fut = {
        let mut evals = s.evaluations.lock();
        if let Some(f) = evals.get(&key) {
            f.clone()
        } else {
            let (table, cond, changes) = (table.clone(), cond.to_owned(), changes.to_vec());
            let f = async move { source.evaluate(&table, &cond, &changes, at).await.map(Arc::new).map_err(Arc::new) }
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

#[cfg(test)]
mod tests {

    #[test]
    fn database_outages_are_retryable() {
        use axum::http::StatusCode;
        let bad = anyhow::anyhow!("table: \"a.b.c\" is not a table name");
        assert_eq!(super::status_of(&bad), StatusCode::BAD_REQUEST);
        let io = mongodb::error::Error::from(std::io::Error::from(std::io::ErrorKind::ConnectionRefused));
        assert_eq!(
            super::status_of(&anyhow::Error::from(io).context("first load")),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[test]
    fn cursor_is_shared_by_clients_and_always_moves_on() {
        assert_eq!(super::next_cursor(0, 2000), 100);
        assert_eq!(super::next_cursor(100, 2005), 101);
        assert_eq!(super::next_cursor(5, 2000), super::next_cursor(5, 2019));
    }
}
