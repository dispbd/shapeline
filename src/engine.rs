//! The change log: reads the WAL through a logical replication slot and keeps recent changes per table in
//! memory, for the shape handler to filter.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use deadpool_postgres::Pool;
use futures::future::{BoxFuture, FutureExt, Shared};
use parking_lot::{Mutex, RwLock};
use pgwire_replication::{Lsn, ReplicationClient, ReplicationConfig, ReplicationEvent, TlsConfig};
use serde_json::{Map, Value};
use tokio::sync::watch;
use tracing::{info, warn};

use crate::pgoutput::{self, Message, Relation, TextRow};
use crate::sql::{ident, literal};
use crate::Config;

/// A place in the change stream: the commit LSN of a transaction and the index of a change in it.
pub type Pos = (u64, u32);
/// "Everything of the transactions up to this LSN".
pub const LAST: u32 = i32::MAX as u32;

pub fn offset_of(p: Pos) -> String {
    format!("{}_{}", p.0, p.1)
}

pub fn parse_offset(s: &str) -> Option<Pos> {
    let (a, b) = s.split_once('_')?;
    Some((a.parse().ok()?, b.parse().ok()?))
}

pub type Row = Map<String, Value>;

/// A transaction being read: its commit LSN, its xid, and its changes by relation.
type OpenTx = (u64, u32, Vec<(u32, Change)>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Insert,
    Update,
    Delete,
    Truncate,
}

#[derive(Debug)]
pub struct Change {
    pub pos: Pos,
    pub xid: u32,
    pub op: Op,
    pub new: Option<Row>,
    pub old: Option<Row>,
    pub at: Instant,
}

pub struct TableLog {
    pub changes: Vec<Arc<Change>>,
    /// Every change after this is in `changes`.
    pub floor: Pos,
    /// Bumped on every commit that adds changes; live requests wait on it.
    pub version: watch::Sender<u64>,
}

#[derive(Default)]
struct State {
    logs: HashMap<u32, TableLog>,
    /// The last transaction in the logs (or the slot's start): every change up to it has arrived.
    head: u64,
    /// The server's position from keepalives and messages.
    seen: u64,
}

/// A table as a request names it, after it was set up for replication.
#[derive(Clone)]
pub struct Tracked {
    pub oid: u32,
    pub sql_name: String,
    /// The table's schema: unqualified names in a `where` (a subquery's table) are looked up there first.
    pub schema: String,
    /// Every column, in table order: what a request without `columns` gets.
    pub columns: Vec<String>,
    /// The primary key's columns, for message keys.
    pub pk: Vec<String>,
    /// Each column's type oid.
    pub types: HashMap<String, u32>,
}

type TrackFuture = Shared<BoxFuture<'static, Result<Tracked, Arc<anyhow::Error>>>>;

pub struct Engine {
    pub cfg: Config,
    pub pool: Pool,
    state: RwLock<State>,
    pub system_id: RwLock<String>,
    tracking: Mutex<HashMap<String, TrackFuture>>,
    /// True once the stream has read the WAL up to where it was at start.
    pub ready: watch::Sender<bool>,
}

const MARK: &str = "shapeline";

impl Engine {
    pub fn new(cfg: Config, pool: Pool) -> Arc<Self> {
        Arc::new(Engine {
            cfg,
            pool,
            state: Default::default(),
            system_id: Default::default(),
            tracking: Default::default(),
            ready: watch::channel(false).0,
        })
    }

    /// Checks the database and creates the publication; fails with a message that says what to fix.
    pub async fn prepare(&self) -> Result<()> {
        let db = self.pool.get().await.context("can't connect to DATABASE_URL")?;
        let wal: String = db.query_one("show wal_level", &[]).await?.get(0);
        if wal != "logical" {
            bail!("shapeline needs wal_level=logical, and this Postgres has {wal}. Set it in postgresql.conf (or start the container with `-c wal_level=logical`) and restart Postgres.");
        }
        let scs: String = db.query_one("show standard_conforming_strings", &[]).await?.get(0);
        if scs != "on" {
            bail!("shapeline needs standard_conforming_strings=on (the default).");
        }
        if self.cfg.install {
            let p = &self.cfg.publication;
            db.batch_execute(&format!(
                "do $$ begin if not exists (select 1 from pg_publication where pubname = {}) then create publication {}; end if; end $$",
                literal(p),
                ident(p)
            ))
            .await
            .context("can't create the publication; create it yourself and set INSTALL=false")?;
        }
        Ok(())
    }

    /// The table named `name` (as `"schema"."table"`), set up for replication the first time it is asked for.
    pub async fn track(self: &Arc<Self>, name: &str) -> Result<Tracked> {
        let fut = {
            let mut tracking = self.tracking.lock();
            if let Some(f) = tracking.get(name) {
                f.clone()
            } else {
                let this = self.clone();
                let key = name.to_owned();
                let f = async move { this.install(&key).await.map_err(Arc::new) }.boxed().shared();
                tracking.insert(name.to_owned(), f.clone());
                f
            }
        };
        let r = fut.await;
        if r.is_err() {
            // Tried again by the next request: the table may not exist yet.
            self.tracking.lock().remove(name);
        }
        r.map_err(|e| anyhow::anyhow!("{e:#}"))
    }

    async fn install(&self, name: &str) -> Result<Tracked> {
        let db = self.pool.get().await?;
        let found = db.query_opt("select c.oid::int8, n.nspname, c.relname, c.relreplident::text from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.oid = to_regclass($1) and c.relkind in ('r', 'p')", &[&name]).await?;
        let Some(row) = found else { bail!("no table {name} in the database") };
        let oid = row.get::<_, i64>(0) as u32;
        let schema: String = row.get(1);
        let sql_name = format!("{}.{}", ident(&schema), ident(row.get(2)));
        let sql = "select exists (select 1 from pg_publication_rel r join pg_publication p on p.oid = r.prpubid where p.pubname = $1 and r.prrelid = $2::int8::oid) or exists (select 1 from pg_publication where pubname = $1 and puballtables)";
        let published: bool = db.query_one(sql, &[&self.cfg.publication, &(oid as i64)]).await?.get(0);
        let mut identity: String = row.get(3);
        let mut ok = published;
        if self.cfg.install && (identity != "f" || !ok) {
            let mut sql = format!("alter table {sql_name} replica identity full;");
            if !ok {
                sql += &format!("alter publication {} add table {sql_name};", ident(&self.cfg.publication));
            }
            db.batch_execute(&sql).await.with_context(|| format!("can't prepare {name} for replication"))?;
            identity = "f".into();
            ok = true;
        }
        if identity != "f" || !ok {
            bail!("{name} is not ready for replication: run `alter table {sql_name} replica identity full; alter publication {} add table {sql_name};`, or set INSTALL=true", ident(&self.cfg.publication));
        }
        let cols = db
            .query(
                "select a.attname::text, coalesce(a.attnum = any(i.indkey), false), a.atttypid::int8 from pg_attribute a left join pg_index i on i.indrelid = a.attrelid and i.indisprimary where a.attrelid = $1::int8::oid and a.attnum > 0 and not a.attisdropped order by a.attnum",
                &[&(oid as i64)],
            )
            .await?;
        let columns: Vec<String> = cols.iter().map(|r| r.get(0)).collect();
        let pk: Vec<String> = cols.iter().filter(|r| r.get::<_, bool>(1)).map(|r| r.get(0)).collect();
        let types = cols.iter().map(|r| (r.get::<_, String>(0), r.get::<_, i64>(2) as u32)).collect();
        if pk.is_empty() {
            bail!("{name} has no primary key; shapes need one to identify rows");
        }
        let mut st = self.state.write();
        let head = st.head;
        st.logs.entry(oid).or_insert_with(|| TableLog {
            changes: vec![],
            floor: (head, LAST),
            version: watch::channel(0).0,
        });
        Ok(Tracked {
            oid,
            sql_name,
            schema,
            columns,
            pk,
            types,
        })
    }

    /// Runs `f` on the log of `oid`.
    pub fn with_log<T>(&self, oid: u32, f: impl FnOnce(&TableLog, u64) -> T) -> T {
        let st = self.state.read();
        f(st.logs.get(&oid).expect("tracked tables have a log"), st.head)
    }

    // ---- the stream ----

    /// Reads the WAL for as long as the service runs, reconnecting with a growing delay.
    pub async fn replicate(self: Arc<Self>) {
        let mut backoff = Duration::from_secs(1);
        let mut failing = false;
        loop {
            match self.clone().stream(&mut backoff, &mut failing).await {
                Ok(()) => return,
                Err(e) => {
                    if !failing {
                        warn!("replication stopped, reconnecting: {e:#}");
                    }
                    failing = true;
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    }

    async fn stream(self: Arc<Self>, backoff: &mut Duration, failing: &mut bool) -> Result<()> {
        let cfg = &self.cfg;
        let db = self.pool.get().await?;
        let slot = &cfg.slot;
        let other: Option<String> = db
            .query_opt(
                "select database::text from pg_replication_slots where slot_name = $1 and database <> current_database()",
                &[slot],
            )
            .await?
            .map(|r| r.get(0));
        if let Some(other) = other {
            bail!("the slot {slot} belongs to the database {other}. Slots are shared by the whole server: set SLOT to another name.");
        }
        let mut state = db
            .query_opt(
                "select confirmed_flush_lsn::text, wal_status from pg_replication_slots where slot_name = $1",
                &[slot],
            )
            .await?;
        if state.as_ref().is_some_and(|r| r.get::<_, Option<String>>(1).as_deref() == Some("lost")) {
            db.execute("select pg_drop_replication_slot($1)", &[slot]).await?;
            state = None;
        }
        let confirmed = state.and_then(|r| r.get::<_, Option<String>>(0));
        let (from, ack) = match confirmed {
            None => {
                let lsn: String = db
                    .query_one("select lsn::text from pg_create_logical_replication_slot($1, 'pgoutput')", &[slot])
                    .await?
                    .get(0);
                let from = Lsn::parse(&lsn)?.as_u64();
                // A new slot can't say what happened before it: every client loads its shapes again.
                let mut st = self.state.write();
                st.head = from - 1;
                for log in st.logs.values_mut() {
                    log.changes.clear();
                    log.floor = (from - 1, LAST);
                }
                (from, from)
            }
            Some(lsn) => {
                let confirmed = Lsn::parse(&lsn)?.as_u64();
                let mut st = self.state.write();
                if st.head == 0 {
                    st.head = confirmed.saturating_sub(1);
                    let head = st.head;
                    for log in st.logs.values_mut() {
                        log.floor = (head, LAST);
                    }
                }
                (confirmed.max(st.head + 1), confirmed)
            }
        };
        let url = url::Url::parse(&cfg.database_url)?;
        let decode = |s: &str| {
            url::form_urlencoded::parse(s.as_bytes())
                .map(|(k, _)| k.into_owned())
                .next()
                .unwrap_or_default()
        };
        let mut rc = ReplicationConfig::new(
            url.host_str().unwrap_or("localhost"),
            decode(url.username()),
            decode(url.password().unwrap_or("")),
            url.path().trim_start_matches('/'),
            slot.clone(),
            cfg.publication.clone(),
        )
        .with_port(url.port().unwrap_or(5432))
        .with_start_lsn(Lsn::from_u64(from))
        .with_ack_lsn(Lsn::from_u64(ack))
        .with_status_interval(Duration::from_secs(1))
        .with_application_name("shapeline")
        // Values are turned into JSON as `to_jsonb` would (see `typed`), which needs a known text format.
        .with_options("-c DateStyle=ISO -c TimeZone=UTC -c extra_float_digits=1")
        .with_buffer_size(8192);
        if !url.query_pairs().any(|(k, v)| k == "sslmode" && v != "disable") {
            rc = rc.with_tls(TlsConfig::disabled());
        }
        let mut client = ReplicationClient::connect(rc).await?;
        // Part of every handle, so a handle from another database (or a restored one) is never taken for ours.
        let id = db.query_one("select system_identifier::text from pg_control_system()", &[]).await;
        *self.system_id.write() = id.map(|r| r.get(0)).unwrap_or_default();

        // Wait until the stream has read the WAL up to where it is now: after a restart the server first sends
        // again the changes since the last acknowledged position, and a first load served before they are in
        // the log would get them again afterwards. The message's own position says when.
        let mark: String = db.query_one("select pg_logical_emit_message(false, $1, '')::text", &[&MARK]).await?.get(0);
        let target = Lsn::parse(&mark)?.as_u64();
        drop(db);

        let mut relations: HashMap<u32, Relation> = HashMap::new();
        let mut tx: Option<OpenTx> = None;
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        let mut steady = Some(Box::pin(tokio::time::sleep(Duration::from_secs(30))));
        loop {
            tokio::select! {
                ev = client.recv() => {
                    let Some(ev) = ev? else { return Ok(()) };
                    match ev {
                        ReplicationEvent::Begin { final_lsn, xid, .. } => tx = Some((final_lsn.as_u64(), xid, vec![])),
                        ReplicationEvent::XLogData { data, .. } => {
                            let Some((lsn, xid, changes)) = tx.as_mut() else { continue };
                            match pgoutput::decode(&data, &relations)? {
                                Message::Relation(id, rel) => { relations.insert(id, rel); }
                                Message::Insert { relation, new } => {
                                    let new = Some(values(&relations[&relation], new));
                                    changes.push((relation, change(*lsn, *xid, changes.len(), Op::Insert, new, None)));
                                }
                                Message::Update { relation, old, new } => {
                                    let rel = &relations[&relation];
                                    let (new, old) = (Some(values(rel, new)), old.map(|o| values(rel, o)));
                                    changes.push((relation, change(*lsn, *xid, changes.len(), Op::Update, new, old)));
                                }
                                Message::Delete { relation, old } => {
                                    let old = Some(values(&relations[&relation], old));
                                    changes.push((relation, change(*lsn, *xid, changes.len(), Op::Delete, None, old)));
                                }
                                Message::Truncate { relations: rels } => {
                                    for r in rels {
                                        changes.push((r, change(*lsn, *xid, changes.len(), Op::Truncate, None, None)));
                                    }
                                }
                                Message::Other => {}
                            }
                        }
                        ReplicationEvent::Commit { end_lsn, .. } => {
                            let t = tx.take();
                            let woken = self.commit(t, end_lsn.as_u64());
                            if woken > 0 && *failing {
                                *failing = false;
                                *backoff = Duration::from_secs(1);
                                info!("replicating again");
                            }
                        }
                        ReplicationEvent::KeepAlive { wal_end, .. } => self.saw(wal_end.as_u64()),
                        ReplicationEvent::Message { lsn, .. } => self.saw(lsn.as_u64()),
                        ReplicationEvent::StoppedAt { .. } => return Ok(()),
                    }
                    if !*self.ready.borrow() && self.state.read().seen.max(self.state.read().head) >= target {
                        self.ready.send_replace(true);
                        info!("caught up with the WAL; serving shapes");
                    }
                }
                _ = tick.tick() => {
                    let ack = self.prune_and_ack(tx.as_ref().map(|t| t.0));
                    client.update_applied_lsn(Lsn::from_u64(ack));
                }
                _ = async { steady.as_mut().unwrap().await }, if steady.is_some() => {
                    // A message that can't be read ends the stream within moments; one that stays up this long works.
                    steady = None;
                    *backoff = Duration::from_secs(1);
                    if *failing {
                        *failing = false;
                        info!("replicating again");
                    }
                }
            }
        }
    }

    fn saw(&self, lsn: u64) {
        let mut st = self.state.write();
        if lsn > st.seen {
            st.seen = lsn;
        }
    }

    /// Adds a committed transaction's changes to the logs of the tracked tables, and wakes their waiters.
    fn commit(&self, tx: Option<OpenTx>, end: u64) -> usize {
        let mut st = self.state.write();
        if end > st.seen {
            st.seen = end;
        }
        // After a reconnect the server may send again what is already here.
        let Some((lsn, _, changes)) = tx else { return 0 };
        if lsn <= st.head {
            return 0;
        }
        st.head = lsn;
        let mut touched = vec![];
        for (rel, c) in changes {
            if let Some(log) = st.logs.get_mut(&rel) {
                log.changes.push(Arc::new(c));
                if touched.last() != Some(&rel) {
                    touched.push(rel);
                }
            }
        }
        touched.sort_unstable();
        touched.dedup();
        for rel in &touched {
            let log = &st.logs[rel];
            log.version.send_modify(|v| *v += 1);
        }
        touched.len().max(1)
    }

    /// Drops changes older than KEEP (or past MAX_CHANGES) and returns the position Postgres may forget up to.
    fn prune_and_ack(&self, open_tx: Option<u64>) -> u64 {
        let mut st = self.state.write();
        let old = Instant::now().checked_sub(self.cfg.keep);
        for log in st.logs.values_mut() {
            let c = &log.changes;
            let mut n = 0;
            while n < c.len() && (old.is_some_and(|o| c[n].at < o) || c.len() - n > self.cfg.max_changes) {
                // A transaction goes as a whole: an offset inside it would otherwise look resumable.
                let lsn = c[n].pos.0;
                while n < c.len() && c[n].pos.0 == lsn {
                    n += 1;
                }
                log.floor = (lsn, LAST);
            }
            if n > 0 {
                log.changes.drain(..n);
            }
        }
        let mut ack = match open_tx {
            Some(lsn) => lsn - 1,
            None => st.seen.max(st.head),
        };
        for log in st.logs.values() {
            if let Some(first) = log.changes.first() {
                ack = ack.min(first.pos.0 - 1);
            }
        }
        ack
    }
}

fn change(lsn: u64, xid: u32, i: usize, op: Op, new: Option<Row>, old: Option<Row>) -> Change {
    Change {
        pos: (lsn, i as u32),
        xid,
        op,
        new,
        old,
        at: Instant::now(),
    }
}

/// Values from the WAL as JSON, as `to_jsonb` gives them on a first load (with TimeZone=UTC), so a row looks
/// the same whichever way it reached the client.
fn values(rel: &Relation, row: TextRow) -> Row {
    let mut out = Map::with_capacity(row.len());
    for (name, v) in row {
        let ty = rel.columns.iter().find(|c| c.name == name).map_or(0, |c| c.type_oid);
        out.insert(name, v.map_or(Value::Null, |s| typed(ty, s)));
    }
    out
}

pub fn typed(type_oid: u32, s: String) -> Value {
    let number = |s: String| serde_json::from_str::<serde_json::Number>(&s).map(Value::Number).unwrap_or(Value::String(s));
    match type_oid {
        // int2, int4, int8, oid, float4, float8, numeric; NaN and Infinity stay strings, as in to_jsonb.
        20 | 21 | 23 | 26 | 700 | 701 | 1700 => number(s),
        16 => Value::Bool(s == "t"),
        114 | 3802 => serde_json::from_str(&s).unwrap_or(Value::String(s)),
        // timestamp: `2026-01-02 03:04:05` → `2026-01-02T03:04:05`
        1114 => Value::String(s.replacen(' ', "T", 1)),
        // timestamptz: also `+00` → `+00:00`
        1184 => {
            let mut t = s.replacen(' ', "T", 1);
            let tz = t.rfind(['+', '-']).filter(|&i| i > 10);
            if let Some(i) = tz {
                if t.len() - i == 3 {
                    t.push_str(":00");
                }
            }
            Value::String(t)
        }
        _ => Value::String(s),
    }
}
