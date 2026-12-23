//! The change log: keeps recent changes per table in memory, for the shape handler to filter, and every change
//! of a tracked table on disk when `DATA_DIR` is set (see `disk`). A `Source` (Postgres's WAL, MongoDB's change
//! stream) fills it.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use futures::future::{BoxFuture, FutureExt, Shared};
use mongodb::bson::Document;
use parking_lot::{Mutex, RwLock};
use serde_json::{Map, Value};
use tokio::sync::watch;
use tracing::{info, warn};

use crate::disk::Disk;
use crate::source::Source;
use crate::Config;

/// A place in the change stream: the commit position of a transaction (a Postgres LSN, or a MongoDB cluster
/// time as `seconds << 32 | increment`) and the index of a change in it.
pub type Pos = (u64, u32);
/// "Everything of the transactions up to this position".
pub const LAST: u32 = i32::MAX as u32;

pub fn offset_of(p: Pos) -> String {
    format!("{}_{}", p.0, p.1)
}

pub fn parse_offset(s: &str) -> Option<Pos> {
    let (a, b) = s.split_once('_')?;
    Some((a.parse().ok()?, b.parse().ok()?))
}

pub type Row = Map<String, Value>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Insert,
    Update,
    Delete,
    /// The table's rows are gone, or changed in a way the log can't describe: clients load their shapes again.
    Truncate,
}

#[derive(Debug)]
pub struct Change {
    pub pos: Pos,
    /// The transaction id, for the `txids` header (Postgres); 0 where there is none.
    pub xid: u32,
    pub op: Op,
    pub new: Option<Row>,
    pub old: Option<Row>,
    /// The top-level fields an update changed, where the source knows them (MongoDB).
    pub changed: Option<Vec<String>>,
    /// The documents themselves, with their types, where the source is MongoDB.
    pub docs: Option<Box<Docs>>,
    pub at: Instant,
}

#[derive(Debug, Default)]
pub struct Docs {
    pub new: Option<Document>,
    pub old: Option<Document>,
}

impl Change {
    pub fn new(pos: Pos, xid: u32, op: Op, new: Option<Row>, old: Option<Row>) -> Change {
        Change {
            pos,
            xid,
            op,
            new,
            old,
            changed: None,
            docs: None,
            at: Instant::now(),
        }
    }
}

pub struct TableLog {
    /// The recent changes, oldest first.
    pub changes: VecDeque<Arc<Change>>,
    /// Every change after this is in `changes`.
    pub floor: Pos,
    /// Bumped on every commit that adds changes; live requests wait on it.
    pub version: watch::Sender<u64>,
    /// The table's id in the change log on disk.
    tid: u32,
    /// Changes before this were never recorded, since the table wasn't tracked yet.
    since: Pos,
}

impl TableLog {
    /// The changes in memory in (from, to].
    pub fn between(&self, from: Pos, to: Pos) -> Vec<Arc<Change>> {
        let a = self.changes.partition_point(|c| c.pos <= from);
        let b = self.changes.partition_point(|c| c.pos <= to).max(a);
        self.changes.range(a..b).cloned().collect()
    }
}

#[derive(Default)]
struct State {
    logs: HashMap<u32, TableLog>,
    /// Every change up to this position has arrived. A MongoDB write that changes several documents (a
    /// batched insert) may arrive in parts: the head is then inside its position, `(time, last index)`.
    head: Pos,
    /// The furthest position the database has said it reached.
    seen: u64,
}

/// A table (or collection) as a request names it, after it was set up for change capture.
#[derive(Clone, Debug)]
pub struct Tracked {
    /// Names its change log.
    pub id: u32,
    /// The quoted name, `"schema"."table"` or `"database"."collection"`: the prefix of message keys.
    pub name: String,
    /// Postgres: the table's schema, where unqualified names in a subquery are looked up first.
    pub schema: String,
    /// Every column, in table order: what a request without `columns` gets. Empty for a collection, whose
    /// documents have whatever fields they have.
    pub columns: Vec<String>,
    /// The primary key's columns, for message keys.
    pub pk: Vec<String>,
    /// Postgres: each column's type oid as conditions compare it (see `predicate`); 0 for text that Postgres
    /// must compare (a nondeterministic collation).
    pub types: HashMap<String, u32>,
    /// A hash of the columns and their types. When they change, the table is tracked anew, and shapes made with
    /// the old columns are other shapes (their clients load again).
    pub layout: u64,
}

impl Tracked {
    /// A collection without a fixed set of columns.
    pub fn schemaless(&self) -> bool {
        self.columns.is_empty()
    }
}

type TrackFuture = Shared<BoxFuture<'static, Result<Tracked, Arc<anyhow::Error>>>>;

/// What `/metrics` reports about the change log.
pub struct Stats {
    pub head: u64,
    pub tables: usize,
    pub changes: usize,
    pub oldest: Option<Duration>,
}

pub struct Engine {
    pub cfg: Config,
    pub source: Arc<dyn Source>,
    state: RwLock<State>,
    tracking: Mutex<HashMap<String, TrackFuture>>,
    /// True once the stream has read the changes up to where they were at start.
    pub ready: watch::Sender<bool>,
    failing: AtomicBool,
    /// The change log on disk, when DATA_DIR is set.
    disk: Option<Disk>,
    /// Tables of the log on disk are being tracked again at start: their changes since then are on disk.
    restoring: AtomicBool,
    /// The position last acknowledged to the database.
    acked: AtomicU64,
}

impl Engine {
    pub fn new(cfg: Config, source: Arc<dyn Source>) -> Result<Arc<Self>> {
        let disk = match &cfg.data_dir {
            Some(dir) => Some(Disk::open(dir, &owner(&cfg), cfg.disk_keep, cfg.disk_max_bytes)?),
            None => None,
        };
        let state = State {
            head: disk.as_ref().map_or((0, 0), |d| d.head()),
            ..Default::default()
        };
        Ok(Arc::new(Engine {
            cfg,
            source,
            state: RwLock::new(state),
            tracking: Default::default(),
            ready: watch::channel(false).0,
            failing: AtomicBool::new(false),
            disk,
            restoring: AtomicBool::new(false),
            acked: AtomicU64::new(0),
        }))
    }

    /// Tracks again the tables of the change log on disk, before the stream starts, so that none of their
    /// changes is missed and clients from before a restart carry on.
    pub async fn restore(self: &Arc<Self>) {
        let Some(disk) = &self.disk else { return };
        self.restoring.store(true, Ordering::Relaxed);
        for t in disk.tables() {
            if let Err(e) = self.track(&t.name).await {
                warn!("can't track {} again ({e:#}); its clients will load their shapes again", t.name);
            }
        }
        self.restoring.store(false, Ordering::Relaxed);
    }

    /// The table named `name` (as the source spells it), set up the first time it is asked for.
    pub async fn track(self: &Arc<Self>, name: &str) -> Result<Tracked> {
        let fut = {
            let mut tracking = self.tracking.lock();
            if let Some(f) = tracking.get(name) {
                f.clone()
            } else {
                let this = self.clone();
                let key = name.to_owned();
                let f = async move {
                    let t = this.source.install(&key).await.map_err(Arc::new)?;
                    let mut st = this.state.write();
                    let head = st.head;
                    if let std::collections::hash_map::Entry::Vacant(e) = st.logs.entry(t.id) {
                        // Recorded on disk under the lock, so no commit falls between `since` and the log.
                        let (tid, since) = match &this.disk {
                            Some(d) => d.table(&key, head, this.restoring.load(Ordering::Relaxed)).map_err(Arc::new)?,
                            None => (0, head),
                        };
                        e.insert(TableLog {
                            changes: VecDeque::new(),
                            floor: head,
                            version: watch::channel(0).0,
                            tid,
                            since,
                        });
                    }
                    Ok(t)
                }
                .boxed()
                .shared();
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

    /// Forgets how the table `id` looked (its columns changed): the next request tracks it anew. Its change log
    /// stays.
    pub fn forget(&self, id: u32) {
        self.tracking.lock().retain(|_, f| !matches!(f.peek(), Some(Ok(t)) if t.id == id));
    }

    /// Whether the table `id` has a change log.
    pub fn tracks(&self, id: u32) -> bool {
        self.state.read().logs.contains_key(&id)
    }

    /// Runs `f` on the log of the table `id`.
    pub fn with_log<T>(&self, id: u32, f: impl FnOnce(&TableLog, Pos) -> T) -> T {
        let st = self.state.read();
        f(st.logs.get(&id).expect("tracked tables have a log"), st.head)
    }

    /// Is the stream down (and being reconnected)?
    pub fn failing(&self) -> bool {
        self.failing.load(Ordering::Relaxed)
    }

    pub fn head(&self) -> Pos {
        self.state.read().head
    }

    /// The oldest position a client of the table `id` may resume from: every change after it is kept, in memory
    /// or on disk.
    pub fn floor(&self, id: u32) -> Pos {
        let st = self.state.read();
        let log = st.logs.get(&id).expect("tracked tables have a log");
        match &self.disk {
            Some(d) => log.floor.min(d.floor().max(log.since)),
            None => log.floor,
        }
    }

    /// The changes of the table `id` in (from, to], from memory or from disk; `None` when some of them are no
    /// longer kept.
    pub fn changes(&self, id: u32, from: Pos, to: Pos) -> Result<Option<Vec<Arc<Change>>>> {
        let (floor, tid, since, recent) = {
            let st = self.state.read();
            let log = st.logs.get(&id).expect("tracked tables have a log");
            if log.floor <= from {
                return Ok(Some(log.between(from, to)));
            }
            (log.floor, log.tid, log.since, log.between(log.floor, to))
        };
        let Some(disk) = &self.disk else { return Ok(None) };
        let kept = |d: &Disk| d.floor().max(since) <= from;
        if !kept(disk) {
            return Ok(None);
        }
        let mut out = if from < to.min(floor) { disk.read(tid, from, to.min(floor))? } else { vec![] };
        // The oldest segments may have gone while they were read.
        if !kept(disk) {
            return Ok(None);
        }
        out.extend(recent);
        Ok(Some(out))
    }

    /// How far one read of old changes goes from `after`: to the end of the segment on disk that holds them.
    pub fn chunk_end(&self, after: Pos) -> Option<Pos> {
        self.disk.as_ref()?.chunk_end(after)
    }

    /// The furthest position the database has said it reached, or the head when that is further.
    pub fn seen(&self) -> u64 {
        let st = self.state.read();
        st.seen.max(st.head.0)
    }

    pub fn stats(&self) -> Stats {
        let st = self.state.read();
        Stats {
            head: st.head.0,
            tables: st.logs.len(),
            changes: st.logs.values().map(|l| l.changes.len()).sum(),
            oldest: st.logs.values().filter_map(|l| l.changes.front()).map(|c| c.at.elapsed()).max(),
        }
    }

    /// Follows the source for as long as the service runs, reconnecting with a growing delay.
    pub async fn replicate(self: Arc<Self>) {
        let mut backoff = Duration::from_secs(1);
        loop {
            let started = Instant::now();
            match self.source.clone().run(self.clone()).await {
                Ok(()) => return,
                Err(e) => {
                    // A stream that stayed up a while worked: start again quickly.
                    if started.elapsed() > Duration::from_secs(30) {
                        backoff = Duration::from_secs(1);
                    }
                    if !self.failing.swap(true, Ordering::Relaxed) {
                        warn!("replication stopped, reconnecting: {e:#}");
                    }
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    }

    /// Where the stream starts. With `reset`, the source can't say what happened before `head`: every
    /// change kept is dropped, and clients load their shapes again. Otherwise the logs, if empty, start there.
    pub fn start_at(&self, head: u64, reset: bool) {
        let mut st = self.state.write();
        if reset {
            st.head = (head, LAST);
            for log in st.logs.values_mut() {
                log.changes.clear();
                log.floor = (head, LAST);
                log.since = (head, LAST);
            }
            if let Some(d) = &self.disk {
                if let Err(e) = d.reset((head, LAST)) {
                    warn!("can't clear DATA_DIR: {e:#}");
                }
            }
        } else if (head, LAST) > st.head {
            // Later than the change log on disk: no change of a tracked table came in between, since the
            // database is told only about what is written (see `prune`).
            let fresh = st.head.0 == 0;
            st.head = (head, LAST);
            if fresh {
                for log in st.logs.values_mut() {
                    log.floor = (head, LAST);
                    log.since = (head, LAST);
                }
            }
            if let Some(d) = &self.disk {
                if let Err(e) = d.start((head, LAST)) {
                    warn!("can't write DATA_DIR: {e:#}");
                }
            }
        }
    }

    /// Says that the source has read up to `pos`.
    pub fn saw(&self, pos: u64) {
        let mut st = self.state.write();
        if pos > st.seen {
            st.seen = pos;
        }
    }

    /// Says that every change up to `pos` has arrived, though none of them concerns a tracked table.
    pub fn advance(&self, pos: u64) {
        let mut st = self.state.write();
        st.seen = st.seen.max(pos);
        st.head = st.head.max((pos, LAST));
    }

    /// Marks the engine ready once the stream has reached `target` (a position from when it started).
    pub fn ready_at(&self, target: u64) {
        if *self.ready.borrow() {
            return;
        }
        let st = self.state.read();
        if st.seen.max(st.head.0) >= target {
            drop(st);
            self.ready.send_replace(true);
            info!("caught up with the database's changes; serving shapes");
        }
    }

    /// Adds a committed transaction's changes (by table id) to the logs of the tracked tables, and wakes their
    /// waiters. `pos` is the transaction's position; one already in the log (sent again after a reconnect) is
    /// ignored. With `complete` false, more changes at `pos` may follow. Says whether it was added.
    /// The changes go to disk first: if that fails, nothing is added, and the source reads them again.
    pub fn commit(&self, pos: u64, changes: Vec<(u32, Change)>, complete: bool) -> Result<bool> {
        self.saw(pos);
        let head = match (complete, changes.last()) {
            (false, Some((_, c))) => c.pos,
            _ => (pos, LAST),
        };
        {
            // Only the stream commits, so nothing changes between this read and the write below.
            let st = self.state.read();
            let first = changes.first().map_or((pos, LAST), |(_, c)| c.pos);
            if first <= st.head {
                return Ok(false);
            }
            if let Some(d) = &self.disk {
                let records: Vec<(u32, &Change)> = changes.iter().filter_map(|(id, c)| Some((st.logs.get(id)?.tid, c))).collect();
                if !records.is_empty() {
                    d.append(&records, head).context("can't write the change log to DATA_DIR")?;
                }
            }
        }
        let mut st = self.state.write();
        st.head = head;
        let mut touched = vec![];
        for (id, c) in changes {
            if let Some(log) = st.logs.get_mut(&id) {
                log.changes.push_back(Arc::new(c));
                touched.push(id);
            }
        }
        touched.sort_unstable();
        touched.dedup();
        for id in &touched {
            st.logs[id].version.send_modify(|v| *v += 1);
        }
        drop(st);
        if self.failing.swap(false, Ordering::Relaxed) {
            info!("replicating again");
        }
        Ok(true)
    }

    /// Drops changes older than KEEP (or past MAX_CHANGES) from memory and returns the position the database may
    /// forget up to: before `open` (a transaction still being read), and before the oldest change kept in memory,
    /// or, with the change log on disk, up to what is written there.
    pub fn prune(&self, open: Option<u64>) -> u64 {
        let mut st = self.state.write();
        let old = Instant::now().checked_sub(self.cfg.keep);
        for log in st.logs.values_mut() {
            let c = &log.changes;
            let mut n = 0;
            while n < c.len() && (old.is_some_and(|o| c[n].at < o) || c.len() - n > self.cfg.max_changes) {
                // A transaction goes as a whole: an offset inside it would otherwise look resumable.
                let p = c[n].pos.0;
                while n < c.len() && c[n].pos.0 == p {
                    n += 1;
                }
                log.floor = (p, LAST);
            }
            if n > 0 {
                log.changes.drain(..n);
            }
        }
        let mut ack = match open {
            Some(p) => p - 1,
            None => st.seen.max(st.head.0),
        };
        drop(st);
        if let Some(d) = &self.disk {
            // Every change of a tracked table up to `ack` was appended by `commit`: once synced, the database may
            // forget them.
            if let Err(e) = d.sync() {
                warn!("can't write the change log to DATA_DIR: {e:#}");
                return self.acked.load(Ordering::Relaxed);
            }
            if let Err(e) = d.prune() {
                warn!("can't delete old segments from DATA_DIR: {e:#}");
            }
        } else {
            for log in self.state.read().logs.values() {
                if let Some(first) = log.changes.front() {
                    ack = ack.min(first.pos.0 - 1);
                }
            }
        }
        self.acked.fetch_max(ack, Ordering::Relaxed);
        ack
    }
}

/// What the change log on disk belongs to: the database (not its credentials) and the slot.
fn owner(cfg: &Config) -> String {
    let id = match url::Url::parse(&cfg.database_url) {
        Ok(u) => format!("{}|{:?}|{:?}|{}", u.scheme(), u.host_str(), u.port(), u.path()),
        Err(_) => cfg.database_url.clone(),
    };
    crate::sql::hash(&format!("{id}|{}", cfg.slot))
}
