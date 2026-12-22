//! The change log: keeps recent changes per table in memory, for the shape handler to filter. A `Source`
//! (Postgres's WAL, MongoDB's change stream) fills it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use futures::future::{BoxFuture, FutureExt, Shared};
use mongodb::bson::Document;
use parking_lot::{Mutex, RwLock};
use serde_json::{Map, Value};
use tokio::sync::watch;
use tracing::{info, warn};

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
    pub changes: Vec<Arc<Change>>,
    /// Every change after this is in `changes`.
    pub floor: Pos,
    /// Bumped on every commit that adds changes; live requests wait on it.
    pub version: watch::Sender<u64>,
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
    /// Postgres: each column's type oid.
    pub types: HashMap<String, u32>,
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
}

impl Engine {
    pub fn new(cfg: Config, source: Arc<dyn Source>) -> Arc<Self> {
        Arc::new(Engine {
            cfg,
            source,
            state: Default::default(),
            tracking: Default::default(),
            ready: watch::channel(false).0,
            failing: AtomicBool::new(false),
        })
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
                    st.logs.entry(t.id).or_insert_with(|| TableLog {
                        changes: vec![],
                        floor: head,
                        version: watch::channel(0).0,
                    });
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
            oldest: st.logs.values().filter_map(|l| l.changes.first()).map(|c| c.at.elapsed()).max(),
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
            }
        } else if st.head.0 == 0 {
            st.head = (head, LAST);
            for log in st.logs.values_mut() {
                log.floor = (head, LAST);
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
    pub fn commit(&self, pos: u64, changes: Vec<(u32, Change)>, complete: bool) -> bool {
        let mut st = self.state.write();
        if pos > st.seen {
            st.seen = pos;
        }
        let first = changes.first().map_or((pos, LAST), |(_, c)| c.pos);
        if first <= st.head {
            return false;
        }
        st.head = match (complete, changes.last()) {
            (false, Some((_, c))) => c.pos,
            _ => (pos, LAST),
        };
        let mut touched = vec![];
        for (id, c) in changes {
            if let Some(log) = st.logs.get_mut(&id) {
                log.changes.push(Arc::new(c));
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
        true
    }

    /// Drops changes older than KEEP (or past MAX_CHANGES) and returns the position the database may forget up
    /// to: before the oldest change kept, and before `open` (a transaction still being read).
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
        for log in st.logs.values() {
            if let Some(first) = log.changes.first() {
                ack = ack.min(first.pos.0 - 1);
            }
        }
        ack
    }
}
