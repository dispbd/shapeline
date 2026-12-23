//! What a database must provide for shapeline to serve shapes from it. The engine (the change log per table)
//! and the shape handler (the protocol, the shape logs) don't know which database they read: Postgres through
//! its WAL (`postgres`), or MongoDB through a change stream (`mongo`).

use std::sync::Arc;

use anyhow::Result;
use futures::future::BoxFuture;

use crate::engine::{Change, Engine, Pos, Row, Tracked};

/// A change after the shape's condition was evaluated on its old and new version.
#[derive(Debug, Clone)]
pub struct Evaluated {
    /// The index of the change in the evaluated slice.
    pub i: usize,
    pub new_in: bool,
    pub old_in: bool,
    pub new_row: Option<Row>,
    pub old_row: Option<Row>,
}

/// A condition compiled for evaluation in the service.
pub trait Matcher: Send + Sync {
    /// Does the old (or new) version of the changed row match?
    fn matches(&self, change: &Change, old: bool) -> bool;
}

/// The messages of a shape whose condition reads other tables, computed by the source itself (MongoDB's rules
/// with subqueries, evaluated against an index kept in the service).
pub struct Computed {
    /// Each change of the shape's table in the range, evaluated.
    pub changes: Vec<(Arc<Change>, bool, bool)>,
    /// Rows that entered (`true`) or left the shape because a row it reads in another table changed, at the
    /// position of that change.
    pub moves: Vec<(Pos, bool, Row)>,
    /// Clients before this position must load the shape again.
    pub refetch: Option<Pos>,
}

/// Evaluates one shape's rule over ranges of the change log, keeping what it needs between calls.
pub trait Indexed: Send + Sync {
    /// Evaluates the changes in (from, to]. With `hits`, only those changes of the shape's own table can concern
    /// it (see `route`); the source may still read the whole range.
    fn evaluate<'a>(&'a self, engine: &'a Arc<Engine>, from: Pos, to: Pos, hits: Option<Vec<Arc<Change>>>) -> BoxFuture<'a, Result<Computed>>;

    /// The values the shape's rows must have in a field, as of the last evaluation, when the rule requires
    /// that: the shape then wakes only for changes with those values (see `route`).
    fn route(&self) -> Option<crate::route::Route> {
        None
    }
}

/// A first load: the rows, the position of the change log they are consistent with, and the snapshot they were
/// read in where the source has one.
pub type Loaded = (Vec<Row>, Pos, Option<String>);
/// The rows of a shape read now, and the snapshot they were read in.
pub type Read = (Vec<Row>, String);

/// A part of a first load: rows in primary key order, and the position of the change log they are consistent with.
pub struct Chunk {
    pub rows: Vec<Row>,
    pub pos: Pos,
    /// Where the next part starts, as the source reads it back (`load_chunk`'s `after`); `None` for the last part.
    pub next: Option<String>,
}

pub trait Source: Send + Sync + 'static {
    /// Checks the database at start; fails with a message that says what to fix.
    fn prepare(&self) -> BoxFuture<'_, Result<()>>;

    /// The table (or collection) a request names, in the form `install` takes; an error says what is wrong.
    fn table_name(&self, name: &str) -> Result<String>;

    /// Sets the table up for change capture and describes it.
    fn install<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Tracked>>;

    /// Follows the database's changes into the engine until the connection ends; the engine reconnects.
    fn run(self: Arc<Self>, engine: Arc<Engine>) -> BoxFuture<'static, Result<()>>;

    /// The request's condition with its parameters in it, in a canonical form: shapes with the same form are one.
    fn condition(&self, cond: &str, params: &[String]) -> Result<String>;

    /// Other tables the condition reads, found in the condition itself, with the condition on each that picks
    /// the rows it reads: a change there makes clients load the shape again.
    fn implicit_deps(&self, _cond: &str) -> Result<Vec<(String, String)>> {
        Ok(vec![])
    }

    /// The condition compiled for evaluation in the service, or `None` when the database must evaluate it.
    fn compile(&self, table: &Tracked, cond: &str) -> Option<Arc<dyn Matcher>>;

    /// Evaluates the condition in the database, on each change's old and new version.
    fn evaluate<'a>(&'a self, table: &'a Tracked, cond: &'a str, changes: &'a [Arc<Change>], at: Pos) -> BoxFuture<'a, Result<Vec<Evaluated>>>;

    /// The rows of a shape, the position of the change log they are consistent with, and the snapshot they were
    /// read in where the source has one (see `seen_by`).
    fn first_load<'a>(&'a self, engine: &'a Engine, table: &'a Tracked, cond: &'a str, deps: &'a [(Tracked, String)]) -> BoxFuture<'a, Result<Loaded>>;

    /// Whether `load_chunk` can split the first loads of shapes that read no other table.
    fn chunks(&self) -> bool {
        false
    }

    /// Up to `limit` rows of a first load, after the part that `after` ends (from the start when `None`).
    /// Parts may be read in different snapshots, each consistent with its `pos`: a client that follows the shape
    /// from the smallest of them gets every change after its rows, some of them twice, which is harmless.
    /// `Ok(None)` when the load can't go on from `after` (a snapshot no longer kept): the client loads again.
    fn load_chunk<'a>(
        &'a self,
        _engine: &'a Engine,
        _table: &'a Tracked,
        _cond: &'a str,
        _after: Option<&'a str>,
        _limit: usize,
    ) -> BoxFuture<'a, Result<Option<Chunk>>> {
        Box::pin(async { Ok(None) })
    }

    /// The rows of `table` that match `cond` now, and the snapshot they were read in (see `seen_by`); `None`
    /// where the source can't say. Rules that read other tables use it to send the rows a change of those
    /// tables moved in or out of the shape, instead of making clients load it again.
    fn rows_now<'a>(&'a self, _engine: &'a Engine, _table: &'a Tracked, _cond: &'a str) -> BoxFuture<'a, Result<Option<Read>>> {
        Box::pin(async { Ok(None) })
    }

    /// Did a read in `snapshot` (from `rows_now`) already see the change?
    fn seen_by(&self, _snapshot: &str, _change: &Change) -> bool {
        true
    }

    /// A shape whose messages the source computes itself (see `Indexed`), or `None` for the general way.
    fn indexed<'a>(&'a self, _engine: &'a Arc<Engine>, _table: &'a Tracked, _cond: &'a str, _at: Pos) -> BoxFuture<'a, Result<Option<Arc<dyn Indexed>>>> {
        Box::pin(async { Ok(None) })
    }

    /// The values of `field` in a change's old and new row, hashed as `Indexed::route` hashes them; `None` when
    /// the change concerns every shape of the table (a truncate).
    fn route_keys(&self, _change: &Change, _field: &str) -> Option<Vec<u64>> {
        None
    }

    /// Where a client that has every message up to `done` resumes, as the transaction part of an offset: it asks
    /// again from `<it>_0` (an SSE client takes its offset from Electric's `global_last_seen_lsn`). By default
    /// `done`'s own, so the rest of that transaction may come twice.
    fn resume_lsn(&self, done: Pos) -> u64 {
        done.0
    }

    /// Adds the source's own lines to `/metrics` (see `metrics::sample`), such as what it costs the database.
    fn metrics<'a>(&'a self, _engine: &'a Engine, _out: &'a mut String) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    /// Identifies the database, so a handle from another one (or a restored one) is never taken for ours.
    fn system_id(&self) -> String;
}
