//! Wakes a shape only for the changes that can concern it. A rule like "todos whose list is one of my lists" is
//! a shape per user: with thousands of them on one busy collection, waking every shape for every change costs
//! more than evaluating the changes. A shape whose rule requires `field` to be one of a set of values (the
//! subquery's, which the source keeps) registers those values here; one task per table reads each change once
//! and wakes the shapes registered for its values.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::engine::{Change, Engine, Pos};
use crate::source::Source;

/// The values a shape's rows must have in `field`, hashed.
pub struct Route {
    pub field: String,
    pub keys: HashSet<u64>,
}

type ShapeId = usize;

#[derive(Default)]
struct Field {
    by_key: HashMap<u64, HashSet<ShapeId>>,
}

struct Table {
    fields: HashMap<String, Field>,
    shapes: HashMap<ShapeId, Registered>,
    /// The changes up to here were dispatched.
    at: Pos,
}

struct Registered {
    field: String,
    keys: HashSet<u64>,
    wake: Weak<Notify>,
    /// The dispatched changes that may concern the shape, not evaluated yet.
    hits: Vec<Arc<Change>>,
}

#[derive(Default)]
pub struct Router {
    tables: Mutex<HashMap<u32, Table>>,
}

impl Router {
    /// Registers (or updates) a shape's values, valid for the changes after `done`, which the shape has
    /// evaluated. The changes already dispatched after `done` with a value just added become hits.
    pub fn register(self: &Arc<Self>, engine: &Arc<Engine>, table: u32, id: ShapeId, route: Route, wake: &Arc<Notify>, done: Pos) {
        let mut tables = self.tables.lock();
        let t = tables.entry(table).or_insert_with(|| {
            let at = engine.head();
            tokio::spawn(dispatch(self.clone(), engine.clone(), table));
            Table {
                fields: HashMap::new(),
                shapes: HashMap::new(),
                at,
            }
        });
        let before = t.shapes.remove(&id);
        let added: Vec<u64> = match &before {
            Some(r) if r.field == route.field => route.keys.difference(&r.keys).copied().collect(),
            _ => route.keys.iter().copied().collect(),
        };
        let mut hits = vec![];
        if let Some(r) = before {
            remove_keys(t, id, &r.field, r.keys);
            hits = r.hits;
        }
        let f = t.fields.entry(route.field.clone()).or_default();
        for &k in &route.keys {
            f.by_key.entry(k).or_default().insert(id);
        }
        if !added.is_empty() && t.at > done {
            let missed: Vec<Arc<Change>> = engine.with_log(table, |log, _| {
                let a = log.changes.partition_point(|c| c.pos <= done);
                let b = log.changes.partition_point(|c| c.pos <= t.at);
                log.changes
                    .range(a..b.max(a))
                    .filter(|c| keys_concern(&engine.source, c, &route.field, |k| added.contains(&k)))
                    .cloned()
                    .collect()
            });
            if !missed.is_empty() {
                hits.extend(missed);
                hits.sort_by_key(|c| c.pos);
                hits.dedup_by_key(|c| c.pos);
                wake.notify_one();
            }
        }
        t.shapes.insert(
            id,
            Registered {
                field: route.field,
                keys: route.keys,
                wake: Arc::downgrade(wake),
                hits,
            },
        );
    }

    /// For a registered shape: the position the table's changes are dispatched up to (the head of the change
    /// log), and the hits so far.
    pub fn take(&self, engine: &Engine, table: u32, id: ShapeId) -> Option<(Pos, Vec<Arc<Change>>)> {
        let (out, notifies) = {
            let mut tables = self.tables.lock();
            let t = tables.get_mut(&table)?;
            t.shapes.get(&id)?;
            let notifies = pump(engine, table, t);
            let r = t.shapes.get_mut(&id)?;
            let mut hits = std::mem::take(&mut r.hits);
            hits.dedup_by_key(|c| c.pos);
            ((t.at, hits), notifies)
        };
        for n in notifies {
            n.notify_one();
        }
        Some(out)
    }

    /// Is the shape registered?
    pub fn routed(&self, table: u32, id: ShapeId) -> bool {
        self.tables.lock().get(&table).is_some_and(|t| t.shapes.contains_key(&id))
    }

    pub fn unregister(&self, table: u32, id: ShapeId) {
        let mut tables = self.tables.lock();
        let Some(t) = tables.get_mut(&table) else { return };
        if let Some(r) = t.shapes.remove(&id) {
            remove_keys(t, id, &r.field, r.keys);
        }
    }
}

fn remove_keys(t: &mut Table, id: ShapeId, field: &str, keys: HashSet<u64>) {
    if let Some(f) = t.fields.get_mut(field) {
        for k in keys {
            if let Some(s) = f.by_key.get_mut(&k) {
                s.remove(&id);
                if s.is_empty() {
                    f.by_key.remove(&k);
                }
            }
        }
    }
}

/// Does the change have a value in `field` that `wanted` takes? A change without values to route by (a truncate)
/// concerns every shape.
fn keys_concern(source: &Arc<dyn Source>, c: &Change, field: &str, mut wanted: impl FnMut(u64) -> bool) -> bool {
    match source.route_keys(c, field) {
        None => true,
        Some(keys) => keys.into_iter().any(&mut wanted),
    }
}

/// Reads each change of a table once, and wakes the shapes registered for its values.
/// Dispatches the table's changes up to the head of the change log. Returns the shapes to wake.
fn pump(engine: &Engine, table: u32, t: &mut Table) -> Vec<Arc<Notify>> {
    let (changes, head) = engine.with_log(table, |log, head| {
        let a = log.changes.partition_point(|c| c.pos <= t.at);
        (log.changes.range(a..).cloned().collect::<Vec<_>>(), head)
    });
    let mut hits: HashMap<ShapeId, Vec<Arc<Change>>> = HashMap::new();
    for c in &changes {
        for (name, f) in &t.fields {
            match engine.source.route_keys(c, name) {
                None => {
                    for id in t.shapes.keys() {
                        hits.entry(*id).or_default().push(c.clone());
                    }
                }
                Some(keys) => {
                    for k in keys {
                        for id in f.by_key.get(&k).into_iter().flatten() {
                            let h = hits.entry(*id).or_default();
                            if h.last().is_none_or(|l| l.pos != c.pos) {
                                h.push(c.clone());
                            }
                        }
                    }
                }
            }
        }
    }
    // Every change of the table up to the head is in the log: the shapes have all that concerns them up to it.
    t.at = t.at.max(head).max(changes.last().map_or(t.at, |c| c.pos));
    let mut notifies = vec![];
    if hits.is_empty() {
        return notifies;
    }
    t.shapes.retain(|id, r| match r.wake.upgrade() {
        Some(n) => {
            if let Some(h) = hits.remove(id) {
                r.hits.extend(h);
                notifies.push(n);
            }
            true
        }
        None => false,
    });
    notifies
}

/// Dispatches the changes of a table as they come.
async fn dispatch(router: Arc<Router>, engine: Arc<Engine>, table: u32) {
    let mut version = engine.with_log(table, |log, _| log.version.subscribe());
    loop {
        let notifies = {
            let mut tables = router.tables.lock();
            let Some(t) = tables.get_mut(&table) else { return };
            pump(&engine, table, t)
        };
        for n in notifies {
            n.notify_one();
        }
        if version.changed().await.is_err() {
            return;
        }
    }
}
