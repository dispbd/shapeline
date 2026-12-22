//! Rules with `$inSelect`, followed in the service: for each subquery, the values it selects, counted by the
//! documents that give them, kept up to date from the same change stream as the shape's own collection. A
//! change of the shape's collection is evaluated against the values as they were at that change, with no round
//! trip; a change of a collection the rule reads moves the rows of the values that appeared or went in or out of
//! the shape, read from MongoDB as of that change, instead of making every client load the shape again.

use std::sync::Arc;

use anyhow::Result;
use futures::future::{BoxFuture, FutureExt};
use futures::TryStreamExt;
use mongodb::bson::{doc, Bson, Document};
use mongodb::Database;
use tokio::sync::Mutex;

use super::filter::{self, Counted, Filter, Key, Sets};
use super::{at, to_row, Mongo};
use crate::engine::{Change, Engine, Op, Pos, Tracked, LAST};
use crate::source::{Computed, Indexed};

struct Spec {
    /// The collection the subquery reads.
    dep: u32,
    select: String,
    where_: Filter,
    /// The field of the shape's collection compared with the selected values.
    field: String,
}

struct State {
    sets: Counted,
    /// The position `sets` describe.
    at: Pos,
}

pub struct Index {
    db: Database,
    coll: String,
    table: u32,
    filter: Filter,
    specs: Vec<Spec>,
    state: Mutex<State>,
    /// The subquery whose values a row must have (`{field: {$inSelect}}` at the top of the rule), and those
    /// values, hashed, as of the last evaluation.
    route: Option<(usize, parking_lot::Mutex<std::collections::HashSet<u64>>)>,
}

/// The fields the rule `d` requires to be in a subquery's values: `{field: {$inSelect: ..}}` at its top, or in a
/// top-level `$and`.
fn required(d: &Document, out: &mut Vec<String>) {
    for (k, v) in d {
        match v {
            Bson::Array(items) if k == "$and" => {
                for i in items {
                    if let Bson::Document(i) = i {
                        required(i, out);
                    }
                }
            }
            Bson::Document(x) if !k.starts_with('$') && x.len() == 1 && x.contains_key("$inSelect") => out.push(k.clone()),
            _ => {}
        }
    }
}

fn hashed(sets: &Counted, k: usize) -> std::collections::HashSet<u64> {
    sets.0[k].keys().map(Key::hash64).collect()
}

/// The values a change adds to (or removes from) subquery `k`, before and after it.
fn contributions(spec: &Spec, c: &Change) -> (Vec<Bson>, Vec<Bson>) {
    let of = |d: &Option<Document>| match d {
        Some(d) if spec.where_.matches(d, &filter::NoSets) => filter::selected(d, &spec.select),
        _ => vec![],
    };
    match &c.docs {
        Some(d) => (of(&d.old), of(&d.new)),
        None => (vec![], vec![]),
    }
}

/// Applies a change of a collection the rule reads (or undoes it). Returns the values that appeared or went.
fn apply(sets: &mut Counted, k: usize, spec: &Spec, c: &Change, forward: bool) -> Vec<(Bson, bool)> {
    let (old, new) = contributions(spec, c);
    let (remove, add) = if forward { (old, new) } else { (new, old) };
    let keys: Vec<(Key, Bson)> = remove.iter().chain(&add).map(|v| (Key::of(v), v.clone())).collect();
    let before: Vec<bool> = keys.iter().map(|(key, _)| sets.contains(k, key)).collect();
    sets.apply(k, remove, false);
    sets.apply(k, add, true);
    let mut flips = vec![];
    let mut done = std::collections::HashSet::new();
    for ((key, v), was) in keys.into_iter().zip(before) {
        let now = sets.contains(k, &key);
        if now != was && done.insert(key) {
            flips.push((v, now));
        }
    }
    flips
}

/// The sets as they were before some values flipped.
struct Before<'a> {
    sets: &'a Counted,
    k: usize,
    flipped: &'a [(Bson, bool)],
}

impl Sets for Before<'_> {
    fn contains(&self, i: usize, key: &Key) -> bool {
        if i == self.k {
            if let Some((_, now)) = self.flipped.iter().find(|(v, _)| Key::of(v) == *key) {
                return !now;
            }
        }
        self.sets.contains(i, key)
    }
}

impl Index {
    /// The index of the rule `d` (compiled as `filter`) on `table`, its values read as of the head of the
    /// change log; `None` when a subquery's own filter can't be evaluated here.
    pub async fn load(mongo: &Mongo, engine: &Arc<Engine>, table: &Tracked, d: &Document, filter: Filter) -> Result<Option<Index>> {
        let mut fields = vec![];
        filter::replace_selects(d, &mut |_, field, _| {
            fields.push(field.to_owned());
            Document::new()
        });
        let mut specs = vec![];
        for (s, field) in filter::selects(d).into_iter().zip(fields) {
            let dep = engine.track(&s.from).await?;
            let Some(where_) = Filter::compile(&s.where_, mongo.ordered_strings(dep.id)) else {
                return Ok(None);
            };
            let select = s.select.clone();
            specs.push((
                s,
                Spec {
                    dep: dep.id,
                    select,
                    where_,
                    field,
                },
            ));
        }
        let p = mongo.read_position(engine).await?;
        let mut sets = Counted(vec![Default::default(); specs.len()]);
        for (k, (s, spec)) in specs.iter().enumerate() {
            for doc in mongo.find_at(&s.from, s.where_.clone(), Some(doc! { &s.select: 1 }), p).await? {
                sets.apply(k, filter::selected(&doc, &spec.select), true);
            }
        }
        let specs: Vec<Spec> = specs.into_iter().map(|(_, s)| s).collect();
        let mut req = vec![];
        required(d, &mut req);
        let route = req
            .iter()
            .find_map(|f| {
                let mut ks = specs.iter().enumerate().filter(|(_, s)| s.field == *f);
                match (ks.next(), ks.next()) {
                    (Some((k, _)), None) => Some(k),
                    _ => None,
                }
            })
            .map(|k| (k, parking_lot::Mutex::new(hashed(&sets, k))));
        Ok(Some(Index {
            db: mongo.db.clone(),
            coll: super::table_coll(table),
            table: table.id,
            filter,
            specs,
            state: Mutex::new(State { sets, at: (p, LAST) }),
            route,
        }))
    }

    /// The changes of the collections the rule reads in (a, b], by position, with their subquery; `None` when
    /// the change log no longer has them.
    fn dep_changes(&self, engine: &Engine, a: Pos, b: Pos) -> Option<Vec<(usize, Arc<Change>)>> {
        let mut out = vec![];
        for (k, s) in self.specs.iter().enumerate() {
            let part = changes(engine, s.dep, a, b)?;
            out.extend(part.into_iter().map(|c| (k, c)));
        }
        out.sort_by_key(|(_, c)| c.pos);
        Some(out)
    }

    async fn moved(&self, sets: &Counted, k: usize, flipped: &[(Bson, bool)], p: Pos) -> Result<Vec<(Pos, bool, crate::engine::Row)>> {
        let values: Vec<Bson> = flipped.iter().map(|(v, _)| v.clone()).collect();
        let field = &self.specs[k].field;
        let cmd = doc! {
            "find": &self.coll,
            "filter": { field: { "$in": values } },
            "batchSize": 100_000,
            "readConcern": at(p.0),
        };
        let docs: Vec<Document> = self.db.run_cursor_command(cmd).await?.try_collect().await?;
        let before = Before { sets, k, flipped };
        let mut out = vec![];
        for d in docs {
            let (was, is) = (self.filter.matches(&d, &before), self.filter.matches(&d, sets));
            if was != is {
                out.push((p, is, to_row(&d)));
            }
        }
        Ok(out)
    }
}

/// The changes of a collection in (a, b], from memory or disk; `None` when they are no longer kept (or can't be
/// read), which makes clients load the shape again.
fn changes(engine: &Engine, id: u32, a: Pos, b: Pos) -> Option<Vec<Arc<Change>>> {
    engine.changes(id, a, b).unwrap_or_else(|e| {
        tracing::warn!("can't read old changes: {e:#}");
        None
    })
}

impl Indexed for Index {
    fn route(&self) -> Option<crate::route::Route> {
        let (k, keys) = self.route.as_ref()?;
        Some(crate::route::Route {
            field: self.specs[*k].field.clone(),
            keys: keys.lock().clone(),
        })
    }

    fn evaluate<'a>(&'a self, engine: &'a Arc<Engine>, from: Pos, to: Pos, hits: Option<Vec<Arc<Change>>>) -> BoxFuture<'a, Result<Computed>> {
        async move {
            let mut st = self.state.lock().await;
            // Nothing new for this rule: most wakeups, with many shapes on a busy collection.
            if from >= to {
                return Ok(Computed { changes: vec![], moves: vec![], refetch: None });
            }
            // Usually the range starts where the index is: work on its sets in place, without a copy.
            let in_place = from == st.at;
            let mut sets = if in_place { std::mem::take(&mut st.sets) } else { st.sets.clone() };
            let lost = Computed {
                changes: vec![],
                moves: vec![],
                refetch: Some(to),
            };
            // The values as of `from`: undo (or redo) what changed since the index's position.
            if from < st.at {
                let Some(back) = self.dep_changes(engine, from, st.at) else { return Ok(lost) };
                for (k, c) in back.iter().rev() {
                    apply(&mut sets, *k, &self.specs[*k], c, false);
                }
            } else if from > st.at {
                let Some(fwd) = self.dep_changes(engine, st.at, from) else { return Ok(lost) };
                for (k, c) in &fwd {
                    apply(&mut sets, *k, &self.specs[*k], c, true);
                }
            }
            let Some(deps) = self.dep_changes(engine, from, to) else {
                if in_place {
                    st.sets = sets;
                }
                return Ok(lost);
            };
            // The routed changes are enough while the values stay; once a subquery changed, a row with a value
            // it added may be anywhere after.
            let main: Vec<Arc<Change>> = match hits {
                Some(h) if deps.is_empty() => h.into_iter().filter(|c| c.pos > from && c.pos <= to).collect(),
                _ => match changes(engine, self.table, from, to) {
                    Some(c) => c,
                    None => {
                        if in_place {
                            st.sets = sets;
                        }
                        return Ok(lost);
                    }
                },
            };
            let mut out = Computed {
                changes: Vec::with_capacity(main.len()),
                moves: vec![],
                refetch: None,
            };
            let (mut i, mut j) = (0, 0);
            while i < main.len() || j < deps.len() {
                if j < deps.len() && (i == main.len() || deps[j].1.pos < main[i].pos) {
                    let (k, c) = &deps[j];
                    j += 1;
                    if c.op == Op::Truncate {
                        out.refetch = out.refetch.max(Some(c.pos));
                        continue;
                    }
                    let flipped = apply(&mut sets, *k, &self.specs[*k], c, true);
                    if !flipped.is_empty() {
                        match self.moved(&sets, *k, &flipped, c.pos).await {
                            Ok(m) => out.moves.extend(m),
                            Err(e) => {
                                tracing::warn!("can't read the rows a change moved ({e:#}); clients load the shape again");
                                out.refetch = out.refetch.max(Some(c.pos));
                            }
                        }
                    }
                } else {
                    let c = &main[i];
                    i += 1;
                    if c.op == Op::Truncate {
                        out.refetch = out.refetch.max(Some(c.pos));
                        out.changes.push((c.clone(), false, false));
                        continue;
                    }
                    let m = |d: &Option<Document>| d.as_ref().is_some_and(|d| self.filter.matches(d, &sets));
                    let (new_in, old_in) = match &c.docs {
                        Some(d) => (m(&d.new), m(&d.old)),
                        None => (false, false),
                    };
                    out.changes.push((c.clone(), new_in, old_in));
                }
            }
            tracing::trace!(?from, ?to, at = ?st.at, main = main.len(), deps = deps.len(), sent = out.changes.iter().filter(|c| c.1 || c.2).count(), moves = out.moves.len(), values = ?sets.0.iter().map(|m| m.len()).collect::<Vec<_>>(), "indexed rule evaluated");
            if in_place || to > st.at {
                if let Some((k, keys)) = &self.route {
                    *keys.lock() = hashed(&sets, *k);
                }
                st.sets = sets;
                st.at = to;
            }
            Ok(out)
        }
        .boxed()
    }
}
