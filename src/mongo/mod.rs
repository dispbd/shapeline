//! MongoDB as a source: one change stream for the whole database (with pre- and post-images, MongoDB's
//! counterpart of `REPLICA IDENTITY FULL`), first loads read at the change log's position with
//! `readConcern: snapshot` and `atClusterTime`, and filters that the service can't evaluate run by MongoDB on the
//! changed documents themselves (`$documents`). Rules with `$inSelect` are followed by an index kept here
//! (`index`), or by `$lookup` (`SUBQUERIES=lookup`).
//!
//! Positions are cluster times, `seconds << 32 | increment`: the changes of one transaction share one.

mod filter;
mod index;

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use futures::future::{BoxFuture, FutureExt};
use futures::TryStreamExt;
use mongodb::bson::{self, doc, Bson, Document, Timestamp};
use mongodb::change_stream::event::{ChangeStreamEvent, OperationType, ResumeToken};
use mongodb::options::{ChangeStreamOptions, FullDocumentBeforeChangeType, FullDocumentType};
use mongodb::{Client, Database};
use parking_lot::{Mutex, RwLock};
use serde_json::{Map, Value};
use tracing::{info, warn};

use crate::engine::{Change, Docs, Engine, Op, Pos, Row, Tracked, LAST};
use crate::source::{Chunk, Evaluated, Indexed, Loaded, Matcher, Read, Source};
use crate::Config;
pub use filter::Filter;

/// Where the service keeps its resume token, in the synced database.
const STATE: &str = "shapeline_state";

pub struct Mongo {
    cfg: Config,
    client: Client,
    pub db: Database,
    db_name: String,
    /// Tracked collections: name → (log id, whether strings order by bytes, i.e. no collation).
    collections: RwLock<HashMap<String, (u32, bool)>>,
    next_id: AtomicU32,
    system_id: RwLock<String>,
    /// Committed positions and their resume tokens, oldest first: where a restart may resume.
    tokens: Mutex<VecDeque<(u64, ResumeToken)>>,
    saved: Mutex<u64>,
}

pub fn pos_of(t: Timestamp) -> u64 {
    (t.time as u64) << 32 | t.increment as u64
}

pub fn timestamp_of(p: u64) -> Timestamp {
    Timestamp {
        time: (p >> 32) as u32,
        increment: p as u32,
    }
}

/// The cluster time in a resume token (`{_data: "82<8 bytes of timestamp>..."}`), for tokens of events and the
/// high water marks of empty batches alike.
fn token_pos(t: &ResumeToken) -> Option<u64> {
    let b = bson::to_bson(t).ok()?;
    let data = b.as_document()?.get_str("_data").ok()?;
    if data.len() < 18 || &data[..2] != "82" {
        return None;
    }
    u64::from_str_radix(&data[2..18], 16).ok()
}

/// A document as JSON, the way clients get it: ObjectIds as hex, dates as ISO 8601 in UTC, 64-bit integers
/// and decimals as JSON numbers where exact, binary as base64.
pub fn to_json(v: &Bson) -> Value {
    match v {
        Bson::Null | Bson::Undefined => Value::Null,
        Bson::Boolean(b) => Value::Bool(*b),
        Bson::Int32(i) => Value::from(*i),
        Bson::Int64(i) => Value::from(*i),
        Bson::Double(f) => serde_json::Number::from_f64(*f)
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(f.to_string())),
        Bson::String(s) => Value::String(s.clone()),
        Bson::ObjectId(o) => Value::String(o.to_hex()),
        Bson::DateTime(d) => Value::String(d.try_to_rfc3339_string().unwrap_or_else(|_| d.timestamp_millis().to_string())),
        Bson::Decimal128(d) => serde_json::from_str::<serde_json::Number>(&d.to_string())
            .map(Value::Number)
            .unwrap_or_else(|_| Value::String(d.to_string())),
        Bson::Document(d) => Value::Object(to_row(d)),
        Bson::Array(a) => Value::Array(a.iter().map(to_json).collect()),
        Bson::Binary(b) => Value::String(base64(&b.bytes)),
        Bson::Timestamp(t) => Value::from(pos_of(*t)),
        Bson::RegularExpression(r) => Value::String(format!("/{}/{}", r.pattern, r.options)),
        other => other.clone().into_relaxed_extjson(),
    }
}

pub fn to_row(d: &Document) -> Row {
    let mut m = Map::with_capacity(d.len());
    for (k, v) in d {
        m.insert(k.clone(), to_json(v));
    }
    m
}

fn base64(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for c in bytes.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..4 {
            if i <= c.len() {
                out.push(A[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// The `snapshot` read concern at a position of the change log.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    (0..s.len())
        .step_by(2)
        .map(|i| s.get(i..i + 2).and_then(|h| u8::from_str_radix(h, 16).ok()))
        .collect()
}

fn at(p: u64) -> Document {
    doc! { "level": "snapshot", "atClusterTime": timestamp_of(p) }
}

struct Mql {
    filter: Filter,
}

impl Matcher for Mql {
    fn matches(&self, c: &Change, old: bool) -> bool {
        let Some(docs) = &c.docs else { return false };
        let d = if old { &docs.old } else { &docs.new };
        d.as_ref().is_some_and(|d| self.filter.matches(d, &filter::NoSets))
    }
}

/// A transaction being read: its position and changes by collection.
/// The changes of one cluster time. A write of many documents (insert_many, update_many) and a transaction share
/// one; the first is committed event by event, a transaction only once complete.
struct Pending {
    pos: u64,
    /// The index the next change gets.
    next: u32,
    changes: Vec<(u32, Change)>,
    token: ResumeToken,
}

impl Mongo {
    pub async fn new(cfg: Config) -> Result<Arc<Self>> {
        let opts = mongodb::options::ClientOptions::parse(&cfg.database_url)
            .await
            .context("DATABASE_URL is not a MongoDB URL")?;
        let db_name = opts
            .default_database
            .clone()
            .context("DATABASE_URL must name the database, as in mongodb://localhost:27017/app")?;
        let mut opts = opts;
        opts.app_name = Some("shapeline".into());
        opts.max_pool_size = Some(cfg.pool_size as u32);
        let client = Client::with_options(opts)?;
        let db = client.database(&db_name);
        Ok(Arc::new(Mongo {
            cfg,
            client,
            db,
            db_name,
            collections: Default::default(),
            next_id: AtomicU32::new(1),
            system_id: Default::default(),
            tokens: Default::default(),
            saved: Default::default(),
        }))
    }

    pub fn ordered_strings(&self, id: u32) -> bool {
        self.collections.read().values().find(|(i, _)| *i == id).is_none_or(|(_, o)| *o)
    }

    /// The documents of `coll` matching `filter`, as of the position `p` of the change log.
    pub async fn find_at(&self, coll: &str, filter: Document, projection: Option<Document>, p: u64) -> Result<Vec<Document>> {
        let mut cmd = doc! { "find": coll, "filter": filter, "batchSize": 100_000, "readConcern": at(p) };
        if let Some(pr) = projection {
            cmd.insert("projection", pr);
        }
        let cursor = self.db.run_cursor_command(cmd).await.with_context(|| format!("can't read {coll}"))?;
        Ok(cursor.try_collect().await?)
    }

    /// Runs a database-level aggregation (`$documents` first), as of `p` when given.
    async fn aggregate(&self, pipeline: Vec<Document>, p: Option<u64>) -> Result<Vec<Document>> {
        let mut cmd = doc! { "aggregate": 1, "pipeline": pipeline, "cursor": {} };
        if let Some(p) = p {
            cmd.insert("readConcern", at(p));
        }
        let cursor = self.db.run_cursor_command(cmd).await?;
        Ok(cursor.try_collect().await?)
    }

    /// A cluster time the snapshot reads can use, whose changes are all in the log: the head of the change log, or
    /// later if the head is too old for MongoDB's snapshot history (an idle database). Reads at it see what the
    /// log has up to `(it, LAST)`.
    async fn read_position(&self, engine: &Engine) -> Result<u64> {
        let mut ready = engine.ready.subscribe();
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut mark = None;
        // A head inside a cluster time: the rest of it, or a later time, usually comes within the stream's next
        // batch. Reading before it would miss the part the log has, and a client of a rule whose subquery that
        // part changed would be told to reload again.
        let start = engine.head();
        if start.1 != LAST {
            let until = Instant::now() + Duration::from_secs(1);
            while engine.head().1 != LAST && engine.head().0 == start.0 && Instant::now() < until {
                let _ = tokio::time::timeout(Duration::from_millis(20), ready.changed()).await;
            }
        }
        loop {
            // A head inside a cluster time (the log has part of a write of many documents, and the stream may
            // never pause for the rest under steady writes): read just before it. The log has every change of
            // that time, so clients get them all from there.
            let head = match engine.head() {
                (p, LAST) => p,
                (p, _) => p - 1,
            };
            // Once a mark was written, wait for the stream to pass it.
            if mark.is_none_or(|m| head >= m) {
                let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs();
                if (head >> 32) + 60 >= now {
                    return Ok(head);
                }
                // Too old for MongoDB's snapshot history (an idle database): write something, and wait for the
                // stream to pass it.
                let mut session = self.client.start_session().await?;
                self.db
                    .collection::<Document>(STATE)
                    .update_one(doc! { "_id": format!("{}-mark", self.cfg.slot) }, doc! { "$currentDate": { "at": true } })
                    .upsert(true)
                    .session(&mut session)
                    .await?;
                mark = Some(session.operation_time().map(pos_of).context("no operation time")?);
                continue;
            }
            if Instant::now() > deadline {
                bail!("the change stream is behind; try again");
            }
            let _ = tokio::time::timeout(Duration::from_millis(50), ready.changed()).await;
        }
    }

    async fn stream(self: Arc<Self>, engine: Arc<Engine>) -> Result<()> {
        let state = self.db.collection::<Document>(STATE);
        let slot = self.cfg.slot.clone();
        // Where it is now: ready once the stream gets there.
        let mut session = self.client.start_session().await?;
        let hello = self.db.run_command(doc! { "hello": 1 }).session(&mut session).await?;
        let now = session.operation_time().map(pos_of).context("MongoDB gave no operation time")?;
        let set = hello
            .get_str("setName")
            .map(str::to_owned)
            .or_else(|_| hello.get_str("msg").map(|_| "sharded".to_owned()));
        let Ok(set) = set else {
            bail!("MongoDB must be a replica set (change streams need one): start mongod with --replSet rs0 and run rs.initiate(), even for a single node");
        };
        *self.system_id.write() = format!("{set}/{}", self.db_name);

        let last = self.tokens.lock().back().cloned();
        let resume = match last {
            Some((_, t)) => Some(t),
            None => match state.find_one(doc! { "_id": &slot }).await {
                Ok(Some(d)) => {
                    // The collections clients followed before a restart, so the changes read again reach them.
                    if let Ok(names) = d.get_array("collections") {
                        for n in names.iter().filter_map(Bson::as_str) {
                            if let Err(e) = engine.track(n).await {
                                warn!("{n} was followed before, and can't be now: {e:#}");
                            }
                        }
                    }
                    d.get("token").and_then(|t| bson::from_bson::<ResumeToken>(t.clone()).ok())
                }
                Ok(None) => None,
                Err(e) => {
                    warn!("can't read the saved position from {STATE}: {e}");
                    None
                }
            },
        };
        let opts = |resume: Option<ResumeToken>| {
            let mut o = ChangeStreamOptions::default();
            o.full_document = Some(FullDocumentType::WhenAvailable);
            o.full_document_before_change = Some(FullDocumentBeforeChangeType::WhenAvailable);
            o.max_await_time = Some(Duration::from_millis(500));
            o.batch_size = Some(1000);
            match resume {
                Some(t) => o.start_after = Some(t),
                None => o.start_at_operation_time = Some(timestamp_of(now)),
            }
            o
        };
        let pipeline = vec![doc! { "$match": { "ns.coll": { "$ne": STATE } } }];
        let cs = match &resume {
            Some(t) => match self.db.watch().pipeline(pipeline.clone()).with_options(opts(Some(t.clone()))).await {
                Ok(cs) => {
                    engine.start_at(token_pos(t).unwrap_or(now - 1), false);
                    cs
                }
                Err(e) => {
                    // The oplog no longer has the position: start from now, and clients load their shapes again.
                    warn!("can't resume the change stream ({e}); starting from now");
                    self.tokens.lock().clear();
                    engine.start_at(now - 1, true);
                    self.db.watch().pipeline(pipeline).with_options(opts(None)).await?
                }
            },
            None => {
                engine.start_at(now - 1, true);
                self.db.watch().pipeline(pipeline).with_options(opts(None)).await?
            }
        }
        .with_type::<ChangeStreamEvent<Document>>();
        info!("following the change stream of {}", self.db_name);

        // A task reads the stream ahead (the driver decodes the next events while these are committed), and tells
        // when the batch so far is used up: the channel is empty. `None` is an empty batch, with its high water mark.
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<(Option<ChangeStreamEvent<Document>>, Option<ResumeToken>)>>(4096);
        let reader = tokio::spawn(async move {
            let mut cs = cs;
            loop {
                let r = cs.next_if_any().await.map(|ev| (ev, cs.resume_token())).map_err(anyhow::Error::from);
                let failed = r.is_err();
                if tx.send(r).await.is_err() || failed {
                    return;
                }
            }
        });
        struct Abort(tokio::task::JoinHandle<()>);
        impl Drop for Abort {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let _reader = Abort(reader);

        let mut pending: Option<Pending> = None;
        // Changes ready for clients, committed together once the events read so far are used up: one commit (one
        // wakeup of the shapes) per batch, not per event, and no wait for it.
        let mut ready: Vec<(u32, Change)> = vec![];
        // The latest cluster time known complete, and its resume token: a restart can resume after it.
        let mut sealed: Option<(u64, ResumeToken)> = None;
        let mut tick = Instant::now();
        let seal = |p: Pending, ready: &mut Vec<(u32, Change)>, sealed: &mut Option<(u64, ResumeToken)>| {
            ready.extend(p.changes);
            *sealed = Some((p.pos, p.token));
        };
        let flush = |ready: &mut Vec<(u32, Change)>, sealed: &mut Option<(u64, ResumeToken)>, pending: Option<&Pending>, engine: &Engine| {
            // The cluster time still open has changes in `ready` (a write of many documents): the head stays
            // inside it.
            match pending.filter(|x| ready.last().is_some_and(|(_, c)| c.pos.0 == x.pos)) {
                Some(x) => {
                    engine.commit(x.pos, std::mem::take(ready), false)?;
                }
                None => {
                    if let Some((p, _)) = sealed {
                        engine.commit(*p, std::mem::take(ready), true)?;
                    }
                }
            }
            if let Some(s) = sealed.take() {
                self.tokens.lock().push_back(s);
            }
            anyhow::Ok(())
        };
        loop {
            let Some(first) = rx.recv().await else { bail!("the change stream ended") };
            let mut next = Some(first);
            while let Some(r) = next.take() {
                match r? {
                    (Some(ev), _) => {
                        let p = ev.cluster_time.map(pos_of).context("a change event without a cluster time")?;
                        if pending.as_ref().is_some_and(|x| x.pos != p) {
                            seal(pending.take().unwrap(), &mut ready, &mut sealed);
                        }
                        let in_tx = ev.txn_number.is_some();
                        let token = ev.id.clone();
                        let px = pending.get_or_insert_with(|| Pending {
                            pos: p,
                            next: 0,
                            changes: vec![],
                            token: token.clone(),
                        });
                        px.token = token;
                        if self.add(ev, px)? {
                            // Dropped, renamed: the next stream starts after it.
                            seal(pending.take().unwrap(), &mut ready, &mut sealed);
                            flush(&mut ready, &mut sealed, None, &engine)?;
                            bail!("the change stream was invalidated (a dropped or renamed database)");
                        }
                        // Outside a transaction an event is all of its write: ready now, though more events of the
                        // same cluster time may follow. A transaction waits until its cluster time is complete.
                        if !in_tx {
                            ready.append(&mut px.changes);
                        }
                    }
                    (None, t) => {
                        if let Some((t, hw)) = t.and_then(|t| token_pos(&t).map(|hw| (t, hw))) {
                            // An empty batch: the server read the oplog up to `hw`, and a write is one oplog entry,
                            // so every event of a time up to it came.
                            if pending.as_ref().is_some_and(|x| x.pos <= hw) {
                                seal(pending.take().unwrap(), &mut ready, &mut sealed);
                            }
                            flush(&mut ready, &mut sealed, pending.as_ref(), &engine)?;
                            engine.saw(hw);
                            if pending.is_none() && (hw, LAST) > engine.head() {
                                engine.advance(hw);
                                self.tokens.lock().push_back((hw, t));
                            }
                        }
                    }
                }
                if ready.len() < 5000 {
                    next = rx.try_recv().ok();
                }
            }
            flush(&mut ready, &mut sealed, pending.as_ref(), &engine)?;
            engine.ready_at(now);
            if tick.elapsed() >= Duration::from_secs(1) {
                tick = Instant::now();
                let ack = engine.prune(pending.as_ref().map(|p| p.pos));
                self.save(&state, ack).await;
            }
        }
    }

    /// Adds an event to its transaction. Says whether it ends the stream.
    fn add(&self, ev: ChangeStreamEvent<Document>, tx: &mut Pending) -> Result<bool> {
        let coll = ev.ns.as_ref().and_then(|n| n.coll.clone());
        let id = |c: &Option<String>| c.as_ref().and_then(|c| self.collections.read().get(c).map(|x| x.0));
        let truncate = |id: u32, tx: &mut Pending| {
            let p = (tx.pos, tx.next);
            tx.next += 1;
            tx.changes.push((id, Change::new(p, 0, Op::Truncate, None, None)));
        };
        match ev.operation_type {
            OperationType::Invalidate => return Ok(true),
            OperationType::Drop | OperationType::Rename => {
                for c in [coll, ev.to.and_then(|n| n.coll)] {
                    if let Some(id) = id(&c) {
                        truncate(id, tx);
                    }
                }
            }
            OperationType::DropDatabase => {
                let ids: Vec<u32> = self.collections.read().values().map(|x| x.0).collect();
                for id in ids {
                    truncate(id, tx);
                }
            }
            OperationType::Insert | OperationType::Update | OperationType::Replace | OperationType::Delete => {
                let Some(id) = id(&coll) else {
                    tracing::trace!(collection = ?coll, "a change of a collection nobody follows");
                    return Ok(false);
                };
                let (new, old) = (ev.full_document, ev.full_document_before_change);
                let op = match ev.operation_type {
                    OperationType::Insert => Op::Insert,
                    OperationType::Delete => Op::Delete,
                    _ => Op::Update,
                };
                // Without its images a change can't be evaluated: the collection's pre- and post-images were
                // turned off, or have expired. Clients load their shapes again.
                let missing = match op {
                    Op::Insert => new.is_none(),
                    Op::Delete => old.is_none(),
                    _ => new.is_none() || old.is_none(),
                };
                if missing {
                    warn!(collection = ?coll, "a change without its pre- or post-image; clients of the collection's shapes load again");
                    truncate(id, tx);
                    return Ok(false);
                }
                let p = (tx.pos, tx.next);
                tx.next += 1;
                let mut c = Change::new(p, 0, op, new.as_ref().map(to_row), old.as_ref().map(to_row));
                if ev.operation_type == OperationType::Update {
                    if let Some(u) = &ev.update_description {
                        let mut fields: Vec<String> = u
                            .updated_fields
                            .keys()
                            .map(String::as_str)
                            .chain(u.removed_fields.iter().map(String::as_str))
                            .chain(u.truncated_arrays.iter().flatten().map(|t| t.field.as_str()))
                            .map(|f| f.split('.').next().unwrap_or(f).to_owned())
                            .collect();
                        fields.sort();
                        fields.dedup();
                        c.changed = Some(fields);
                    }
                }
                c.docs = Some(Box::new(Docs { new, old }));
                tx.changes.push((id, c));
            }
            _ => {}
        }
        Ok(false)
    }

    /// Saves the resume token of the latest position at or before `ack`, so a restart reads again what is kept.
    async fn save(&self, state: &mongodb::Collection<Document>, ack: u64) {
        let token = {
            let mut tokens = self.tokens.lock();
            let n = tokens.partition_point(|(p, _)| *p <= ack);
            if n == 0 {
                return;
            }
            tokens.drain(..n - 1);
            tokens.front().cloned()
        };
        let Some((p, token)) = token else { return };
        if *self.saved.lock() == p {
            return;
        }
        let Ok(t) = bson::to_bson(&token) else { return };
        let r = state
            .update_one(doc! { "_id": &self.cfg.slot }, doc! { "$set": { "token": t, "at": timestamp_of(p) } })
            .upsert(true)
            .await;
        match r {
            Ok(_) => *self.saved.lock() = p,
            Err(e) => warn!("can't save the position to {STATE}: {e}"),
        }
    }

    /// The documents of a shape as of the position `p`: each subquery read in the same snapshot, then the
    /// collection with their values in the filter.
    async fn read_shape(&self, table: &Tracked, d: &Document, p: u64) -> Result<Vec<Document>> {
        let coll = table_coll(table);
        let mut values = vec![];
        for s in filter::selects(d) {
            let docs = self.find_at(&s.from, s.where_.clone(), Some(doc! { &s.select: 1 }), p).await?;
            let mut seen = std::collections::HashSet::new();
            let mut vs = vec![];
            for doc in &docs {
                for v in filter::selected(doc, &s.select) {
                    if seen.insert(filter::Key::of(&v)) {
                        vs.push(v);
                    }
                }
            }
            values.push(vs);
        }
        // A long list would make a command past MongoDB's 16 MB limit: the longest one, if the filter only
        // grows with it, is split into parts, and the documents of each part joined.
        let grows = filter::select_grows(d);
        let longest = (0..values.len()).filter(|&i| grows[i]).max_by_key(|&i| bson_size(&values[i]));
        let parts: Vec<Vec<Bson>> = match longest {
            Some(i) if bson_size(&values[i]) > IN_BYTES => split_values(&values[i], IN_BYTES),
            _ => vec![],
        };
        let docs = if parts.len() > 1 {
            let i = longest.expect("split");
            let mut seen = std::collections::HashSet::new();
            let mut docs = vec![];
            for part in parts {
                let f = filter::replace_selects(d, &mut |j, field, _| {
                    let vs = if j == i { part.clone() } else { values[j].clone() };
                    doc! { field: { "$in": vs } }
                });
                for doc in self.find_at(&coll, f, None, p).await? {
                    // A document whose field has values in two parts matches both.
                    if seen.insert(doc.get("_id").map(filter::Key::of)) {
                        docs.push(doc);
                    }
                }
            }
            docs
        } else {
            let f = filter::replace_selects(d, &mut |i, field, _| doc! { field: { "$in": values[i].clone() } });
            self.find_at(&coll, f, None, p).await?
        };
        Ok(docs)
    }

    /// Whether `indexed` follows the rule `d` with an index (see `index::Index::load`).
    fn indexable(&self, d: &Document) -> bool {
        let selects = filter::selects(d);
        if self.cfg.subqueries != "index" || selects.is_empty() {
            return false;
        }
        let ordered = |coll: &str| self.collections.read().get(coll).is_none_or(|(_, o)| *o);
        selects.iter().all(|s| Filter::compile(&s.where_, ordered(&s.from)).is_some())
    }

    fn selects_with_ids(&self, d: &Document) -> Vec<filter::Select> {
        filter::selects(d)
    }
}

impl Source for Mongo {
    fn prepare(&self) -> BoxFuture<'_, Result<()>> {
        async move {
            self.db.run_command(doc! { "ping": 1 }).await.context("can't connect to DATABASE_URL")?;
            let hello = self.db.run_command(doc! { "hello": 1 }).await?;
            if hello.get_str("setName").is_err() && hello.get_str("msg").is_err() {
                bail!("MongoDB must be a replica set (change streams need one): start mongod with --replSet rs0 and run rs.initiate(), even for a single node");
            }
            Ok(())
        }
        .boxed()
    }

    fn table_name(&self, name: &str) -> Result<String> {
        if name.is_empty() || name.contains('$') || name.contains('\0') || name.starts_with("system.") || name == STATE {
            bail!("table: {name:?} is not a collection name");
        }
        Ok(name.to_owned())
    }

    fn install<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Tracked>> {
        async move {
            let mut found = self.db.list_collections().filter(doc! { "name": name }).await?;
            let Some(spec) = found.try_next().await? else {
                bail!("no collection {name} in the database {}", self.db_name)
            };
            if spec.collection_type != mongodb::results::CollectionType::Collection {
                bail!("{name} is not a collection (views and time series collections have no change stream)");
            }
            let enabled = spec.options.change_stream_pre_and_post_images.is_some_and(|o| o.enabled);
            if !enabled {
                if !self.cfg.install {
                    bail!("{name} has no pre- and post-images for change streams: run `db.runCommand({{collMod: \"{name}\", changeStreamPreAndPostImages: {{enabled: true}}}})`, or set INSTALL=true");
                }
                self.db
                    .run_command(doc! { "collMod": name, "changeStreamPreAndPostImages": { "enabled": true } })
                    .await
                    .with_context(|| format!("can't turn on pre- and post-images for {name}"))?;
            }
            if let Err(e) = self
                .db
                .collection::<Document>(STATE)
                .update_one(doc! { "_id": &self.cfg.slot }, doc! { "$addToSet": { "collections": name } })
                .upsert(true)
                .await
            {
                warn!("can't save the collections followed to {STATE}: {e}");
            }
            let ordered = spec.options.collation.is_none();
            let id = {
                let mut cols = self.collections.write();
                let next = &self.next_id;
                cols.entry(name.to_owned()).or_insert_with(|| (next.fetch_add(1, Ordering::Relaxed), ordered)).0
            };
            Ok(Tracked {
                id,
                name: format!("{}.{}", crate::sql::ident(&self.db_name), crate::sql::ident(name)),
                schema: self.db_name.clone(),
                columns: vec![],
                pk: vec!["_id".into()],
                types: HashMap::new(),
                layout: 0,
            })
        }
        .boxed()
    }

    fn run(self: Arc<Self>, engine: Arc<Engine>) -> BoxFuture<'static, Result<()>> {
        self.stream(engine).boxed()
    }

    fn condition(&self, cond: &str, params: &[String]) -> Result<String> {
        let d = filter::parse(cond, params)?;
        Ok(if d.is_empty() { String::new() } else { filter::canonical(&d) })
    }

    fn implicit_deps(&self, cond: &str) -> Result<Vec<(String, String)>> {
        let d = filter::from_canonical(cond)?;
        Ok(self.selects_with_ids(&d).into_iter().map(|s| (s.from, filter::canonical(&s.where_))).collect())
    }

    fn compile(&self, table: &Tracked, cond: &str) -> Option<Arc<dyn Matcher>> {
        let d = filter::from_canonical(cond).ok()?;
        // Rules that read other collections are indexed, or evaluated with $lookup.
        if !filter::selects(&d).is_empty() {
            return None;
        }
        Filter::compile(&d, self.ordered_strings(table.id)).map(|filter| Arc::new(Mql { filter }) as Arc<dyn Matcher>)
    }

    fn evaluate<'a>(&'a self, _table: &'a Tracked, cond: &'a str, changes: &'a [Arc<Change>], at: Pos) -> BoxFuture<'a, Result<Vec<Evaluated>>> {
        async move {
            let d = filter::from_canonical(cond)?;
            let mut docs = vec![];
            for (i, c) in changes.iter().enumerate() {
                let Some(ds) = &c.docs else { continue };
                for (old, d) in [(false, &ds.new), (true, &ds.old)] {
                    if let Some(d) = d {
                        let mut d = d.clone();
                        d.insert("__sl_i", i as i64);
                        d.insert("__sl_old", old);
                        docs.push(Bson::Document(d));
                    }
                }
            }
            let mut out: Vec<Evaluated> = changes
                .iter()
                .enumerate()
                .map(|(i, c)| Evaluated {
                    i,
                    new_in: false,
                    old_in: false,
                    new_row: c.new.clone(),
                    old_row: c.old.clone(),
                })
                .collect();
            if docs.is_empty() {
                return Ok(out);
            }
            let (pipeline, filter) = lookup_pipeline(&d);
            let mut stages = vec![doc! { "$documents": docs }];
            stages.extend(pipeline);
            stages.push(doc! { "$match": filter });
            stages.push(doc! { "$project": { "_id": 0, "__sl_i": 1, "__sl_old": 1 } });
            // With $lookup, the collections it reads as of the end of the batch.
            let reads = !filter::selects(&d).is_empty();
            let rows = match self.aggregate(stages.clone(), reads.then_some(at.0)).await {
                Ok(r) => r,
                Err(e) if reads => {
                    warn!("$lookup as of the batch failed ({e:#}); reading the current state");
                    self.aggregate(stages, None).await?
                }
                Err(e) => return Err(e),
            };
            for r in rows {
                let i = r.get_i64("__sl_i")? as usize;
                if r.get_bool("__sl_old")? {
                    out[i].old_in = true;
                } else {
                    out[i].new_in = true;
                }
            }
            Ok(out)
        }
        .boxed()
    }

    fn first_load<'a>(&'a self, engine: &'a Engine, table: &'a Tracked, cond: &'a str, _deps: &'a [(Tracked, String)]) -> BoxFuture<'a, Result<Loaded>> {
        async move {
            let d = filter::from_canonical(cond)?;
            let p = self.read_position(engine).await?;
            let docs = self.read_shape(table, &d, p).await?;
            // A rule with subqueries that the index won't follow keeps the shape's rows from here (see
            // `rows_now`); an indexed one keeps its subqueries' values instead.
            let snapshot = (!self.indexable(&d)).then(|| p.to_string());
            Ok((docs.iter().map(to_row).collect(), (p, LAST), snapshot))
        }
        .boxed()
    }

    fn rows_now<'a>(&'a self, engine: &'a Engine, table: &'a Tracked, cond: &'a str) -> BoxFuture<'a, Result<Option<Read>>> {
        async move {
            let d = filter::from_canonical(cond)?;
            let p = self.read_position(engine).await?;
            let docs = self.read_shape(table, &d, p).await?;
            Ok(Some((docs.iter().map(to_row).collect(), p.to_string())))
        }
        .boxed()
    }

    fn seen_by(&self, snapshot: &str, change: &Change) -> bool {
        // A read at a cluster time sees every change of that time and before (see `read_position`).
        snapshot.parse::<u64>().is_ok_and(|p| change.pos.0 <= p)
    }

    fn chunks(&self) -> bool {
        true
    }

    fn load_chunk<'a>(
        &'a self,
        engine: &'a Engine,
        table: &'a Tracked,
        cond: &'a str,
        after: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<Chunk>>> {
        async move {
            // Every part is read at the first one's cluster time, while MongoDB keeps its snapshot history.
            let (p, last) = match after {
                None => (self.read_position(engine).await?, None),
                Some(a) => {
                    let c = bson::from_slice::<Document>(&unhex(a).context("bad chunk offset")?)?;
                    (c.get_i64("at")? as u64, c.get("id").cloned())
                }
            };
            let coll = table_coll(table);
            let mut cmd = doc! {
                "find": &coll,
                "filter": filter::from_canonical(cond)?,
                "sort": { "_id": 1 },
                "hint": { "_id": 1 },
                "limit": (limit + 1) as i64,
                "batchSize": 100_000,
                "readConcern": at(p),
            };
            // `min` bounds the index scan by the index's own order, which `$gt` would not across BSON types.
            if let Some(id) = &last {
                cmd.insert("min", doc! { "_id": id.clone() });
            }
            let docs: Vec<Document> = match self.db.run_cursor_command(cmd).await {
                Ok(cursor) => cursor.try_collect().await?,
                Err(e) if matches!(e.kind.as_ref(), mongodb::error::ErrorKind::Command(c) if c.code == 239) => return Ok(None),
                Err(e) => return Err(anyhow::Error::from(e).context(format!("can't read {coll}"))),
            };
            let skip = usize::from(last.is_some() && docs.first().and_then(|d| d.get("_id")) == last.as_ref());
            let docs: Vec<Document> = docs.into_iter().skip(skip).take(limit).collect();
            let next = match docs.last() {
                Some(d) if docs.len() == limit => Some(hex(&bson::to_vec(&doc! { "at": p as i64, "id": d.get("_id").cloned().unwrap_or(Bson::Null) })?)),
                _ => None,
            };
            Ok(Some(Chunk {
                rows: docs.iter().map(to_row).collect(),
                pos: (p, LAST),
                next,
            }))
        }
        .boxed()
    }

    fn route_keys(&self, change: &Change, field: &str) -> Option<Vec<u64>> {
        if change.op == Op::Truncate {
            return None;
        }
        let docs = change.docs.as_ref()?;
        let mut keys = vec![];
        for d in [&docs.new, &docs.old].into_iter().flatten() {
            keys.extend(filter::selected(d, field).iter().map(|v| filter::Key::of(v).hash64()));
        }
        Some(keys)
    }

    fn indexed<'a>(&'a self, engine: &'a Arc<Engine>, table: &'a Tracked, cond: &'a str, _at: Pos) -> BoxFuture<'a, Result<Option<Arc<dyn Indexed>>>> {
        async move {
            if self.cfg.subqueries != "index" {
                return Ok(None);
            }
            let d = filter::from_canonical(cond)?;
            if filter::selects(&d).is_empty() {
                return Ok(None);
            }
            let Some(compiled) = Filter::compile(&d, self.ordered_strings(table.id)) else {
                return Ok(None);
            };
            let ix = index::Index::load(self, engine, table, &d, compiled).await?;
            Ok(ix.map(|ix| Arc::new(ix) as Arc<dyn Indexed>))
        }
        .boxed()
    }

    fn system_id(&self) -> String {
        self.system_id.read().clone()
    }
}

/// The most a first load puts in one `$in`, roughly, in bytes of BSON.
const IN_BYTES: usize = 4 << 20;

/// About how many bytes a value takes in a command's BSON.
fn value_size(v: &Bson) -> usize {
    match v {
        Bson::String(s) => s.len() + 16,
        Bson::Document(_) | Bson::Array(_) | Bson::Binary(_) => bson::to_vec(&doc! { "": v.clone() }).map_or(64, |b| b.len() + 8),
        _ => 24,
    }
}

fn bson_size(vs: &[Bson]) -> usize {
    vs.iter().map(value_size).sum()
}

/// The values in parts of about `max` bytes each.
fn split_values(vs: &[Bson], max: usize) -> Vec<Vec<Bson>> {
    let mut parts = vec![vec![]];
    let mut size = 0;
    for v in vs {
        let n = value_size(v);
        if size + n > max && !parts.last().expect("one").is_empty() {
            parts.push(vec![]);
            size = 0;
        }
        size += n;
        parts.last_mut().expect("one").push(v.clone());
    }
    parts
}

/// The collection's name from its tracked name `"db"."coll"`.
pub fn table_coll(t: &Tracked) -> String {
    let n = &t.name[crate::sql::ident(&t.schema).len() + 2..t.name.len() - 1];
    n.replace("\"\"", "\"")
}

/// A filter with subqueries as `$lookup` stages and the filter that reads their results.
fn lookup_pipeline(d: &Document) -> (Vec<Document>, Document) {
    let mut stages = vec![];
    let f = filter::replace_selects(d, &mut |i, field, s| {
        let as_ = format!("__sl_s{i}");
        stages.push(doc! { "$lookup": {
            "from": &s.from,
            "localField": field,
            "foreignField": &s.select,
            "pipeline": [{ "$match": s.where_.clone() }, { "$project": { "_id": 1 } }, { "$limit": 1 }],
            "as": &as_,
        } });
        doc! { &as_: { "$ne": [] } }
    });
    (stages, f)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_value_lists_are_split() {
        let vs: Vec<Bson> = (0..100).map(|i| Bson::String(format!("{i:04}"))).collect();
        let parts = split_values(&vs, 200);
        assert!(parts.len() > 5 && parts.iter().all(|p| bson_size(p) <= 200));
        assert_eq!(parts.concat(), vs, "every value once, in order");
        assert_eq!(split_values(&vs, 1).len(), 100, "a value larger than a part still goes, alone");
    }

    #[test]
    fn json_of_documents() {
        let oid = bson::oid::ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").unwrap();
        let d = doc! { "_id": oid, "n": 3_i64, "f": 1.5, "when": bson::DateTime::from_millis(0), "b": bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: b"hi!?".to_vec() } };
        let r = to_row(&d);
        assert_eq!(r["_id"], "65a1b2c3d4e5f60718293a4b");
        assert_eq!(r["n"], 3);
        assert_eq!(r["f"], 1.5);
        assert_eq!(r["when"], "1970-01-01T00:00:00Z");
        assert_eq!(r["b"], "aGkhPw==");
    }

    #[test]
    fn positions() {
        let t = Timestamp {
            time: 1_700_000_000,
            increment: 7,
        };
        assert_eq!(timestamp_of(pos_of(t)), t);
        assert!(
            pos_of(t)
                < pos_of(Timestamp {
                    time: 1_700_000_000,
                    increment: 8
                })
        );
        assert!(
            pos_of(t)
                < pos_of(Timestamp {
                    time: 1_700_000_001,
                    increment: 0
                })
        );
    }
}
