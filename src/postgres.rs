//! Postgres as a source: changes from the WAL through one logical replication slot (pgoutput), first loads in
//! a repeatable-read snapshot, and conditions that the service can't evaluate run by Postgres.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use deadpool_postgres::Pool;
use futures::future::{BoxFuture, FutureExt};
use parking_lot::RwLock;
use pgwire_replication::{Lsn, ReplicationClient, ReplicationConfig, ReplicationEvent};
use serde_json::{json, Map, Value};

use crate::engine::{Change, Engine, Op, Pos, Row, Tracked, LAST};
use crate::pgoutput::{self, Message, Relation, TextRow};
use crate::predicate::{self, Predicate};
use crate::source::{Chunk, Evaluated, Loaded, Matcher, Read, Source};
use crate::sql::{ident, inline_params, literal, qualified_table};
use crate::tls::Tls;
use crate::Config;

const MARK: &str = "shapeline";
/// The alias of a shape's row in queries: one no column is likely to have.
const ROW: &str = "\"shapeline row\"";

pub struct Postgres {
    cfg: Config,
    tls: Tls,
    pub pool: Pool,
    system_id: RwLock<String>,
    /// How the values of each column type of a tracked table become JSON, by the type's oid (see `Ty`).
    types: RwLock<HashMap<u32, Ty>>,
    /// The columns (name and type oid) of each relation as its last relation message in the WAL described them,
    /// kept across reconnects: a message that differs is a change of the table's columns.
    relations: RwLock<HashMap<u32, Vec<(String, u32)>>>,
    /// The layout (see `Tracked::layout`) each tracked table had when it was last described.
    layouts: RwLock<HashMap<u32, u64>>,
}

/// A column of a table, as `COLUMNS` reads it from the catalog.
pub struct Column {
    pub name: String,
    pub pk: bool,
    /// The column's type (a domain, say), as relation messages give it.
    pub type_oid: u32,
    pub ty: Ty,
    /// False under a nondeterministic collation, where equal text may differ in bytes.
    pub deterministic: bool,
}

/// Each column of a table (`$1`): its type, a domain's base type, an array's element (base) type and delimiter,
/// and whether its collation is deterministic.
pub const COLUMNS: &str = "select a.attname::text, coalesce(a.attnum = any(i.indkey), false), a.atttypid::int8, bt.oid::int8,
       coalesce(et.oid, 0)::int8, coalesce(e.typdelim, ',')::text, coalesce(co.collisdeterministic, true)
     from pg_attribute a
     left join pg_index i on i.indrelid = a.attrelid and i.indisprimary
     join pg_type t on t.oid = a.atttypid
     join pg_type bt on bt.oid = case when t.typtype = 'd' then t.typbasetype else t.oid end
     left join pg_type e on e.oid = bt.typelem and bt.typcategory = 'A'
     left join pg_type et on et.oid = case when e.typtype = 'd' then e.typbasetype else e.oid end
     left join pg_collation co on co.oid = a.attcollation
     where a.attrelid = $1::int8::oid and a.attnum > 0 and not a.attisdropped order by a.attnum";

/// The rows of `COLUMNS`.
pub fn columns_of(rows: &[tokio_postgres::Row]) -> Vec<Column> {
    rows.iter()
        .map(|r| {
            let elem = r.get::<_, i64>(4) as u32;
            let delim = r.get::<_, String>(5).bytes().next().unwrap_or(b',');
            Column {
                name: r.get(0),
                pk: r.get(1),
                type_oid: r.get::<_, i64>(2) as u32,
                ty: Ty {
                    base: r.get::<_, i64>(3) as u32,
                    elem: (elem != 0).then_some((elem, delim)),
                },
                deterministic: r.get(6),
            }
        })
        .collect()
}

/// A column type as `to_jsonb` sees it: a domain is its base type, an array has an element type.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Ty {
    /// The type, or a domain's base type.
    pub base: u32,
    /// For an array: its element's (base) type and the delimiter between elements.
    pub elem: Option<(u32, u8)>,
}

impl Ty {
    fn plain(oid: u32) -> Ty {
        Ty { base: oid, elem: None }
    }
}

/// A transaction being read: its commit LSN, its xid, and its changes by relation.
type OpenTx = (u64, u32, Vec<(u32, Change)>);

impl Postgres {
    pub fn new(cfg: Config) -> Result<Arc<Self>> {
        let (tls, url) = Tls::from_url(&cfg.database_url)?;
        let mut pg: tokio_postgres::Config = url.parse().context("DATABASE_URL is not a Postgres URL")?;
        pg.ssl_mode(tls.pg_mode());
        // The same text formats as the replication stream, so first loads and changes give the same JSON.
        pg.options("-c DateStyle=ISO -c TimeZone=UTC -c extra_float_digits=1");
        let manager = deadpool_postgres::Manager::new(pg, tls.connector()?);
        let pool = Pool::builder(manager).max_size(cfg.pool_size).build()?;
        Ok(Arc::new(Postgres {
            cfg,
            tls,
            pool,
            system_id: Default::default(),
            types: Default::default(),
            relations: Default::default(),
            layouts: Default::default(),
        }))
    }

    /// The columns of table `oid` and their layout, recording how their values become JSON.
    async fn describe(&self, db: &tokio_postgres::Client, oid: u32) -> Result<(Vec<Column>, u64)> {
        let cols = columns_of(&db.query(COLUMNS, &[&(oid as i64)]).await?);
        let mut known = self.types.write();
        for c in &cols {
            known.insert(c.type_oid, c.ty);
        }
        let mut h = std::collections::hash_map::DefaultHasher::new();
        for c in &cols {
            (&c.name, c.type_oid, c.deterministic).hash(&mut h);
        }
        let layout = h.finish();
        self.layouts.write().insert(oid, layout);
        Ok((cols, layout))
    }

    /// Whether the columns of the tracked table `id` changed, on a relation message of it. The server sends one
    /// before the table's first change in a session and after anything that may have changed the table (an
    /// `alter table`, but also a vacuum): a message that describes other columns than the last one did, or a
    /// table whose catalog says otherwise than when it was described (a collation, which the message doesn't
    /// carry), changed. The table is described again (so its values become JSON by their new types).
    async fn columns_changed(&self, id: u32, r: &Relation) -> bool {
        let now: Vec<(String, u32)> = r.columns.iter().map(|c| (c.name.clone(), c.type_oid)).collect();
        let before = self.relations.write().insert(id, now.clone());
        let differs = before.is_some_and(|b| b != now);
        let known = self.layouts.read().get(&id).copied();
        let described = async { self.describe(&*self.pool.get().await?, id).await };
        match described.await {
            Ok((_, layout)) => differs || known.is_some_and(|k| k != layout),
            Err(e) => {
                tracing::warn!("can't describe relation {id} again ({e:#}); its next request will");
                differs
            }
        }
    }

    async fn stream(self: Arc<Self>, engine: Arc<Engine>) -> Result<()> {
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
                engine.start_at(from - 1, true);
                (from, from)
            }
            Some(lsn) => {
                let confirmed = Lsn::parse(&lsn)?.as_u64();
                engine.start_at(confirmed.saturating_sub(1), false);
                (confirmed.max(engine.head().0 + 1), confirmed)
            }
        };
        let url = url::Url::parse(&cfg.database_url)?;
        let decode = |s: &str| {
            url::form_urlencoded::parse(s.as_bytes())
                .map(|(k, _)| k.into_owned())
                .next()
                .unwrap_or_default()
        };
        let rc = ReplicationConfig::new(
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
        .with_buffer_size(8192)
        .with_tls(self.tls.replication());
        let mut client = ReplicationClient::connect(rc).await?;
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
        loop {
            tokio::select! {
                ev = client.recv() => {
                    let Some(ev) = ev? else { return Ok(()) };
                    match ev {
                        ReplicationEvent::Begin { final_lsn, xid, .. } => tx = Some((final_lsn.as_u64(), xid, vec![])),
                        ReplicationEvent::XLogData { data, .. } => {
                            let Some((lsn, xid, changes)) = tx.as_mut() else { continue };
                            let at = |n: usize| (*lsn, n as u32);
                            // The server sends a relation before its first change in a session; one missing is a
                            // broken stream, which the engine reconnects instead of guessing.
                            let msg = pgoutput::decode(&data, &relations)?;
                            if let Message::Relation(id, r) = msg {
                                if engine.tracks(id) && self.columns_changed(id, &r).await {
                                    // A column was added, dropped, renamed or retyped: the next request tracks
                                    // the table anew, and its shapes load again from here, as after a truncate.
                                    tracing::info!(relation = id, "the columns of a table changed: its shapes load again");
                                    engine.forget(id);
                                    changes.push((id, Change::new(at(changes.len()), *xid, Op::Truncate, None, None)));
                                }
                                relations.insert(id, r);
                                continue;
                            }
                            let rel = |id: &u32| relations.get(id).with_context(|| format!("pgoutput: a change of relation {id} before its description"));
                            let types = self.types.read();
                            match msg {
                                Message::Relation(..) => {}
                                Message::Insert { relation, new } => {
                                    let new = Some(values(rel(&relation)?, new, &types));
                                    changes.push((relation, Change::new(at(changes.len()), *xid, Op::Insert, new, None)));
                                }
                                Message::Update { relation, old, new } => {
                                    let r = rel(&relation)?;
                                    let (new, old) = (Some(values(r, new, &types)), old.map(|o| values(r, o, &types)));
                                    changes.push((relation, Change::new(at(changes.len()), *xid, Op::Update, new, old)));
                                }
                                Message::Delete { relation, old } => {
                                    let old = Some(values(rel(&relation)?, old, &types));
                                    changes.push((relation, Change::new(at(changes.len()), *xid, Op::Delete, None, old)));
                                }
                                Message::Truncate { relations: rels } => {
                                    for r in rels {
                                        changes.push((r, Change::new(at(changes.len()), *xid, Op::Truncate, None, None)));
                                    }
                                }
                                Message::Other => {}
                            }
                        }
                        ReplicationEvent::Commit { end_lsn, .. } => {
                            engine.saw(end_lsn.as_u64());
                            // After a reconnect the server may send again what is already here; `commit` skips it.
                            if let Some((lsn, _, changes)) = tx.take() {
                                engine.commit(lsn, changes, true)?;
                            }
                        }
                        ReplicationEvent::KeepAlive { wal_end, .. } => engine.saw(wal_end.as_u64()),
                        ReplicationEvent::Message { lsn, .. } => engine.saw(lsn.as_u64()),
                        ReplicationEvent::StoppedAt { .. } => return Ok(()),
                    }
                    engine.ready_at(target);
                }
                _ = tick.tick() => {
                    let ack = engine.prune(tx.as_ref().map(|t| t.0));
                    client.update_applied_lsn(Lsn::from_u64(ack));
                }
            }
        }
    }
}

struct Sql(Predicate);

impl Matcher for Sql {
    fn matches(&self, c: &Change, old: bool) -> bool {
        let row = if old { &c.old } else { &c.new };
        row.as_ref().is_some_and(|r| self.0.matches(r))
    }
}

impl Source for Postgres {
    fn prepare(&self) -> BoxFuture<'_, Result<()>> {
        async move {
            let db = self.pool.get().await.context("can't connect to DATABASE_URL")?;
            let wal: String = db.query_one("show wal_level", &[]).await?.get(0);
            if wal != "logical" {
                bail!("shapeline needs wal_level=logical, and this Postgres has {wal}. Set it in postgresql.conf (or start the container with `-c wal_level=logical`) and restart Postgres.");
            }
            let scs: String = db.query_one("show standard_conforming_strings", &[]).await?.get(0);
            if scs != "on" {
                bail!("shapeline needs standard_conforming_strings=on (the default).");
            }
            let keep: String = db.query_one("show max_slot_wal_keep_size", &[]).await?.get(0);
            if keep == "-1" {
                tracing::warn!(
                    "max_slot_wal_keep_size is unlimited: while shapeline is stopped, its slot keeps every WAL file and the \
                     disk can fill up. Consider a limit such as 10GB (clients then load their shapes again after a long outage)."
                );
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
        .boxed()
    }

    fn table_name(&self, name: &str) -> Result<String> {
        qualified_table(name)
    }

    fn install<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Tracked>> {
        async move {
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
            let (cols, layout) = self.describe(&db, oid).await?;
            let columns: Vec<String> = cols.iter().map(|c| c.name.clone()).collect();
            let pk: Vec<String> = cols.iter().filter(|c| c.pk).map(|c| c.name.clone()).collect();
            // Conditions compare by the base type: a domain over integer is an integer. Equality under a
            // nondeterministic collation (case-insensitive, say) is Postgres's to decide: no type for those.
            let types = cols.iter().map(|c| (c.name.clone(), if c.deterministic { c.ty.base } else { 0 })).collect();
            if pk.is_empty() {
                bail!("{name} has no primary key; shapes need one to identify rows");
            }
            Ok(Tracked {
                id: oid,
                name: sql_name,
                schema,
                columns,
                pk,
                types,
                layout,
            })
        }
        .boxed()
    }

    fn run(self: Arc<Self>, engine: Arc<Engine>) -> BoxFuture<'static, Result<()>> {
        self.stream(engine).boxed()
    }

    fn condition(&self, cond: &str, params: &[String]) -> Result<String> {
        inline_params(cond, params)
    }

    fn compile(&self, table: &Tracked, cond: &str) -> Option<Arc<dyn Matcher>> {
        predicate::compile(cond, &table.types).map(|p| Arc::new(Sql(p)) as Arc<dyn Matcher>)
    }

    fn evaluate<'a>(&'a self, table: &'a Tracked, cond: &'a str, changes: &'a [Arc<Change>], _at: Pos) -> BoxFuture<'a, Result<Vec<Evaluated>>> {
        async move {
            let payload: Vec<Value> = changes.iter().enumerate().map(|(i, c)| json!({ "i": i, "new": c.new, "old": c.old })).collect();
            let cond = if cond.is_empty() { "true" } else { cond };
            evaluate_now(
                &self.pool,
                &table.name,
                search_path(&table.schema),
                self.cfg.query_timeout,
                cond,
                Value::Array(payload).to_string(),
            )
            .await
        }
        .boxed()
    }

    fn first_load<'a>(&'a self, engine: &'a Engine, table: &'a Tracked, cond: &'a str, deps: &'a [(Tracked, String)]) -> BoxFuture<'a, Result<Loaded>> {
        async move {
            let head = engine.with_log(table.id, |_, head| (head.0, LAST));
            let (rows, snapshot) = self.select(table, cond, None).await?;
            let ids: Vec<u32> = std::iter::once(table.id).chain(deps.iter().map(|(t, _)| t.id)).collect();
            Ok((rows, consistent(engine, &ids, head, &snapshot), Some(snapshot)))
        }
        .boxed()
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
            if table.pk.is_empty() {
                anyhow::bail!("{} has no primary key", table.name);
            }
            let head = engine.with_log(table.id, |_, head| (head.0, LAST));
            let (rows, snapshot) = self.select(table, cond, Some((after, limit))).await?;
            let next = if rows.len() < limit {
                None
            } else {
                let last = rows
                    .last()
                    .map(|r| table.pk.iter().map(|c| (c.clone(), r.get(c).cloned().unwrap_or(Value::Null))).collect::<Row>());
                last.map(|k| Value::Object(k).to_string())
            };
            Ok(Some(Chunk {
                rows,
                pos: consistent(engine, &[table.id], head, &snapshot),
                next,
            }))
        }
        .boxed()
    }

    fn rows_now<'a>(&'a self, _engine: &'a Engine, table: &'a Tracked, cond: &'a str) -> BoxFuture<'a, Result<Option<Read>>> {
        async move {
            let (rows, snapshot) = self.select(table, cond, None).await?;
            Ok(Some((rows, snapshot)))
        }
        .boxed()
    }

    fn resume_lsn(&self, done: Pos) -> u64 {
        // Transactions are at their commit's LSN, so none is at the next byte: nothing comes twice.
        if done.1 == LAST {
            done.0 + 1
        } else {
            done.0
        }
    }

    fn seen_by(&self, snapshot: &str, change: &Change) -> bool {
        !invisible(snapshot, change.xid)
    }

    fn metrics<'a>(&'a self, engine: &'a Engine, out: &'a mut String) -> BoxFuture<'a, ()> {
        async move {
            let row = async {
                let db = self.pool.get().await?;
                let sql = "select pg_current_wal_lsn()::text, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::float8, \
                           safe_wal_size::float8 from pg_replication_slots where slot_name = $1";
                anyhow::Ok(db.query_opt(sql, &[&self.cfg.slot]).await?)
            };
            let row = match tokio::time::timeout(Duration::from_secs(5), row).await {
                Ok(Ok(Some(r))) => r,
                Ok(Ok(None)) => return,
                Ok(Err(e)) => return tracing::debug!("slot metrics: {e:#}"),
                Err(_) => return tracing::debug!("slot metrics: timed out"),
            };
            use crate::metrics::sample;
            if let Ok(lsn) = Lsn::parse(&row.get::<_, String>(0)) {
                let lag = lsn.as_u64().saturating_sub(engine.seen());
                sample(
                    out,
                    "shapeline_replication_lag_bytes",
                    "gauge",
                    "WAL written by Postgres and not yet received.",
                    lag as f64,
                );
            }
            if let Some(retained) = row.get::<_, Option<f64>>(1) {
                sample(
                    out,
                    "shapeline_slot_retained_wal_bytes",
                    "gauge",
                    "WAL the slot keeps on the Postgres server (about KEEP_SECONDS of writes while shapeline runs).",
                    retained,
                );
            }
            if let Some(safe) = row.get::<_, Option<f64>>(2) {
                sample(
                    out,
                    "shapeline_slot_safe_wal_bytes",
                    "gauge",
                    "WAL that can still be written before the slot is lost (with max_slot_wal_keep_size).",
                    safe,
                );
            }
        }
        .boxed()
    }

    fn system_id(&self) -> String {
        self.system_id.read().clone()
    }
}

impl Postgres {
    /// The rows of `table` that match `cond`, read in one read-only snapshot, and that snapshot. With `part`, only
    /// the first rows in primary key order after the key it gives (a JSON object of the key's columns), up to a
    /// number of them.
    async fn select(&self, table: &Tracked, cond: &str, part: Option<(Option<&str>, usize)>) -> Result<(Vec<Row>, String)> {
        let mut db = self.pool.get().await?;
        let tx = db
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        tx.batch_execute(&session_settings(search_path(&table.schema).as_deref(), self.cfg.query_timeout))
            .await?;
        let snapshot: String = tx.query_one("select pg_current_snapshot()::text", &[]).await?.get(0);
        let mut wh: Vec<String> = vec![];
        if !cond.is_empty() {
            wh.push(format!("({cond})"));
        }
        let mut tail = String::new();
        let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![];
        let key: Vec<String> = table.pk.iter().map(|c| format!("{ROW}.{}", ident(c))).collect();
        if let Some((after, limit)) = &part {
            if let Some(after) = after {
                // The key's values typed as the table's columns, so they compare the way the index orders them.
                let cols: Vec<String> = table.pk.iter().map(|c| format!("k.{}", ident(c))).collect();
                wh.push(format!(
                    "({}) > (select {} from jsonb_populate_record(null::{}, $1::text::jsonb) k)",
                    key.join(", "),
                    cols.join(", "),
                    table.name
                ));
                params.push(after);
            }
            tail = format!(" order by {} limit {limit}", key.join(", "));
        }
        let wh = if wh.is_empty() {
            String::new()
        } else {
            format!(" where {}", wh.join(" and "))
        };
        // The row's alias can't be a column's name: a column `t` would otherwise stand for the row.
        let rows = tx
            .query(&format!("select to_jsonb({ROW})::text from {} {ROW}{wh}{tail}", table.name), &params)
            .await?;
        tx.commit().await?;
        let rows = rows
            .iter()
            .map(|r| serde_json::from_str::<Row>(r.get::<_, &str>(0)).map_err(Into::into))
            .collect::<Result<Vec<Row>>>()?;
        Ok((rows, snapshot))
    }
}

/// The position of the change log that rows read in `snapshot` are consistent with, given the head before the
/// read. A transaction already in the log of one of the tables `ids` but not in the snapshot (it committed while
/// the snapshot was taken) must still reach the client: start before it. Later ones are sent again, which is
/// harmless. The scan can't stop at the first visible one: transactions become visible in proc array order, not
/// commit order.
fn consistent(engine: &Engine, ids: &[u32], head: Pos, snapshot: &str) -> Pos {
    let mut pos = head;
    for &id in ids {
        engine.with_log(id, |log, _| {
            let mut last = u64::MAX;
            for c in &log.changes {
                if c.pos > head {
                    break;
                }
                if c.pos.0 == last {
                    continue;
                }
                last = c.pos.0;
                if invisible(snapshot, c.xid) {
                    pos = pos.min((last - 1, LAST));
                    break;
                }
            }
        });
    }
    pos
}

/// `set local` for a query that runs a shape's condition: its time limit, and the search path when needed.
fn session_settings(path: Option<&str>, timeout: Duration) -> String {
    let mut sql = format!("set local statement_timeout = {};", timeout.as_millis());
    if let Some(path) = path {
        sql += &format!("set local search_path = {path};");
    }
    sql
}

/// The search path for a table outside `public`, so a subquery's unqualified table resolves next to it.
fn search_path(schema: &str) -> Option<String> {
    (schema != "public").then(|| format!("{}, public", ident(schema)))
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

/// Runs a shape's where on each change's old and new row, in Postgres, so it means exactly what the first load
/// meant.
async fn evaluate_now(pool: &Pool, sql_name: &str, path: Option<String>, timeout: Duration, cond: &str, payload: String) -> Result<Vec<Evaluated>> {
    let record = |col: &str| format!("jsonb_populate_record(null::{sql_name}, x.{col})");
    let sql = format!(
        "select x.i,
           (x.new is not null and exists (select 1 from {rn} where {cond})) as new_in,
           (x.old is not null and exists (select 1 from {ro} where {cond})) as old_in,
           case when x.new is not null then (select to_jsonb({ROW}) from {rn} {ROW})::text end as new_row,
           case when x.old is not null then (select to_jsonb({ROW}) from {ro} {ROW})::text end as old_row
         from jsonb_to_recordset($1::text::jsonb) as x(i int, new jsonb, old jsonb) order by x.i",
        rn = record("new"),
        ro = record("old"),
    );
    let mut db = pool.get().await?;
    // Read-only, like a first load: a condition may call functions, and must never write.
    let tx = db.build_transaction().read_only(true).start().await?;
    tx.batch_execute(&session_settings(path.as_deref(), timeout)).await?;
    let rows = tx.query(&sql, &[&payload]).await?;
    tx.commit().await?;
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

/// Values from the WAL as JSON, as `to_jsonb` gives them on a first load (with TimeZone=UTC), so a row looks
/// the same whichever way it reached the client.
fn values(rel: &Relation, row: TextRow, types: &HashMap<u32, Ty>) -> Row {
    let mut out = Map::with_capacity(row.len());
    for (i, v) in row {
        let col = &rel.columns[i];
        let ty = types.get(&col.type_oid).copied().unwrap_or(Ty::plain(col.type_oid));
        out.insert(col.name.clone(), v.map_or(Value::Null, |s| json_of(ty, s)));
    }
    out
}

/// A value of type `ty` in Postgres's text format as `to_jsonb` gives it.
fn json_of(ty: Ty, s: String) -> Value {
    match ty.elem {
        Some((elem, delim)) => array(&s, elem, delim).unwrap_or(Value::String(s)),
        None => typed(ty.base, s),
    }
}

/// An array in Postgres's text format (`{1,2}`, `{{a,"b c"},{NULL,d}}`, `[0:1]={x,y}`) as a JSON array of
/// `elem` values; `None` when it doesn't parse.
fn array(s: &str, elem: u32, delim: u8) -> Option<Value> {
    // Explicit bounds go: to_jsonb drops them too.
    let s = match s.strip_prefix('[') {
        Some(_) => &s[s.find('=')? + 1..],
        None => s,
    };
    let b = s.as_bytes();
    let mut at = 0;
    let v = array_at(b, &mut at, elem, delim)?;
    (at == b.len()).then_some(v)
}

fn array_at(b: &[u8], at: &mut usize, elem: u32, delim: u8) -> Option<Value> {
    if b.get(*at) != Some(&b'{') {
        return None;
    }
    *at += 1;
    let mut items = vec![];
    if b.get(*at) == Some(&b'}') {
        *at += 1;
        return Some(Value::Array(items));
    }
    loop {
        match *b.get(*at)? {
            b'{' => items.push(array_at(b, at, elem, delim)?),
            b'"' => {
                *at += 1;
                let mut v = vec![];
                loop {
                    match *b.get(*at)? {
                        b'"' => break,
                        b'\\' => {
                            *at += 1;
                            v.push(*b.get(*at)?);
                        }
                        c => v.push(c),
                    }
                    *at += 1;
                }
                *at += 1;
                items.push(typed(elem, String::from_utf8(v).ok()?));
            }
            _ => {
                let start = *at;
                while !matches!(b.get(*at), Some(&c) if c == delim || c == b'}') {
                    b.get(*at)?;
                    *at += 1;
                }
                let raw = std::str::from_utf8(&b[start..*at]).ok()?.trim();
                items.push(if raw.eq_ignore_ascii_case("null") {
                    Value::Null
                } else {
                    typed(elem, raw.to_owned())
                });
            }
        }
        match *b.get(*at)? {
            b'}' => {
                *at += 1;
                return Some(Value::Array(items));
            }
            c if c == delim => *at += 1,
            _ => return None,
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arrays_as_to_jsonb_gives_them() {
        let text = |s: &str| array(s, 25, b',');
        assert_eq!(text("{}"), Some(json!([])));
        assert_eq!(text(r#"{a,"b c","d\"e",NULL,"NULL"}"#), Some(json!(["a", "b c", "d\"e", null, "NULL"])));
        assert_eq!(array("{{1,2},{3,4}}", 23, b','), Some(json!([[1, 2], [3, 4]])));
        assert_eq!(array("[0:1]={5,6}", 23, b','), Some(json!([5, 6])));
        assert_eq!(array("{t,f}", 16, b','), Some(json!([true, false])));
        assert_eq!(array("{(0,0),(1,1);(2,2),(3,3)}", 603, b';'), Some(json!(["(0,0),(1,1)", "(2,2),(3,3)"])));
        assert_eq!(text("{a,b"), None);
        assert_eq!(text("not an array"), None);
    }

    #[test]
    fn snapshot_visibility() {
        assert!(!invisible("100:105:", 99));
        assert!(invisible("100:105:", 105));
        assert!(invisible("100:105:102", 102));
        assert!(!invisible("100:105:102", 101));
    }
}
