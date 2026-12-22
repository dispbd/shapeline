//! End-to-end tests against Postgres with `wal_level=logical`. They run when PG_URL is set, e.g.
//! `PG_URL=postgres://postgres:postgres@localhost:5432/postgres cargo test --test postgres`; each test uses a
//! database, a slot and a publication of its own, and starts the service on a port of its own.

use std::time::Duration;

use serde_json::{json, Value};
use tokio_postgres::{Client, NoTls};

mod common;
use common::{titles, Service, Shape};

fn pg_url() -> Option<String> {
    std::env::var("PG_URL").ok()
}

/// The URL of database `db` on the test server.
fn db_url(db: &str) -> String {
    let mut url = url::Url::parse(&pg_url().unwrap()).unwrap();
    url.set_path(db);
    url.to_string()
}

async fn connect(url: &str) -> Client {
    let (client, conn) = tokio_postgres::connect(url, NoTls).await.unwrap();
    tokio::spawn(conn);
    client
}

/// A new database `name` (its slot from an earlier run dropped first), with `setup` run in it.
async fn fresh_db(name: &str, setup: &str) -> Client {
    let admin = connect(&pg_url().unwrap()).await;
    admin
        .execute(
            "select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = $1",
            &[&name],
        )
        .await
        .unwrap();
    admin.batch_execute(&format!("drop database if exists {name} with (force)")).await.unwrap();
    admin.batch_execute(&format!("create database {name}")).await.unwrap();
    let db = connect(&db_url(name)).await;
    db.batch_execute(setup).await.unwrap();
    db
}

async fn start(db: &str, port: u16) -> Service {
    common::start(&db_url(db), port, &[("SLOT", db), ("PUBLICATION", db)]).await
}

#[tokio::test]
async fn changes_reach_clients() {
    if pg_url().is_none() {
        return;
    }
    let db = fresh_db(
        "sl_pg_changes",
        "create table todos (id int primary key, owner text, title text);
         insert into todos values (1, 'ann', 'a'), (2, 'bob', 'b');",
    )
    .await;
    let svc = start("sl_pg_changes", 3301).await;
    let mut ann = Shape::new(&svc, &[("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")]);
    ann.until("first load", |s| s.titles() == titles(&["a"])).await;

    db.batch_execute("insert into todos values (3, 'ann', 'c'), (4, 'bob', 'd')").await.unwrap();
    ann.until("insert", |s| s.titles() == titles(&["a", "c"])).await;
    db.batch_execute("update todos set title = 'c2' where id = 3").await.unwrap();
    ann.until("update", |s| s.titles() == titles(&["a", "c2"])).await;
    // Out of the shape, into it, deleted.
    db.batch_execute("update todos set owner = 'bob' where id = 1; update todos set owner = 'ann' where id = 2")
        .await
        .unwrap();
    ann.until("moves", |s| s.titles() == titles(&["b", "c2"])).await;
    db.batch_execute("delete from todos where id = 3").await.unwrap();
    ann.until("delete", |s| s.titles() == titles(&["b"])).await;
}

#[tokio::test]
async fn values_look_the_same_in_first_loads_and_changes() {
    if pg_url().is_none() {
        return;
    }
    let cols = "n int, b bigint, num numeric, f float8, ok bool, t text, u uuid, j json, jb jsonb, ts timestamp,
        tz timestamptz, d date, iv interval, by bytea, tags text[], ns int[], grid int[][], holes text[], stamps timestamptz[],
        docs jsonb[], pos posint, poss posint[], bounded int[]";
    let values = r#"42, 9007199254740993, 1.50, 0.1, true, 'x', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '{"a": [1, 2]}',
        '{"b": {"c": null}}', '2026-01-02 03:04:05.123', '2026-01-02 03:04:05+03', '2026-01-02', '1 day 02:00', '\x00ff',
        '{a,"b c","d\"e",""}', '{1,2,3}', '{{1,2},{3,4}}', '{NULL,"NULL",x}', '{"2026-01-02 03:04:05+00"}',
        array['{"k": 1}'::jsonb], 7, '{1,2}', '[0:1]={5,6}'"#;
    let db = fresh_db(
        "sl_pg_values",
        &format!(
            "create domain posint as int check (value > 0);
             create table vals (id int primary key, {cols});
             insert into vals values (1, {values});"
        ),
    )
    .await;
    let svc = start("sl_pg_values", 3302).await;
    let mut s = Shape::new(&svc, &[("table", "vals")]);
    s.until("first load", |s| s.rows.len() == 1).await;
    db.batch_execute(&format!("insert into vals values (2, {values})")).await.unwrap();
    s.until("insert", |s| s.rows.len() == 2).await;

    let mut rows: Vec<_> = s.rows.values().cloned().collect();
    rows.sort_by_key(|r| r["id"].as_i64());
    let (mut loaded, mut changed) = (rows[0].clone(), rows[1].clone());
    loaded.remove("id");
    changed.remove("id");
    for (k, v) in &loaded {
        assert_eq!(Some(v), changed.get(k), "{k}: the first load and the change differ");
    }
    assert_eq!(loaded["grid"], json!([[1, 2], [3, 4]]));
    assert_eq!(loaded["holes"], json!([null, "NULL", "x"]));
    assert_eq!(loaded["tags"], json!(["a", "b c", "d\"e", ""]));
    assert_eq!(loaded["pos"], json!(7));
    // A domain over integer compiles to a condition evaluated here, like an integer.
    let mut by_domain = Shape::new(&svc, &[("table", "vals"), ("where", r#""pos" > 5"#)]);
    by_domain.until("first load", |s| s.rows.len() == 2).await;
}

#[tokio::test]
async fn conditions_never_write() {
    if pg_url().is_none() {
        return;
    }
    let db = fresh_db(
        "sl_pg_readonly",
        "create table items (id int primary key);
         insert into items values (1);
         create sequence calls;
         create function bump() returns bool language sql as 'select nextval(''calls'') > 0';",
    )
    .await;
    let svc = start("sl_pg_readonly", 3303).await;
    // The first load reads only id 1, so bump() isn't called; a change makes the service evaluate it.
    let mut s = Shape::new(&svc, &[("table", "items"), ("where", "id < 100 or bump()")]);
    s.until("first load", |s| s.rows.len() == 1).await;
    db.batch_execute("insert into items values (200)").await.unwrap();

    let mut q = s.query.clone();
    q.extend([("offset".into(), s.offset.clone()), ("handle".into(), s.handle.clone().unwrap())]);
    let res = reqwest::Client::new().get(&s.url).query(&q).send().await.unwrap();
    assert_eq!(res.status(), 400, "a condition that writes is refused: {}", res.text().await.unwrap());
    let called: bool = db.query_one("select is_called from calls", &[]).await.unwrap().get(0);
    assert!(!called, "the condition ran in a read-only transaction");
}

#[tokio::test]
async fn rules_that_read_other_tables() {
    if pg_url().is_none() {
        return;
    }
    let db = fresh_db(
        "sl_pg_deps",
        "create table members (id int primary key, list int, uid text);
         create table todos (id int primary key, list int, title text);
         insert into members values (1, 1, 'ann');
         insert into todos values (1, 1, 'a'), (2, 2, 'b');",
    )
    .await;
    let svc = start("sl_pg_deps", 3304).await;
    let deps = r#"[{"table": "members", "where": "\"uid\" = $1", "params": ["ann"]}]"#;
    let rule = r#""list" in (select m."list" from "members" m where m."uid" = $1)"#;
    let mut ann = Shape::new(&svc, &[("table", "todos"), ("where", rule), ("params[1]", "ann"), ("deps", deps)]);
    ann.until("first load", |s| s.titles() == titles(&["a"])).await;
    // A first request after the load starts the shape's log, as a client's live request does.
    ann.poll(false).await;

    // Joining a list sends its todos, with the transaction that joined, so a client can confirm its write.
    let xid: i64 = db
        .query_one("insert into members values (2, 2, 'ann') returning pg_current_xact_id()::text::int8", &[])
        .await
        .unwrap()
        .get(0);
    let mut sent = vec![];
    for _ in 0..40 {
        sent.extend(ann.poll(true).await);
        if ann.titles() == titles(&["a", "b"]) {
            break;
        }
    }
    assert_eq!(ann.titles(), titles(&["a", "b"]), "joined list 2");
    let insert = sent.iter().find(|m| m["value"]["title"] == "b").unwrap();
    assert_eq!(insert["headers"]["txids"], json!([xid]));
    db.batch_execute("delete from members where id = 1").await.unwrap();
    ann.until("left list 1", |s| s.titles() == titles(&["b"])).await;
    // A membership and a todo in one transaction.
    db.batch_execute("begin; insert into members values (3, 3, 'ann'); insert into todos values (4, 3, 'd'); commit")
        .await
        .unwrap();
    ann.until("joined list 3", |s| s.titles() == titles(&["b", "d"])).await;
    // Someone else's membership changes nothing for ann.
    db.batch_execute("insert into members values (4, 1, 'bob'); insert into todos values (3, 2, 'c')")
        .await
        .unwrap();
    ann.until("a todo of list 2", |s| s.titles() == titles(&["b", "c", "d"])).await;
    assert_eq!(ann.refetches, 0, "rows move in and out without loading the shape again");

    // A client that joins later loads what is there now, and follows from there.
    let mut late = Shape::new(&svc, &[("table", "todos"), ("where", rule), ("params[1]", "ann"), ("deps", deps)]);
    late.until("first load", |s| s.titles() == titles(&["b", "c", "d"])).await;
    db.batch_execute("delete from members where id = 2").await.unwrap();
    late.until("left list 2", |s| s.titles() == titles(&["d"])).await;
    ann.until("left list 2 too", |s| s.titles() == titles(&["d"])).await;
}

#[tokio::test]
async fn health_and_errors() {
    if pg_url().is_none() {
        return;
    }
    fresh_db("sl_pg_health", "create table items (id int primary key)").await;
    let svc = start("sl_pg_health", 3305).await;
    let http = reqwest::Client::new();
    let mut status = Value::Null;
    for _ in 0..50 {
        let res = http.get(format!("{}/v1/health", svc.url)).send().await.unwrap();
        status = res.json().await.unwrap();
        if status["status"] == "active" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(status, json!({ "status": "active" }));
    // A request the database refuses is the client's mistake: 400, not something to retry.
    let res = http.get(format!("{}/v1/shape?table=nope&offset=-1", svc.url)).send().await.unwrap();
    assert_eq!(res.status(), 400);
    let res = http
        .get(format!("{}/v1/shape?table=items&where=nosuch%20%3D%201&offset=-1", svc.url))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
}

/// An empty directory for the change log on disk.
fn data_dir(name: &str) -> String {
    let dir = std::env::temp_dir().join(name);
    let _ = std::fs::remove_dir_all(&dir);
    dir.to_string_lossy().into_owned()
}

/// Whether the slot `slot` has been acknowledged past where the WAL is now.
async fn acked_past_now(db: &Client, slot: &str) -> bool {
    let now: String = db.query_one("select pg_current_wal_lsn()::text", &[]).await.unwrap().get(0);
    for _ in 0..50 {
        let r = db
            .query_one(
                "select confirmed_flush_lsn >= $2::text::pg_lsn from pg_replication_slots where slot_name = $1",
                &[&slot, &now],
            )
            .await
            .unwrap();
        if r.get::<_, bool>(0) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

#[tokio::test]
async fn clients_behind_memory_read_from_disk() {
    if pg_url().is_none() {
        return;
    }
    let db = fresh_db(
        "sl_pg_disk",
        "create table todos (id int primary key, owner text, title text);
         insert into todos values (1, 'ann', 'a');",
    )
    .await;
    let dir = data_dir("sl_pg_disk");
    let env = [("SLOT", "sl_pg_disk"), ("PUBLICATION", "sl_pg_disk"), ("DATA_DIR", &dir), ("MAX_CHANGES", "3")];
    let svc = common::start(&db_url("sl_pg_disk"), 3306, &env).await;
    let mut ann = Shape::new(&svc, &[("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")]);
    // A condition only Postgres can evaluate.
    let mut long = Shape::new(&svc, &[("table", "todos"), ("where", "length(title) > 2")]);
    ann.until("first load", |s| s.titles() == titles(&["a"])).await;
    long.until("first load", |s| s.rows.is_empty()).await;

    // Many transactions while the clients are away; memory keeps only the last three.
    for i in 2..40 {
        let owner = if i % 2 == 0 { "ann" } else { "bob" };
        db.execute("insert into todos values ($1, $2, $3)", &[&i, &owner, &format!("t{i:03}")])
            .await
            .unwrap();
    }
    db.batch_execute("update todos set title = 'a-long' where id = 1").await.unwrap();
    // With the changes on disk, the database may forget them right away.
    assert!(acked_past_now(&db, "sl_pg_disk").await, "the slot is acknowledged up to what is written");
    tokio::time::sleep(Duration::from_millis(1500)).await;

    ann.until("catch up from disk", |s| s.rows.len() == 20).await;
    long.until("catch up from disk", |s| s.rows.len() == 39).await;
    assert_eq!((ann.refetches, long.refetches), (0, 0), "clients behind memory carry on from their offset");
    db.batch_execute("insert into todos values (100, 'ann', 'live')").await.unwrap();
    ann.until("live after catching up", |s| s.rows.len() == 21).await;
}

#[tokio::test]
async fn restarts_carry_on_from_disk() {
    if pg_url().is_none() {
        return;
    }
    let db = fresh_db(
        "sl_pg_restart",
        "create table todos (id int primary key, title text);
         insert into todos values (1, 'a');",
    )
    .await;
    let dir = data_dir("sl_pg_restart");
    let env = [
        ("SLOT", "sl_pg_restart"),
        ("PUBLICATION", "sl_pg_restart"),
        ("DATA_DIR", &dir),
        ("MAX_CHANGES", "2"),
    ];
    let svc = common::start(&db_url("sl_pg_restart"), 3307, &env).await;
    let mut s = Shape::new(&svc, &[("table", "todos")]);
    s.until("first load", |s| s.titles() == titles(&["a"])).await;
    // Changes the database forgets before the restart (they are acknowledged), and changes made while it is down.
    for i in 2..12 {
        db.execute("insert into todos values ($1, 'b')", &[&i]).await.unwrap();
    }
    assert!(acked_past_now(&db, "sl_pg_restart").await);
    drop(svc);
    db.batch_execute("insert into todos values (50, 'down'); delete from todos where id = 2")
        .await
        .unwrap();
    let svc = common::start(&db_url("sl_pg_restart"), 3307, &env).await;
    s.url = format!("{}/v1/shape", svc.url);
    s.until("after the restart", |s| s.rows.len() == 11 && s.titles().contains(&"down".to_string()))
        .await;
    assert_eq!(s.refetches, 0, "the client goes on from its offset");

    // A new client of the same shape, and live changes, as usual.
    let mut fresh = Shape::new(&svc, &[("table", "todos")]);
    fresh.until("first load", |f| f.rows.len() == 11).await;
    db.batch_execute("update todos set title = 'a2' where id = 1").await.unwrap();
    s.until("live", |s| s.titles().contains(&"a2".to_string())).await;
}
