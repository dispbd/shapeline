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
    start_with(db, port, &[]).await
}

async fn start_with(db: &str, port: u16, extra: &[(&str, &str)]) -> Service {
    let mut env = vec![("SLOT", db), ("PUBLICATION", db)];
    env.extend_from_slice(extra);
    common::start(&db_url(db), port, &env).await
}

/// The rows of `todos` whose owner is `owner`, as `id -> title`, read from the database.
async fn titles_in_db(db: &Client, owner: &str) -> Vec<String> {
    let rows = db.query("select title from todos where owner = $1 order by title", &[&owner]).await.unwrap();
    rows.iter().map(|r| r.get::<_, String>(0)).collect()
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

    // Live, so the request waits for the insert to arrive instead of racing it.
    let mut q = s.query.clone();
    q.extend([("offset".into(), s.offset.clone()), ("handle".into(), s.handle.clone().unwrap())]);
    // Until the change is in the log, the answer is "up to date".
    let mut res = None;
    for _ in 0..50 {
        let r = reqwest::Client::new().get(&s.url).query(&q).send().await.unwrap();
        if r.status() != 200 {
            res = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let res = res.expect("the change reaches the service");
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

#[tokio::test]
async fn column_changes_need_no_restart() {
    if pg_url().is_none() {
        return;
    }
    let db = fresh_db(
        "sl_pg_columns",
        "create collation ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
         create table todos (id int primary key, owner text, title text);
         insert into todos values (1, 'ann', 'a'), (2, 'bob', 'b');",
    )
    .await;
    let svc = start("sl_pg_columns", 3311).await;
    let mut all = Shape::new(&svc, &[("table", "todos")]);
    let mut ann = Shape::new(&svc, &[("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")]);
    all.until("first load", |s| s.titles() == titles(&["a", "b"])).await;
    ann.until("first load", |s| s.titles() == titles(&["a"])).await;

    // A new column: clients load again, and its values (an array here) look as in a first load.
    db.batch_execute("alter table todos add column tags text[]; insert into todos values (3, 'ann', 'c', '{x,y}')")
        .await
        .unwrap();
    let tags = |s: &Shape, title: &str| s.rows.values().find(|r| r["title"] == title).and_then(|r| r.get("tags").cloned());
    all.until("new column", |s| {
        s.titles() == titles(&["a", "b", "c"]) && tags(s, "c") == Some(json!(["x", "y"]))
    })
    .await;
    ann.until("new column", |s| s.titles() == titles(&["a", "c"]) && tags(s, "a") == Some(Value::Null))
        .await;
    assert!(all.refetches > 0 && ann.refetches > 0);

    // A new collation, which relation messages don't carry: equality is case-insensitive now, which only
    // Postgres can tell.
    db.batch_execute("alter table todos alter column owner type text collate ci; insert into todos values (4, 'ANN', 'd', null)")
        .await
        .unwrap();
    ann.until("case-insensitive owner", |s| s.titles() == titles(&["a", "c", "d"])).await;
    db.batch_execute("insert into todos values (5, 'Ann', 'e', null)").await.unwrap();
    ann.until("case-insensitive change", |s| s.titles() == titles(&["a", "c", "d", "e"])).await;

    // A dropped column leaves the rows.
    db.batch_execute("alter table todos drop column tags; update todos set title = 'c2' where id = 3")
        .await
        .unwrap();
    all.until("dropped column", |s| {
        s.titles() == titles(&["a", "b", "c2", "d", "e"]) && s.rows.values().all(|r| !r.contains_key("tags"))
    })
    .await;
    // Asking for it is the client's mistake now.
    let res = reqwest::get(format!("{}/v1/shape?table=todos&columns=id,tags&offset=-1", svc.url))
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
}

#[tokio::test]
async fn first_loads_come_in_parts() {
    if pg_url().is_none() {
        return;
    }
    // A key of two columns, so parts start after a row of values compared the way the index orders them.
    let db = fresh_db(
        "sl_pg_chunks",
        "create table todos (list text, n int, owner text, title text, primary key (list, n));
         insert into todos select 'l' || (i % 3), i, case when i % 4 = 0 then 'bob' else 'ann' end, 't' || lpad(i::text, 2, '0')
           from generate_series(1, 20) i;",
    )
    .await;
    let svc = start_with("sl_pg_chunks", 3308, &[("CHUNK_ROWS", "4")]).await;
    let mut ann = Shape::new(&svc, &[("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")]);

    // The first part: 4 rows, not up to date, and an offset that asks for the next part.
    let first = ann.poll(false).await;
    assert_eq!(first.len(), 4, "{first:?}");
    assert!(!ann.up_to_date);
    assert_eq!(ann.offset, "0_1");
    // Asking again for a part (a retry) reads it again.
    let handle = ann.handle.clone();
    let again = ann.poll(false).await;
    assert_eq!(again.len(), 4);
    assert_eq!((ann.offset.as_str(), &ann.handle), ("0_2", &handle));
    ann.offset = "0_1".into();

    // Changes while the parts load: in a part already read, in one not read yet, and one that moves a row
    // between them. The client ends up with the database's rows either way.
    db.batch_execute(
        "update todos set title = 'first' where (list, n) = ('l0', 3);
         delete from todos where (list, n) = ('l2', 20);
         insert into todos values ('l2', 99, 'ann', 'late'), ('l0', 0, 'ann', 'early');
         update todos set owner = 'ann' where (list, n) = ('l1', 4);",
    )
    .await
    .unwrap();
    while !ann.up_to_date {
        ann.poll(false).await;
        assert!(ann.responses < 20, "the parts never end");
    }
    assert_eq!(ann.refetches, 0);
    // Clients that got the same first part from a cache ask for the later parts after ann has finished, each at
    // its own pace: one reading an early part doesn't take the later ones from another.
    let shared = || {
        let mut c = Shape::new(&svc, &[("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")]);
        c.handle = handle.clone();
        c
    };
    let (mut behind, mut ahead) = (shared(), shared());
    behind.offset = "0_1".into();
    behind.poll(false).await;
    ahead.offset = "0_3".into();
    ahead.poll(false).await;
    for c in [&mut behind, &mut ahead] {
        while !c.up_to_date {
            c.poll(false).await;
            assert!(c.responses < 20, "the parts never end");
        }
        assert_eq!(c.refetches, 0);
    }
    // The stream catches up with the changes after the first part.
    let want = titles_in_db(&db, "ann").await;
    ann.until("parts and changes", |s| s.titles() == want).await;
    db.batch_execute("insert into todos values ('l1', 100, 'ann', 'live')").await.unwrap();
    let want = titles_in_db(&db, "ann").await;
    ann.until("live after parts", |s| s.titles() == want).await;

    // A part of a load the service doesn't know (another instance, or one restarted): load again.
    let mut lost = Shape::new(&svc, &[("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")]);
    lost.poll(false).await;
    lost.offset = "0_7".into();
    lost.poll(false).await;
    assert_eq!(lost.refetches, 1);

    // A shape smaller than a part comes in one response.
    let mut bob = Shape::new(&svc, &[("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "bob")]);
    bob.poll(false).await;
    assert!(bob.up_to_date);
    assert_eq!(bob.titles(), titles_in_db(&db, "bob").await);
}

/// A counter or gauge from `/metrics`.
async fn metric(svc: &Service, line: &str) -> f64 {
    let text = reqwest::get(format!("{}/metrics", svc.url)).await.unwrap().text().await.unwrap();
    text.lines()
        .find_map(|l| l.strip_prefix(line)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("{line:?} not in\n{text}"))
}

#[tokio::test]
async fn clients_of_a_shape_share_a_first_load() {
    if pg_url().is_none() {
        return;
    }
    let db = fresh_db(
        "sl_pg_shared",
        "create table todos (id int primary key, owner text, title text);
         insert into todos select i, 'ann', 't' || lpad(i::text, 2, '0') from generate_series(1, 10) i;",
    )
    .await;
    let svc = start_with("sl_pg_shared", 3312, &[("CHUNK_ROWS", "4")]).await;
    let query = [("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")];
    let from_db = r#"shapeline_first_load_parts_total{from="database"}"#;
    let from_memory = r#"shapeline_first_load_parts_total{from="memory"}"#;

    // The first client reads the three parts from the database.
    let mut a = Shape::new(&svc, &query);
    while !a.up_to_date {
        a.poll(false).await;
        assert!(a.responses < 10, "the parts never end");
    }
    assert_eq!((metric(&svc, from_db).await, metric(&svc, from_memory).await), (3.0, 0.0));

    // The rows change; the next client gets the same parts from memory, with the same handle, and the changes
    // since from the shape's log.
    db.batch_execute(
        "update todos set title = 'changed' where id = 2;
         insert into todos values (11, 'ann', 'new');
         delete from todos where id = 9;",
    )
    .await
    .unwrap();
    let mut b = Shape::new(&svc, &query);
    b.poll(false).await;
    assert_eq!(b.handle, a.handle);
    assert!(b.titles().contains(&"t02".to_owned()), "part 0 as it was read: {:?}", b.titles());
    while !b.up_to_date {
        b.poll(false).await;
        assert!(b.responses < 10, "the parts never end");
    }
    assert_eq!((metric(&svc, from_db).await, metric(&svc, from_memory).await), (3.0, 3.0));
    assert_eq!(metric(&svc, "shapeline_first_loads_shared_total").await, 1.0);
    assert!(metric(&svc, "shapeline_first_load_kept_bytes").await > 0.0);
    let want = titles_in_db(&db, "ann").await;
    for c in [&mut a, &mut b] {
        c.until("the changes after the shared load", |s| s.titles() == want).await;
        assert_eq!(c.refetches, 0);
    }

    // A truncate makes the shape's clients load again: they don't join the load from before it.
    db.batch_execute("truncate todos; insert into todos values (1, 'ann', 'after')").await.unwrap();
    a.until("load again after a truncate", |s| s.titles() == ["after"]).await;
    assert_eq!(a.refetches, 1);
    assert_ne!(a.handle, b.handle);
    b.until("load again after a truncate", |s| s.titles() == ["after"]).await;
    assert_eq!(b.refetches, 1);
}

#[tokio::test]
async fn first_loads_without_kept_parts() {
    if pg_url().is_none() {
        return;
    }
    fresh_db(
        "sl_pg_unshared",
        "create table todos (id int primary key, owner text, title text);
         insert into todos select i, 'ann', 't' || i from generate_series(1, 10) i;",
    )
    .await;
    let svc = start_with("sl_pg_unshared", 3313, &[("CHUNK_ROWS", "4"), ("SNAPSHOT_MAX_MB", "0")]).await;
    let query = [("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")];
    let (mut a, mut b) = (Shape::new(&svc, &query), Shape::new(&svc, &query));
    for c in [&mut a, &mut b] {
        while !c.up_to_date {
            c.poll(false).await;
            assert!(c.responses < 10, "the parts never end");
        }
        assert_eq!(c.rows.len(), 10);
    }
    assert_ne!(a.handle, b.handle);
    assert_eq!(metric(&svc, r#"shapeline_first_load_parts_total{from="database"}"#).await, 6.0);
    assert_eq!(metric(&svc, "shapeline_first_load_kept_bytes").await, 0.0);
}

#[tokio::test]
async fn offset_now_skips_the_rows() {
    if pg_url().is_none() {
        return;
    }
    let db = fresh_db(
        "sl_pg_now",
        "create table todos (id int primary key, owner text, title text);
         insert into todos values (1, 'ann', 'a'), (2, 'ann', 'b');",
    )
    .await;
    let svc = start("sl_pg_now", 3309).await;
    let mut ann = Shape::new(&svc, &[("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")]);
    ann.offset = "now".into();
    let msgs = ann.poll(false).await;
    assert_eq!(msgs, vec![json!({ "headers": { "control": "up-to-date" } })]);
    assert!(ann.up_to_date && ann.handle.is_some());
    assert!(ann.offset.contains('_') && ann.offset != "now");
    db.batch_execute("insert into todos values (3, 'ann', 'c'); update todos set title = 'b2' where id = 2")
        .await
        .unwrap();
    // Only what changed after it: the new row, and the update of a row the client never got.
    ann.until("changes after now", |s| s.titles() == titles(&["b2", "c"])).await;

    // With the handle of a shape the client follows, it keeps the handle.
    let handle = ann.handle.clone();
    ann.offset = "now".into();
    ann.poll(false).await;
    assert_eq!(ann.handle, handle);
}

/// Reads server-sent events from a response until `done` holds for the messages so far, for at most 10 s.
async fn read_events(res: &mut reqwest::Response, done: impl Fn(&[Value]) -> bool) -> Vec<Value> {
    let mut buf = String::new();
    let mut msgs = vec![];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !done(&msgs) {
        let chunk = tokio::time::timeout_at(deadline, res.chunk())
            .await
            .expect("events in time")
            .unwrap()
            .expect("open");
        buf.push_str(std::str::from_utf8(&chunk).unwrap());
        while let Some(i) = buf.find("\n\n") {
            let event: String = buf.drain(..i + 2).collect();
            for line in event.lines() {
                if let Some(data) = line.strip_prefix("data: ") {
                    msgs.push(serde_json::from_str(data).unwrap());
                }
            }
        }
    }
    msgs
}

fn ops(msgs: &[Value]) -> Vec<String> {
    msgs.iter()
        .map(|m| match m["headers"]["operation"].as_str() {
            Some(op) => format!("{op} {}", m["value"]["title"].as_str().unwrap_or("")),
            None => m["headers"]["control"].as_str().unwrap_or("").to_owned(),
        })
        .collect()
}

#[tokio::test]
async fn live_changes_as_server_sent_events() {
    if pg_url().is_none() {
        return;
    }
    let db = fresh_db(
        "sl_pg_sse",
        "create table todos (id int primary key, owner text, title text);
         insert into todos values (1, 'ann', 'a');",
    )
    .await;
    let svc = start_with("sl_pg_sse", 3310, &[("SSE_TIMEOUT_MS", "3000")]).await;
    let mut ann = Shape::new(&svc, &[("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")]);
    ann.until("first load", |s| s.titles() == titles(&["a"])).await;

    let http = reqwest::Client::new();
    let sse = |offset: String, handle: String| {
        let mut q: Vec<(String, String)> = ann.query.clone();
        q.extend([
            ("offset".into(), offset),
            ("handle".into(), handle),
            ("live".into(), "true".into()),
            ("live_sse".into(), "true".into()),
        ]);
        http.get(&ann.url).query(&q).send()
    };
    let handle = ann.handle.clone().unwrap();
    let mut res = sse(ann.offset.clone(), handle.clone()).await.unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["content-type"], "text/event-stream");
    assert!(res.headers().contains_key("electric-cursor"));
    // Up to date at once, then each batch of changes, each ending with up-to-date.
    let msgs = read_events(&mut res, |m| !m.is_empty()).await;
    assert_eq!(ops(&msgs), ["up-to-date"]);
    db.batch_execute("insert into todos values (2, 'ann', 'b'), (3, 'bob', 'x')").await.unwrap();
    let msgs = read_events(&mut res, |m| m.last().is_some_and(|l| l["headers"]["control"] == "up-to-date")).await;
    assert_eq!(ops(&msgs), ["insert b", "up-to-date"]);
    assert!(msgs[0]["headers"]["txids"].is_array());
    let lsn = msgs[1]["headers"]["global_last_seen_lsn"].as_str().expect("global_last_seen_lsn").to_owned();

    // The response ends after SSE_TIMEOUT_MS; the client resumes from `<global_last_seen_lsn>_0` and gets only
    // what came after.
    let end = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(c) = res.chunk().await.unwrap() {
            assert!(c.starts_with(b":"), "only keep-alives: {c:?}");
        }
    });
    end.await.expect("the response ends");
    db.batch_execute("update todos set title = 'b2' where id = 2").await.unwrap();
    let mut res = sse(format!("{lsn}_0"), handle.clone()).await.unwrap();
    let msgs = read_events(&mut res, |m| m.iter().any(|x| x["headers"]["operation"].is_string())).await;
    let msgs = if msgs.last().is_some_and(|l| l["headers"]["control"] == "up-to-date") {
        msgs
    } else {
        let mut all = msgs;
        all.extend(read_events(&mut res, |m| m.last().is_some_and(|l| l["headers"]["control"] == "up-to-date")).await);
        all
    };
    assert_eq!(ops(&msgs), ["update b2", "up-to-date"]);

    // A client whose shape must be loaded again gets the 409 when it connects.
    let res = sse(format!("{lsn}_0"), "r-0-0".into()).await.unwrap();
    assert_eq!(res.status(), 409);
}

#[tokio::test]
async fn secret_cors_and_metrics() {
    if pg_url().is_none() {
        return;
    }
    fresh_db("sl_pg_access", "create table items (id int primary key); insert into items values (1)").await;
    let url = db_url("sl_pg_access");
    let extra = [
        ("SLOT", "sl_pg_access"),
        ("PUBLICATION", "sl_pg_access"),
        ("SECRET", "s3cret"),
        ("CORS_ORIGINS", "https://app.example.com"),
    ];
    let svc = common::start(&url, 3306, &extra).await;
    let http = reqwest::Client::new();
    let shape = format!("{}/v1/shape?table=items&offset=-1", svc.url);
    assert_eq!(http.get(&shape).send().await.unwrap().status(), 401);
    assert_eq!(http.get(format!("{shape}&secret=wrong")).send().await.unwrap().status(), 401);
    assert_eq!(http.get(format!("{shape}&secret=s3cret")).send().await.unwrap().status(), 200);
    let res = http
        .get(&shape)
        .bearer_auth("s3cret")
        .header("origin", "https://app.example.com")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["access-control-allow-origin"], "https://app.example.com");
    assert!(res.headers()["access-control-expose-headers"].to_str().unwrap().contains("electric-offset"));
    // Another origin can't read the answer.
    let res = http
        .get(&shape)
        .bearer_auth("s3cret")
        .header("origin", "https://evil.example.com")
        .send()
        .await
        .unwrap();
    assert!(!res.headers().contains_key("access-control-allow-origin"));
    // A browser's preflight for the Authorization header.
    let res = http
        .request(reqwest::Method::OPTIONS, &shape)
        .header("origin", "https://app.example.com")
        .header("access-control-request-method", "GET")
        .header("access-control-request-headers", "authorization")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);
    assert_eq!(res.headers()["access-control-allow-headers"], "authorization");
    // Probes need no secret; metrics do.
    assert_eq!(http.get(format!("{}/v1/health", svc.url)).send().await.unwrap().status(), 200);
    assert_eq!(http.get(format!("{}/metrics", svc.url)).send().await.unwrap().status(), 401);
    let metrics = http
        .get(format!("{}/metrics", svc.url))
        .bearer_auth("s3cret")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for line in [
        "shapeline_ready 1",
        "shapeline_tables 1",
        "shapeline_requests_total{kind=\"first_load\",status=\"200\"} 3",
        "shapeline_first_load_duration_seconds_count 3",
        "shapeline_slot_retained_wal_bytes ",
        "shapeline_replication_lag_bytes ",
    ] {
        assert!(metrics.contains(line), "{line:?} not in\n{metrics}");
    }
    drop(svc);

    // Without CORS_ORIGINS, no CORS headers at all.
    let svc = common::start(&url, 3306, &extra[..2]).await;
    let res = http.get(&shape).header("origin", "https://app.example.com").send().await.unwrap();
    assert_eq!(res.status(), 200);
    assert!(!res.headers().contains_key("access-control-allow-origin"));
    drop(svc);
}

#[tokio::test]
async fn tls_by_sslmode() {
    if pg_url().is_none() {
        return;
    }
    let db = fresh_db("sl_pg_tls", "create table items (id int primary key); insert into items values (1)").await;
    let ssl: String = db.query_one("show ssl", &[]).await.unwrap().get(0);
    if ssl != "on" {
        eprintln!("tls_by_sslmode: skipped, the test server has ssl=off");
        return;
    }
    let with = |q: &str| format!("{}?{q}", db_url("sl_pg_tls"));
    let extra = [("SLOT", "sl_pg_tls"), ("PUBLICATION", "sl_pg_tls")];
    // Encrypted without a trusted CA, like a managed Postgres URL with sslmode=require.
    let svc = common::start(&with("sslmode=require"), 3307, &extra).await;
    let mut items = Shape::new(&svc, &[("table", "items")]);
    items.poll(false).await;
    db.execute("insert into items values (2)", &[]).await.unwrap();
    items.until("the insert arrived", |s| s.rows.len() == 2).await;
    // Both connections, the queries' and the replication stream's, use TLS.
    let plain: i64 = db
        .query_one(
            "select count(*) from pg_stat_activity a join pg_stat_ssl s using (pid)
             where a.datname = 'sl_pg_tls' and a.pid <> pg_backend_pid() and not s.ssl",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let streams: i64 = db
        .query_one(
            "select count(*) from pg_stat_activity a join pg_stat_ssl s using (pid)
             where a.datname = 'sl_pg_tls' and a.backend_type = 'walsender' and s.ssl",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!((plain, streams), (0, 1), "connections without TLS, TLS replication streams");
    drop(svc);
    // verify-full refuses a certificate the system's CAs didn't sign (the test server's is self-signed), and a
    // missing CA file, at start.
    let fails = |q: &str| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_shapeline"))
            .env("DATABASE_URL", with(q))
            .env("PORT", "3307")
            .output()
            .unwrap();
        assert!(!out.status.success(), "{q}");
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    assert!(fails("sslmode=verify-full").contains("TLS handshake"));
    assert!(fails("sslmode=verify-full&sslrootcert=/nonexistent/ca.pem").contains("sslrootcert=/nonexistent/ca.pem in DATABASE_URL: no such file"));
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
    let svc = common::start(&db_url("sl_pg_disk"), 3320, &env).await;
    let mut ann = Shape::new(&svc, &[("table", "todos"), ("where", r#""owner" = $1"#), ("params[1]", "ann")]);
    // A condition only Postgres can evaluate.
    let mut long = Shape::new(&svc, &[("table", "todos"), ("where", "length(title) > 2")]);
    ann.until("first load", |s| s.titles() == titles(&["a"])).await;
    long.until("first load", |s| s.rows.is_empty()).await;
    let (sse_offset, sse_handle) = (ann.offset.clone(), ann.handle.clone().unwrap());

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

    // An SSE client from the same offset gets the old changes as events, then goes live.
    let mut q = ann.query.clone();
    q.extend([
        ("offset".into(), sse_offset),
        ("handle".into(), sse_handle),
        ("live".into(), "true".into()),
        ("live_sse".into(), "true".into()),
    ]);
    let mut res = reqwest::Client::new().get(&ann.url).query(&q).send().await.unwrap();
    assert_eq!(res.status(), 200);
    let msgs = read_events(&mut res, |m| m.last().is_some_and(|l| l["headers"]["control"] == "up-to-date")).await;
    let ops = ops(&msgs);
    assert_eq!(ops.iter().filter(|o| o.starts_with("insert")).count(), 19, "{ops:?}");
    assert!(ops.contains(&"update a-long".to_string()), "{ops:?}");
    drop(res);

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
    let svc = common::start(&db_url("sl_pg_restart"), 3321, &env).await;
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
    let svc = common::start(&db_url("sl_pg_restart"), 3321, &env).await;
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
