//! End-to-end tests against a MongoDB replica set. They run when MONGO_URL is set, e.g.
//! `MONGO_URL=mongodb://localhost:27017/?directConnection=true cargo test --test mongo`; each test uses a
//! database of its own and starts the service on a port of its own.

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use mongodb::bson::{doc, Document};
use mongodb::{Client, Database};
use serde_json::Value;

struct Service {
    child: Child,
    url: String,
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn mongo_url() -> Option<String> {
    std::env::var("MONGO_URL").ok()
}

/// The URL of database `db` on the test server.
fn db_url(db: &str) -> String {
    let base = mongo_url().unwrap();
    let (head, query) = base.split_once('?').map(|(h, q)| (h, format!("?{q}"))).unwrap_or((&base, String::new()));
    format!("{}/{db}{query}", head.trim_end_matches('/'))
}

async fn start(db: &str, port: u16, extra: &[(&str, &str)]) -> Service {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_shapeline"));
    cmd.env("DATABASE_URL", db_url(db))
        .env("PORT", port.to_string())
        .env("RUST_LOG", std::env::var("TEST_LOG").unwrap_or("warn".into()))
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    for (k, v) in extra {
        cmd.env(k, v);
    }
    let child = cmd.spawn().expect("start shapeline");
    let url = format!("http://127.0.0.1:{port}");
    for _ in 0..100 {
        if reqwest::get(format!("{url}/health")).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Service { child, url }
}

async fn fresh_db(name: &str, collections: &[&str]) -> Database {
    let client = Client::with_uri_str(mongo_url().unwrap()).await.unwrap();
    let db = client.database(name);
    db.drop().await.unwrap();
    for c in collections {
        db.create_collection(*c).await.unwrap();
    }
    db
}

/// A client of one shape, like Electric's: a first load, then live requests.
struct Shape {
    http: reqwest::Client,
    url: String,
    query: Vec<(String, String)>,
    handle: Option<String>,
    offset: String,
    /// Rows by key, as a client keeps them.
    rows: std::collections::BTreeMap<String, serde_json::Map<String, Value>>,
    refetches: usize,
}

impl Shape {
    fn new(svc: &Service, query: &[(&str, &str)]) -> Shape {
        Shape {
            http: reqwest::Client::new(),
            url: format!("{}/v1/shape", svc.url),
            query: query.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            handle: None,
            offset: "-1".into(),
            rows: Default::default(),
            refetches: 0,
        }
    }

    /// One request; returns the messages.
    async fn poll(&mut self, live: bool) -> Vec<Value> {
        let mut q = self.query.clone();
        q.push(("offset".into(), self.offset.clone()));
        if let Some(h) = &self.handle {
            q.push(("handle".into(), h.clone()));
        }
        if live && self.offset != "-1" {
            q.push(("live".into(), "true".into()));
        }
        let res = self.http.get(&self.url).query(&q).send().await.unwrap();
        let status = res.status();
        let h = res.headers().clone();
        let body: Value = res.json().await.unwrap();
        if status == 409 {
            self.refetches += 1;
            self.handle = None;
            self.offset = "-1".into();
            self.rows.clear();
            return vec![];
        }
        assert!(status.is_success(), "{status}: {body}");
        if let Some(v) = h.get("electric-handle") {
            self.handle = Some(v.to_str().unwrap().to_owned());
        }
        if let Some(v) = h.get("electric-offset") {
            self.offset = v.to_str().unwrap().to_owned();
        }
        let msgs = body.as_array().unwrap().clone();
        for m in &msgs {
            let (Some(key), Some(op)) = (m["key"].as_str(), m["headers"]["operation"].as_str()) else {
                continue;
            };
            let value = m["value"].as_object().cloned().unwrap_or_default();
            match op {
                "insert" => {
                    self.rows.insert(key.to_owned(), value);
                }
                "update" => {
                    let row = self.rows.entry(key.to_owned()).or_default();
                    row.extend(value);
                }
                "delete" => {
                    self.rows.remove(key);
                }
                _ => {}
            }
        }
        msgs
    }

    /// Polls until `f` holds for the rows, for at most 10 s.
    async fn until(&mut self, what: &str, f: impl Fn(&Self) -> bool) {
        for _ in 0..40 {
            if f(self) && self.offset != "-1" {
                return;
            }
            let live = self.offset != "-1";
            let _ = tokio::time::timeout(Duration::from_secs(5), self.poll(live)).await;
        }
        panic!("{what}: rows are {:?}", self.rows);
    }

    fn titles(&self) -> Vec<String> {
        let mut t: Vec<String> = self.rows.values().filter_map(|r| r.get("title")?.as_str().map(str::to_owned)).collect();
        t.sort();
        t
    }
}

fn titles(xs: &[&str]) -> Vec<String> {
    xs.iter().map(|s| s.to_string()).collect()
}

#[tokio::test]
async fn changes_reach_clients() {
    if mongo_url().is_none() {
        return;
    }
    let db = fresh_db("sl_changes", &["todos"]).await;
    let todos = db.collection::<Document>("todos");
    todos
        .insert_many([doc! { "_id": 1, "owner": "ann", "title": "a" }, doc! { "_id": 2, "owner": "bob", "title": "b" }])
        .await
        .unwrap();
    let svc = start("sl_changes", 3201, &[]).await;
    let mut ann = Shape::new(&svc, &[("table", "todos"), ("where", r#"{"owner": "$1"}"#), ("params[1]", "ann")]);
    ann.until("first load", |s| s.titles() == titles(&["a"])).await;

    todos.insert_one(doc! { "_id": 3, "owner": "ann", "title": "c", "tags": ["x"] }).await.unwrap();
    todos.insert_one(doc! { "_id": 4, "owner": "bob", "title": "d" }).await.unwrap();
    ann.until("insert", |s| s.titles() == titles(&["a", "c"])).await;

    // An update sends the fields it changed; the client merges them.
    todos
        .update_one(doc! { "_id": 3 }, doc! { "$set": { "title": "c2", "sub.x": 1 }, "$push": { "tags": "y" } })
        .await
        .unwrap();
    ann.until("update", |s| s.titles() == titles(&["a", "c2"])).await;
    let row = ann.rows.values().find(|r| r["title"] == "c2").unwrap();
    assert_eq!(row["tags"], serde_json::json!(["x", "y"]));
    assert_eq!(row["sub"], serde_json::json!({ "x": 1 }));

    // Out of the shape, into it, deleted.
    todos.update_one(doc! { "_id": 1 }, doc! { "$set": { "owner": "bob" } }).await.unwrap();
    todos.update_one(doc! { "_id": 2 }, doc! { "$set": { "owner": "ann" } }).await.unwrap();
    ann.until("moves", |s| s.titles() == titles(&["b", "c2"])).await;
    todos.delete_one(doc! { "_id": 3 }).await.unwrap();
    ann.until("delete", |s| s.titles() == titles(&["b"])).await;

    // A transaction arrives whole.
    let client = Client::with_uri_str(mongo_url().unwrap()).await.unwrap();
    let mut session = client.start_session().await.unwrap();
    session.start_transaction().await.unwrap();
    let t = client.database("sl_changes").collection::<Document>("todos");
    t.insert_one(doc! { "_id": 10, "owner": "ann", "title": "t1" })
        .session(&mut session)
        .await
        .unwrap();
    t.insert_one(doc! { "_id": 11, "owner": "ann", "title": "t2" })
        .session(&mut session)
        .await
        .unwrap();
    session.commit_transaction().await.unwrap();
    ann.until("transaction", |s| s.titles() == titles(&["b", "t1", "t2"])).await;
    assert_eq!(ann.refetches, 0);
}

#[tokio::test]
async fn filters_mongodb_evaluates() {
    if mongo_url().is_none() {
        return;
    }
    let db = fresh_db("sl_fallback", &["todos"]).await;
    let todos = db.collection::<Document>("todos");
    let svc = start("sl_fallback", 3202, &[]).await;
    // $regex isn't evaluated here: MongoDB evaluates each change's document with $documents.
    let mut s = Shape::new(&svc, &[("table", "todos"), ("where", r#"{"title": {"$regex": "^urgent"}}"#)]);
    s.until("first load", |s| s.rows.is_empty()).await;
    todos
        .insert_many([doc! { "_id": 1, "title": "urgent: x" }, doc! { "_id": 2, "title": "later" }])
        .await
        .unwrap();
    s.until("regex insert", |s| s.titles() == titles(&["urgent: x"])).await;
    todos.update_one(doc! { "_id": 1 }, doc! { "$set": { "title": "done" } }).await.unwrap();
    s.until("regex move out", |s| s.rows.is_empty()).await;
}

async fn subquery_rule(db_name: &str, port: u16, strategy: &str) -> usize {
    let db = fresh_db(db_name, &["todos", "members"]).await;
    let (todos, members) = (db.collection::<Document>("todos"), db.collection::<Document>("members"));
    members
        .insert_many([doc! { "_id": 1, "user": "ann", "list": 1 }, doc! { "_id": 2, "user": "bob", "list": 2 }])
        .await
        .unwrap();
    todos
        .insert_many([
            doc! { "_id": 1, "list": 1, "title": "a" },
            doc! { "_id": 2, "list": 2, "title": "b" },
            doc! { "_id": 3, "list": 2, "title": "c" },
        ])
        .await
        .unwrap();
    let svc = start(db_name, port, &[("SUBQUERIES", strategy)]).await;
    let rule = r#"{"list": {"$inSelect": {"from": "members", "select": "list", "where": {"user": "$1"}}}}"#;
    let mut ann = Shape::new(&svc, &[("table", "todos"), ("where", rule), ("params[1]", "ann")]);
    ann.until("first load", |s| s.titles() == titles(&["a"])).await;

    todos.insert_one(doc! { "_id": 4, "list": 1, "title": "d" }).await.unwrap();
    todos.insert_one(doc! { "_id": 5, "list": 2, "title": "e" }).await.unwrap();
    ann.until("insert", |s| s.titles() == titles(&["a", "d"])).await;

    // Ann joins list 2: its todos move in.
    members.insert_one(doc! { "_id": 3, "user": "ann", "list": 2 }).await.unwrap();
    ann.until("move in", |s| s.titles() == titles(&["a", "b", "c", "d", "e"])).await;
    todos.insert_one(doc! { "_id": 6, "list": 2, "title": "f" }).await.unwrap();
    ann.until("insert after move in", |s| s.titles().len() == 6).await;

    // Leaves list 1: its todos move out.
    members.delete_one(doc! { "_id": 1 }).await.unwrap();
    ann.until("move out", |s| s.titles() == titles(&["b", "c", "e", "f"])).await;
    // Bob's membership changes nothing for ann.
    members.update_one(doc! { "_id": 2 }, doc! { "$set": { "list": 1 } }).await.unwrap();
    todos.update_one(doc! { "_id": 2 }, doc! { "$set": { "title": "b2" } }).await.unwrap();
    ann.until("update", |s| s.titles() == titles(&["b2", "c", "e", "f"])).await;
    ann.refetches
}

#[tokio::test]
async fn subqueries_by_index() {
    if mongo_url().is_none() {
        return;
    }
    let refetches = subquery_rule("sl_index", 3203, "index").await;
    assert_eq!(refetches, 0, "the index moves rows instead of reloading the shape");
}

#[tokio::test]
async fn subqueries_by_lookup() {
    if mongo_url().is_none() {
        return;
    }
    let refetches = subquery_rule("sl_lookup", 3204, "lookup").await;
    assert!(refetches >= 2, "membership changes make clients load again");
}

#[tokio::test]
async fn resumes_after_restart() {
    if mongo_url().is_none() {
        return;
    }
    let db = fresh_db("sl_restart", &["todos"]).await;
    let todos = db.collection::<Document>("todos");
    let svc = start("sl_restart", 3205, &[]).await;
    let mut s = Shape::new(&svc, &[("table", "todos")]);
    s.until("first load", |s| s.rows.is_empty()).await;
    todos.insert_one(doc! { "_id": 1, "title": "a" }).await.unwrap();
    s.until("insert", |s| s.titles() == titles(&["a"])).await;
    // Saved within a second.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    drop(svc);
    todos.insert_one(doc! { "_id": 2, "title": "b" }).await.unwrap();
    let svc = start("sl_restart", 3205, &[]).await;
    s.url = format!("{}/v1/shape", svc.url);
    s.until("insert while down", |s| s.titles() == titles(&["a", "b"])).await;
    assert_eq!(s.refetches, 0, "the client goes on from its offset");
}
