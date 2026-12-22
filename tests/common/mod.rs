//! What the end-to-end tests share: the service as a child process, and a client of one shape.

#![allow(dead_code)]

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use serde_json::Value;

pub struct Service {
    child: Child,
    pub url: String,
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A client of one shape, like Electric's: a first load, then live requests.
pub struct Shape {
    http: reqwest::Client,
    pub url: String,
    pub query: Vec<(String, String)>,
    pub handle: Option<String>,
    pub offset: String,
    /// Rows by key, as a client keeps them.
    pub rows: std::collections::BTreeMap<String, serde_json::Map<String, Value>>,
    pub refetches: usize,
    /// Whether the shape was up to date once: only then are requests live (a first load may take several).
    pub up_to_date: bool,
    /// Responses so far.
    pub responses: usize,
}

impl Shape {
    pub fn new(svc: &Service, query: &[(&str, &str)]) -> Shape {
        Shape {
            http: reqwest::Client::new(),
            url: format!("{}/v1/shape", svc.url),
            query: query.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            handle: None,
            offset: "-1".into(),
            rows: Default::default(),
            refetches: 0,
            up_to_date: false,
            responses: 0,
        }
    }

    /// One request; returns the messages.
    pub async fn poll(&mut self, live: bool) -> Vec<Value> {
        let mut q = self.query.clone();
        q.push(("offset".into(), self.offset.clone()));
        if let Some(h) = &self.handle {
            q.push(("handle".into(), h.clone()));
        }
        if live && self.up_to_date {
            q.push(("live".into(), "true".into()));
        }
        let res = self.http.get(&self.url).query(&q).send().await.unwrap();
        let status = res.status();
        let h = res.headers().clone();
        let body: Value = res.json().await.unwrap();
        if status == 409 {
            self.refetches += 1;
            self.up_to_date = false;
            self.handle = None;
            self.offset = "-1".into();
            self.rows.clear();
            return vec![];
        }
        assert!(status.is_success(), "{status}: {body}");
        self.responses += 1;
        if h.contains_key("electric-up-to-date") {
            self.up_to_date = true;
        }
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
    pub async fn until(&mut self, what: &str, f: impl Fn(&Self) -> bool) {
        for _ in 0..40 {
            if f(self) && self.up_to_date {
                return;
            }
            let live = self.up_to_date;
            let _ = tokio::time::timeout(Duration::from_secs(5), self.poll(live)).await;
        }
        panic!("{what}: rows are {:?}", self.rows);
    }

    pub fn titles(&self) -> Vec<String> {
        let mut t: Vec<String> = self.rows.values().filter_map(|r| r.get("title")?.as_str().map(str::to_owned)).collect();
        t.sort();
        t
    }
}

pub fn titles(xs: &[&str]) -> Vec<String> {
    xs.iter().map(|s| s.to_string()).collect()
}

/// Starts the service on `database_url`, with more environment from `extra`, and waits for it to listen.
pub async fn start(database_url: &str, port: u16, extra: &[(&str, &str)]) -> Service {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_shapeline"));
    cmd.env("DATABASE_URL", database_url)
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
