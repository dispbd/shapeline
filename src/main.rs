//! shapeline: a sync service that speaks Electric's shape protocol, over Postgres or MongoDB.

mod disk;
mod engine;
mod mongo;
mod pgoutput;
mod postgres;
mod predicate;
mod route;
mod shape;
mod source;
mod sql;

use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::http::{header, HeaderValue, Method};
use axum::routing::get;
use axum::serve::ListenerExt;
use axum::Router;
use tracing::info;

#[derive(Clone, Debug)]
pub struct Config {
    pub database_url: String,
    pub port: u16,
    pub slot: String,
    pub publication: String,
    /// Create the publication, add tables and set REPLICA IDENTITY FULL as tables are asked for.
    pub install: bool,
    /// Changes are kept this long; a client further behind loads its shape again.
    pub keep: Duration,
    /// At most this many changes per table are kept.
    pub max_changes: usize,
    /// How long a live request waits for a change before it answers "still up to date".
    pub long_poll: Duration,
    /// When set, every request must carry `secret=<this>`.
    pub secret: Option<String>,
    pub pool_size: usize,
    /// The longest a query that runs a shape's condition (a first load, an evaluation) may take.
    pub query_timeout: Duration,
    /// MongoDB: how rules with `$inSelect` follow the collections they read: `index` (in the service) or
    /// `lookup` (MongoDB's `$lookup` on each batch, and a reload when a row they read changes).
    pub subqueries: String,
    /// Where the change log on disk lives; memory only when unset.
    pub data_dir: Option<std::path::PathBuf>,
    /// Changes are kept on disk this long, and at most this many bytes of them.
    pub disk_keep: Duration,
    pub disk_max_bytes: u64,
}

/// Like Electric's: `active` once the stream has caught up and while it is up, else 503 with why.
async fn health(axum::extract::State(s): axum::extract::State<std::sync::Arc<shape::Shapes>>) -> axum::response::Response {
    use axum::response::IntoResponse;
    let status = if !*s.engine.ready.borrow() {
        "starting"
    } else if s.engine.failing() {
        "waiting"
    } else {
        "active"
    };
    let code = if status == "active" {
        axum::http::StatusCode::OK
    } else {
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    };
    (code, [(header::CONTENT_TYPE, "application/json")], format!(r#"{{"status":"{status}"}}"#)).into_response()
}

/// Ctrl+C, or SIGTERM from Docker or Kubernetes (as PID 1 in a container, nothing else would stop the process).
async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("a SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await.ok();
    info!("shutting down");
    // Live requests wait up to LONG_POLL_MS; clients reconnect anyway, so don't outwait Docker's 10 s grace.
    tokio::spawn(async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        std::process::exit(0);
    });
}

fn env<T: FromStr>(name: &str, default: T) -> Result<T> {
    match std::env::var(name) {
        Ok(v) => v.parse().ok().with_context(|| format!("{name}={v:?} is not valid")),
        Err(_) => Ok(default),
    }
}

impl Config {
    fn from_env() -> Result<Config> {
        let name_ok = |s: &str| !s.is_empty() && s.len() <= 63 && s.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_');
        let cfg = Config {
            database_url: std::env::var("DATABASE_URL")
                .context("set DATABASE_URL, e.g. postgres://postgres:postgres@localhost:5432/app or mongodb://localhost:27017/app")?,
            port: env("PORT", 3100)?,
            slot: env("SLOT", "shapeline".to_string())?,
            publication: env("PUBLICATION", "shapeline".to_string())?,
            install: env("INSTALL", true)?,
            keep: Duration::from_secs(env("KEEP_SECONDS", 600)?),
            max_changes: env("MAX_CHANGES", 100_000)?,
            long_poll: Duration::from_millis(env("LONG_POLL_MS", 20_000)?),
            secret: std::env::var("SECRET").ok().filter(|s| !s.is_empty()),
            pool_size: env("POOL_SIZE", 16)?,
            query_timeout: Duration::from_millis(env("QUERY_TIMEOUT_MS", 60_000)?),
            subqueries: env("SUBQUERIES", "index".to_string())?,
            data_dir: std::env::var_os("DATA_DIR").filter(|d| !d.is_empty()).map(Into::into),
            disk_keep: Duration::from_secs(env("DISK_KEEP_SECONDS", 7 * 24 * 3600)?),
            disk_max_bytes: env::<u64>("DISK_MAX_MB", 4096)? << 20,
        };
        anyhow::ensure!(
            matches!(cfg.subqueries.as_str(), "index" | "lookup"),
            "SUBQUERIES={:?} must be index or lookup",
            cfg.subqueries
        );
        for (what, v) in [("SLOT", &cfg.slot), ("PUBLICATION", &cfg.publication)] {
            anyhow::ensure!(name_ok(v), "{what}={v:?} must be lowercase letters, digits and _ (at most 63)");
        }
        Ok(cfg)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let cfg = Config::from_env()?;
    let port = cfg.port;
    let source: std::sync::Arc<dyn source::Source> = if cfg.database_url.starts_with("mongodb://") || cfg.database_url.starts_with("mongodb+srv://") {
        mongo::Mongo::new(cfg.clone()).await?
    } else {
        postgres::Postgres::new(cfg.clone())?
    };
    source.prepare().await?;
    let engine = engine::Engine::new(cfg, source)?;
    engine.restore().await;
    // Replication runs for as long as the service does; if it dies (a bug), so does the service, rather than
    // serve shapes that silently stop changing.
    let replication = tokio::spawn(engine.clone().replicate());
    tokio::spawn(async move {
        if let Err(e) = replication.await {
            tracing::error!("replication task died: {e}");
            std::process::exit(1);
        }
    });

    let cors = |res: axum::response::Response| async move {
        let mut res = res;
        let h = res.headers_mut();
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
        h.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static("electric-handle, electric-offset, electric-schema, electric-cursor, electric-up-to-date"),
        );
        h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static(Method::GET.as_str()));
        res
    };
    let shapes = shape::Shapes::new(engine);
    tokio::spawn(shape::sweep(shapes.clone()));
    let app = Router::new()
        .route("/v1/shape", get(shape::handle))
        .route("/health", get(|| async { "ok" }))
        .route("/v1/health", get(health))
        .with_state(shapes)
        .layer(axum::middleware::map_response(cors));
    // Long-poll answers are small: without TCP_NODELAY, Nagle's algorithm holds them back for a delayed ACK.
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });
    info!("shapeline listening on :{port}");
    axum::serve(listener, app).with_graceful_shutdown(shutdown()).await?;
    Ok(())
}
