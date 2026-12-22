//! Who may call the service: the secret (`SECRET`) and, for browsers, CORS (`CORS_ORIGINS`).
//!
//! shapeline belongs behind the app (see the trust model in docs/protocol.md), so by default it sends no CORS
//! headers and browsers on other origins can't read its answers. CORS is for setups where that's intended, such
//! as a demo, or a proxy on another origin that browsers call with the secret.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

/// The origins browsers may call from.
#[derive(Clone, Debug, PartialEq)]
pub enum Cors {
    Off,
    Any,
    Origins(Vec<String>),
}

impl Cors {
    /// `CORS_ORIGINS`: unset or empty for none, `*` for any, or a comma-separated list of origins.
    pub fn parse(v: &str) -> anyhow::Result<Cors> {
        let v = v.trim();
        if v.is_empty() {
            return Ok(Cors::Off);
        }
        if v == "*" {
            return Ok(Cors::Any);
        }
        let origins: Vec<String> = v
            .split(',')
            .map(|o| o.trim().trim_end_matches('/').to_owned())
            .filter(|o| !o.is_empty())
            .collect();
        for o in &origins {
            anyhow::ensure!(
                (o.starts_with("http://") || o.starts_with("https://")) && !o[o.find("//").unwrap_or(0) + 2..].contains('/'),
                "CORS_ORIGINS: {o:?} is not an origin; write it as https://app.example.com (scheme and host, no path)"
            );
        }
        Ok(Cors::Origins(origins))
    }

    /// The `Access-Control-Allow-Origin` for a request from `origin`, if it may read the answer.
    fn allow(&self, origin: Option<&HeaderValue>) -> Option<HeaderValue> {
        match self {
            Cors::Off => None,
            Cors::Any => Some(HeaderValue::from_static("*")),
            Cors::Origins(list) => origin.filter(|o| list.iter().any(|a| a.as_bytes() == o.as_bytes())).cloned(),
        }
    }
}

const EXPOSE: &str = "electric-handle, electric-offset, electric-schema, electric-cursor, electric-up-to-date";

pub async fn cors(State(cors): State<Arc<Cors>>, req: Request, next: Next) -> Response {
    if *cors == Cors::Off {
        return next.run(req).await;
    }
    let allow = cors.allow(req.headers().get(header::ORIGIN));
    let preflight = req.method() == Method::OPTIONS && req.headers().contains_key(header::ACCESS_CONTROL_REQUEST_METHOD);
    let mut res = if preflight {
        let mut res = StatusCode::NO_CONTENT.into_response();
        if allow.is_some() {
            let h = res.headers_mut();
            h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("GET"));
            h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static("authorization"));
            h.insert(header::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("86400"));
        }
        res
    } else {
        next.run(req).await
    };
    let h = res.headers_mut();
    if let Some(origin) = allow {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        h.insert(header::ACCESS_CONTROL_EXPOSE_HEADERS, HeaderValue::from_static(EXPOSE));
    }
    if matches!(*cors, Cors::Origins(_)) {
        // The answer depends on the origin: a cache must not give one origin's answer to another.
        h.append(header::VARY, HeaderValue::from_static("origin"));
    }
    res
}

/// Requires `SECRET`, as `Authorization: Bearer <secret>` (kept out of proxy logs) or `secret=<secret>` in the
/// query string (what Electric's clients and proxies send).
pub async fn secret(State(secret): State<Arc<Option<String>>>, req: Request, next: Next) -> Response {
    if let Some(secret) = secret.as_deref() {
        if !carries(req.headers(), req.uri().query(), secret) {
            return (
                StatusCode::UNAUTHORIZED,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"message":"a valid secret is required"}"#,
            )
                .into_response();
        }
    }
    next.run(req).await
}

fn carries(headers: &HeaderMap, query: Option<&str>, secret: &str) -> bool {
    let bearer = headers
        .get_all(header::AUTHORIZATION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .filter_map(|v| {
            v.split_once(' ')
                .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
                .map(|(_, t)| t.trim())
        })
        .any(|t| same(t.as_bytes(), secret.as_bytes()));
    bearer
        || url::form_urlencoded::parse(query.unwrap_or("").as_bytes())
            .filter(|(k, _)| k == "secret")
            .any(|(_, v)| same(v.as_bytes(), secret.as_bytes()))
}

/// Compares in time that depends only on the lengths, so the answer's timing doesn't say how much of a guess was
/// right. (The length itself isn't hidden; a secret long enough doesn't need it to be.)
fn same(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let diff = a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y));
    std::hint::black_box(diff) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_in_header_or_query() {
        let mut h = HeaderMap::new();
        assert!(!carries(&h, None, "s3cret"));
        assert!(carries(&h, Some("table=t&secret=s3cret"), "s3cret"));
        assert!(!carries(&h, Some("secret=s3cre"), "s3cret"));
        assert!(carries(&h, Some("secret=a%2Bb"), "a+b"));
        h.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer s3cret"));
        assert!(carries(&h, None, "s3cret"));
        h.insert(header::AUTHORIZATION, HeaderValue::from_static("Basic s3cret"));
        assert!(!carries(&h, None, "s3cret"));
    }

    #[test]
    fn cors_origins() {
        assert_eq!(Cors::parse("").unwrap(), Cors::Off);
        assert_eq!(Cors::parse("*").unwrap(), Cors::Any);
        let c = Cors::parse("https://a.example.com, http://localhost:5173/").unwrap();
        assert_eq!(c, Cors::Origins(vec!["https://a.example.com".into(), "http://localhost:5173".into()]));
        assert!(c.allow(Some(&HeaderValue::from_static("http://localhost:5173"))).is_some());
        assert!(c.allow(Some(&HeaderValue::from_static("https://evil.example.com"))).is_none());
        assert!(c.allow(None).is_none());
        assert!(Cors::parse("a.example.com").is_err());
        assert!(Cors::parse("https://a.example.com/app").is_err());
    }
}
