//! Null sink for benchmarks. It accepts OTLP posts, counts them, and decodes nothing.
//!
//! `POST /v1/logs` and `POST /v1/traces` return 200 with an empty body.
//! `GET /stats` returns `requests=<n> bytes=<n>`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use axum::extract::{DefaultBodyLimit, State};
use axum::routing::{get, post};
use axum::{Router, body::Bytes};

#[derive(Default)]
struct Counters {
    requests: AtomicU64,
    bytes: AtomicU64,
}

async fn ingest(State(c): State<Arc<Counters>>, body: Bytes) {
    c.requests.fetch_add(1, Ordering::Relaxed);
    c.bytes.fetch_add(body.len() as u64, Ordering::Relaxed);
}

async fn stats(State(c): State<Arc<Counters>>) -> String {
    format!(
        "requests={} bytes={}\n",
        c.requests.load(Ordering::Relaxed),
        c.bytes.load(Ordering::Relaxed)
    )
}

fn parse_listen(args: impl Iterator<Item = String>) -> Result<SocketAddr> {
    let mut listen = "127.0.0.1:14319".to_string();
    let mut it = args;
    while let Some(flag) = it.next() {
        match flag.as_str() {
            "--listen" => listen = it.next().context("missing value for --listen")?,
            _ => bail!("unknown argument; expected --listen <addr>"),
        }
    }
    listen.parse().context("bad --listen address")
}

#[tokio::main]
async fn main() -> Result<()> {
    let addr = parse_listen(std::env::args().skip(1))?;
    let app = Router::new()
        .route("/v1/logs", post(ingest))
        .route("/v1/traces", post(ingest))
        .route("/stats", get(stats))
        .layer(DefaultBodyLimit::disable())
        .with_state(Arc::new(Counters::default()));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind {addr}"))?;
    axum::serve(listener, app).await.context("serve")
}
