//! Huginn: OTLP telemetry gateway. See docs/relay/designs/2026-12-07-huginn.md.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use huginn::config;
use huginn::export::{self, ExportMetrics};
use huginn::server::{self, AppState};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let path =
        PathBuf::from(std::env::var("HUGINN_CONFIG").unwrap_or_else(|_| "./huginn.toml".into()));
    let cfg = config::load(&path)?;
    let env = |k: &str| std::env::var(k).ok();
    let tokens = config::resolve_tokens(&cfg, env)?;
    let headers = config::exporter_headers(&cfg, env)?;

    let metrics = ExportMetrics::new();
    let (handle, task) = export::spawn(
        &cfg.exporter,
        headers,
        cfg.queue_capacity,
        cfg.queue_max_bytes,
        metrics.clone(),
    );
    let state = AppState::new(&cfg, tokens, handle, metrics);

    let listener = tokio::net::TcpListener::bind(&cfg.listen)
        .await
        .with_context(|| format!("cannot listen on {}", cfg.listen))?;
    tracing::info!(listen = %cfg.listen, tenants = cfg.tenants.len(), "huginn started");
    axum::serve(listener, server::router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("server error")?;

    tracing::info!("draining export queue");
    task.shutdown(Duration::from_secs(5)).await;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
}
