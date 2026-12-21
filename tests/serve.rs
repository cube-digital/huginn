//! Tests for `server::serve`: HTTP/1.1 serving and bounded graceful shutdown.
//! They use real TCP on an ephemeral port and `reqwest` as the client.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::routing::get;
use huginn::config;
use huginn::export::{self, ExportMetrics};
use huginn::server::{self, AppState};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;

const WAIT: Duration = Duration::from_secs(5);

struct Running {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    server: JoinHandle<()>,
}

async fn start(router: Router, drain_timeout: Duration) -> Running {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, rx) = oneshot::channel::<()>();
    let server = tokio::spawn(server::serve(
        listener,
        router,
        async move {
            let _ = rx.await;
        },
        drain_timeout,
    ));
    Running { addr, stop, server }
}

/// A router with `/hold` (answers after `release`), `/never` and `/ping`.
fn test_router(entered: Arc<Notify>, release: Arc<Notify>) -> Router {
    let entered2 = entered.clone();
    Router::new()
        .route(
            "/hold",
            get(move || {
                let (entered, release) = (entered.clone(), release.clone());
                async move {
                    entered.notify_one();
                    release.notified().await;
                    "done"
                }
            }),
        )
        .route(
            "/never",
            get(move || {
                let entered = entered2.clone();
                async move {
                    entered.notify_one();
                    std::future::pending::<&'static str>().await
                }
            }),
        )
        .route("/ping", get(|| async { "pong" }))
}

#[tokio::test]
async fn in_flight_request_finishes_after_shutdown_starts() {
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let run = start(test_router(entered.clone(), release.clone()), WAIT).await;
    let url = format!("http://{}/hold", run.addr);
    let request = tokio::spawn(async move { reqwest::get(url).await.unwrap() });
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();

    let mut server = run.server;
    run.stop.send(()).unwrap();
    // `serve` must keep waiting while the request is in flight.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut server)
            .await
            .is_err()
    );
    release.notify_one();

    let response = tokio::time::timeout(WAIT, request).await.unwrap().unwrap();
    assert_eq!(response.status(), 200);
    tokio::time::timeout(WAIT, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn idle_keep_alive_connection_does_not_delay_shutdown() {
    let run = start(test_router(Default::default(), Default::default()), WAIT).await;
    let client = reqwest::Client::new();
    let response = client
        .get(format!("http://{}/ping", run.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(response.text().await.unwrap(), "pong");

    // The client pool keeps the connection open and idle.
    run.stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), run.server)
        .await
        .expect("serve must not wait for an idle connection")
        .unwrap();
    drop(client);
}

#[tokio::test]
async fn request_that_never_completes_does_not_block_past_drain_timeout() {
    let entered = Arc::new(Notify::new());
    let run = start(
        test_router(entered.clone(), Default::default()),
        Duration::from_millis(200),
    )
    .await;
    let url = format!("http://{}/never", run.addr);
    let stuck = tokio::spawn(async move { reqwest::get(url).await });
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();

    run.stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), run.server)
        .await
        .expect("serve must return after drain_timeout")
        .unwrap();
    stuck.abort();
}

/// Starts the real Huginn router with one tenant `a` (token `tok-a`) on `serve`.
async fn start_huginn(max_body_bytes: usize, burst: u32) -> (Running, export::ExportTask) {
    let cfg = config::parse(&format!(
        "listen = \"127.0.0.1:0\"\nmax_body_bytes = {max_body_bytes}\nqueue_capacity = 4\n\
         [exporter]\nendpoint = \"http://127.0.0.1:1\"\n\
         batch_max_requests = 1\nbatch_max_wait_ms = 10\n\
         [[tenant]]\nname = \"a\"\ntoken_env = \"T\"\n\
         records_per_second = 1\nburst = {burst}\n"
    ))
    .unwrap();
    let tokens = vec![("a".to_string(), "tok-a".to_string())];
    let metrics = ExportMetrics::new();
    let (handle, task) = export::spawn(
        &cfg.exporter,
        vec![],
        cfg.queue_capacity,
        cfg.queue_max_bytes,
        metrics.clone(),
    );
    let router = server::router(AppState::new(&cfg, tokens, handle, metrics));
    (start(router, WAIT).await, task)
}

async fn post_logs(addr: SocketAddr, body: Vec<u8>) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}/v1/logs"))
        .header("x-huginn-token", "tok-a")
        .header("content-type", "application/x-protobuf")
        .body(body)
        .send()
        .await
        .unwrap()
}

fn one_log_record() -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord::default()],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

#[tokio::test]
async fn oversized_body_gets_413_through_serve() {
    let (run, _task) = start_huginn(1024, 10).await;
    let response = post_logs(run.addr, vec![0; 4096]).await;
    assert_eq!(response.status(), 413);
    run.stop.send(()).unwrap();
    run.server.await.unwrap();
}

#[tokio::test]
async fn tenant_over_quota_gets_429_with_retry_after_through_serve() {
    let (run, _task) = start_huginn(65536, 1).await;
    assert_eq!(post_logs(run.addr, one_log_record()).await.status(), 200);
    let response = post_logs(run.addr, one_log_record()).await;
    assert_eq!(response.status(), 429);
    assert_eq!(response.headers()["retry-after"], "5");
    run.stop.send(()).unwrap();
    run.server.await.unwrap();
}

#[tokio::test]
async fn huginn_router_answers_healthz_over_http1() {
    let cfg = config::parse(
        "listen = \"127.0.0.1:0\"\nmax_body_bytes = 1024\nqueue_capacity = 4\n[exporter]\nendpoint = \"http://127.0.0.1:1\"\n\
         batch_max_requests = 1\nbatch_max_wait_ms = 10\n\
         [[tenant]]\nname = \"a\"\ntoken_env = \"T\"\nrecords_per_second = 10\nburst = 10\n",
    )
    .unwrap();
    let tokens = vec![("a".to_string(), "tok-a".to_string())];
    let metrics = ExportMetrics::new();
    let (handle, _task) = export::spawn(
        &cfg.exporter,
        vec![],
        cfg.queue_capacity,
        cfg.queue_max_bytes,
        metrics.clone(),
    );
    let router = server::router(AppState::new(&cfg, tokens, handle, metrics));
    let run = start(router, WAIT).await;

    let client = reqwest::Client::builder().http1_only().build().unwrap();
    let response = client
        .get(format!("http://{}/healthz", run.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.version(), reqwest::Version::HTTP_11);

    run.stop.send(()).unwrap();
    tokio::time::timeout(WAIT, run.server)
        .await
        .unwrap()
        .unwrap();
}
