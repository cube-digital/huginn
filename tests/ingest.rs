//! Acceptance tests for the first slice. They use the router and a fake OTLP backend.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::routing::post;
use http_body_util::BodyExt;
use huginn::config::{self, Config};
use huginn::export::{self, ExportMetrics, ExportTask};
use huginn::server::{self, AppState};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::Event;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tower::ServiceExt;

const PB: &str = "application/x-protobuf";

/// A request that the fake backend received: path and body.
type Seen = (String, Bytes);

struct Harness {
    app: Router,
    seen: mpsc::UnboundedReceiver<Seen>,
    _task: ExportTask,
}

/// Starts a fake backend. When `hang` is set, the backend never answers.
async fn fake_backend(hang: bool) -> (String, mpsc::UnboundedReceiver<Seen>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let handler = move |path: &'static str| {
        post(
            move |State(tx): State<mpsc::UnboundedSender<Seen>>, body: Bytes| async move {
                let _ = tx.send((path.to_string(), body));
                if hang {
                    std::future::pending::<()>().await;
                }
            },
        )
    };
    let app = Router::new()
        .route("/otlp/v1/logs", handler("/otlp/v1/logs"))
        .route("/otlp/v1/traces", handler("/otlp/v1/traces"))
        .with_state(tx);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/otlp"), rx)
}

/// `tenants` holds (name, token, records per second, burst).
async fn harness(hang: bool, queue_capacity: usize, tenants: &[(&str, &str, u32, u32)]) -> Harness {
    harness_with(hang, queue_capacity, "", tenants).await
}

/// `extra` holds more top-level config lines.
async fn harness_with(
    hang: bool,
    queue_capacity: usize,
    extra: &str,
    tenants: &[(&str, &str, u32, u32)],
) -> Harness {
    let (endpoint, seen) = fake_backend(hang).await;
    let mut text = format!(
        "listen = \"127.0.0.1:0\"\nmax_body_bytes = 65536\nqueue_capacity = {queue_capacity}\n{extra}\n\
         [exporter]\nendpoint = \"{endpoint}\"\nbatch_max_requests = 1\nbatch_max_wait_ms = 10\n"
    );
    for (i, (name, _, rps, burst)) in tenants.iter().enumerate() {
        text.push_str(&format!(
            "[[tenant]]\nname = \"{name}\"\ntoken_env = \"TOKEN_{i}\"\n\
             records_per_second = {rps}\nburst = {burst}\n"
        ));
    }
    let cfg: Config = toml::from_str(&text).unwrap();
    let env = |k: &str| {
        let i: usize = k.strip_prefix("TOKEN_")?.parse().ok()?;
        Some(tenants[i].1.to_string())
    };
    let tokens = config::resolve_tokens(&cfg, env).unwrap();
    let metrics = ExportMetrics::new();
    let (handle, task) = export::spawn(
        &cfg.exporter,
        vec![],
        cfg.queue_capacity,
        cfg.queue_max_bytes,
        metrics.clone(),
    );
    let app = server::router(AppState::new(&cfg, tokens, handle, metrics));
    Harness {
        app,
        seen,
        _task: task,
    }
}

fn logs_request(bodies: &[&str]) -> Vec<u8> {
    let log_records = bodies
        .iter()
        .map(|b| LogRecord {
            body: Some(AnyValue {
                value: Some(Value::StringValue((*b).to_string())),
            }),
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

fn post_logs(token: Option<&str>, content_type: &str, body: Vec<u8>) -> Request<Body> {
    let mut b = Request::post("/v1/logs").header("content-type", content_type);
    if let Some(t) = token {
        b = b.header("x-huginn-token", t);
    }
    b.body(Body::from(body)).unwrap()
}

async fn send(app: &Router, req: Request<Body>) -> axum::response::Response {
    app.clone().oneshot(req).await.unwrap()
}

async fn recv(seen: &mut mpsc::UnboundedReceiver<Seen>) -> Seen {
    tokio::time::timeout(Duration::from_secs(2), seen.recv())
        .await
        .expect("backend received a request")
        .unwrap()
}

#[tokio::test]
async fn valid_request_is_redacted_and_delivered() {
    let mut h = harness(false, 8, &[("billing-api", "tok-a", 100, 100)]).await;
    let body = logs_request(&["login failed for jane@acme.com"]);
    let resp = send(&h.app, post_logs(Some("tok-a"), PB, body)).await;
    assert_eq!(resp.status(), StatusCode::OK);

    let (path, bytes) = recv(&mut h.seen).await;
    assert_eq!(path, "/otlp/v1/logs");
    let got = ExportLogsServiceRequest::decode(bytes).unwrap();
    let rl = &got.resource_logs[0];
    let record = &rl.scope_logs[0].log_records[0];
    assert_eq!(
        record.body.as_ref().and_then(|v| v.value.clone()),
        Some(Value::StringValue("login failed for <email>".to_string()))
    );
    let project = rl
        .resource
        .as_ref()
        .unwrap()
        .attributes
        .iter()
        .find(|kv| kv.key == "huginn.project")
        .and_then(|kv| kv.value.clone())
        .and_then(|v| v.value);
    assert_eq!(project, Some(Value::StringValue("billing-api".to_string())));
}

#[tokio::test]
async fn unknown_token_gets_401_and_wrong_content_type_gets_415() {
    let h = harness(false, 8, &[("a", "tok-a", 100, 100)]).await;
    let body = logs_request(&["x"]);
    let resp = send(&h.app, post_logs(Some("wrong"), PB, body.clone())).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let resp = send(&h.app, post_logs(None, PB, body.clone())).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let resp = send(&h.app, post_logs(Some("tok-a"), "application/json", body)).await;
    assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    // Body above max_body_bytes (65536 in this harness).
    let resp = send(&h.app, post_logs(Some("tok-a"), PB, vec![0; 70_000])).await;
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    // Body that does not decode.
    let resp = send(&h.app, post_logs(Some("tok-a"), PB, vec![0xff; 8])).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

/// Writer that appends to a shared buffer. Used to capture tracing output.
#[derive(Clone)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// current_thread is explicit: `set_default` only covers this thread, so a
// multi-threaded runtime would miss logs written on other worker threads.
#[tokio::test(flavor = "current_thread")]
async fn rejected_token_value_never_appears_in_the_logs() {
    const MARKER: &str = "not-a-real-token-MARKER-7f3a";
    let buf = Arc::new(Mutex::new(Vec::new()));
    let sink = Capture(Arc::clone(&buf));
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    // The test runtime is current-thread, so this guard covers the whole request.
    let _guard = tracing::subscriber::set_default(subscriber);

    let h = harness(false, 8, &[("a", "tok-a", 100, 100)]).await;
    let resp = send(&h.app, post_logs(Some(MARKER), PB, logs_request(&["x"]))).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Prove the capture is live on this task, so an empty capture cannot make
    // the absence check below pass vacuously.
    tracing::warn!("capture-sentinel");
    let captured = String::from_utf8_lossy(&buf.lock().unwrap()).into_owned();
    assert!(
        captured.contains("capture-sentinel"),
        "log capture is not active on the request task"
    );
    assert!(
        !captured.contains(MARKER),
        "the rejected token value is in the logs: {captured}"
    );
}

#[tokio::test]
async fn tenant_over_quota_gets_429_while_another_tenant_gets_200() {
    let h = harness(false, 8, &[("a", "tok-a", 1, 2), ("b", "tok-b", 1, 2)]).await;
    let body = logs_request(&["one", "two"]);
    let resp = send(&h.app, post_logs(Some("tok-a"), PB, body.clone())).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let resp = send(&h.app, post_logs(Some("tok-a"), PB, body.clone())).await;
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(resp.headers()["retry-after"], "5");
    let resp = send(&h.app, post_logs(Some("tok-b"), PB, body)).await;
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn full_queue_gives_429_with_retry_after() {
    let mut h = harness(true, 1, &[("a", "tok-a", 1000, 1000)]).await;
    let body = logs_request(&["x"]);
    // The first batch goes in flight. The backend never answers.
    let resp = send(&h.app, post_logs(Some("tok-a"), PB, body.clone())).await;
    assert_eq!(resp.status(), StatusCode::OK);
    recv(&mut h.seen).await;
    // The second batch fills the queue.
    let resp = send(&h.app, post_logs(Some("tok-a"), PB, body.clone())).await;
    assert_eq!(resp.status(), StatusCode::OK);
    // The third batch finds the queue full.
    let resp = send(&h.app, post_logs(Some("tok-a"), PB, body)).await;
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(resp.headers()["retry-after"], "5");
    let ready = send(&h.app, Request::get("/readyz").body(Body::empty()).unwrap()).await;
    assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn unknown_token_with_oversized_body_gets_401_not_413() {
    let h = harness(false, 8, &[("a", "tok-a", 100, 100)]).await;
    // The body is above max_body_bytes (65536). The token check comes first.
    let resp = send(&h.app, post_logs(Some("wrong"), PB, vec![0; 70_000])).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let resp = send(&h.app, post_logs(None, PB, vec![0; 70_000])).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn queue_byte_budget_gives_429_before_the_count_limit() {
    // 1000 slots by count, but a budget of 300 bytes. One request is about 60 bytes.
    let mut h = harness_with(
        true,
        1000,
        "queue_max_bytes = 300",
        &[("a", "tok-a", 100_000, 100_000)],
    )
    .await;
    let body = logs_request(&["x"]);
    let resp = send(&h.app, post_logs(Some("tok-a"), PB, body.clone())).await;
    assert_eq!(resp.status(), StatusCode::OK);
    recv(&mut h.seen).await;
    let mut accepted = 1;
    let mut last = StatusCode::OK;
    while last == StatusCode::OK && accepted < 50 {
        last = send(&h.app, post_logs(Some("tok-a"), PB, body.clone()))
            .await
            .status();
        accepted += 1;
    }
    assert_eq!(last, StatusCode::TOO_MANY_REQUESTS);
    assert!(accepted < 20, "bytes, not count, must stop the queue");
}

#[tokio::test]
async fn metrics_show_per_tenant_counts() {
    let h = harness(false, 8, &[("a", "tok-a", 100, 100), ("b", "tok-b", 1, 1)]).await;
    let two = logs_request(&["one", "two"]);
    send(&h.app, post_logs(Some("tok-a"), PB, two.clone())).await;
    send(&h.app, post_logs(Some("tok-a"), PB, two.clone())).await;
    send(&h.app, post_logs(Some("tok-b"), PB, logs_request(&["x"]))).await;
    send(&h.app, post_logs(Some("tok-b"), PB, logs_request(&["x"]))).await;
    send(&h.app, post_logs(Some("nope"), PB, two)).await;

    let resp = send(
        &h.app,
        Request::get("/metrics").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let text = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    for expected in [
        r#"huginn_requests_total{tenant="a",signal="logs",code="200"} 2"#,
        r#"huginn_requests_total{tenant="b",signal="logs",code="200"} 1"#,
        r#"huginn_requests_total{tenant="b",signal="logs",code="429"} 1"#,
        r#"huginn_requests_total{tenant="unknown",signal="logs",code="401"} 1"#,
        r#"huginn_records_total{tenant="a",signal="logs"} 4"#,
        r#"huginn_records_total{tenant="b",signal="logs"} 1"#,
        "huginn_export_dropped_total 0",
        "huginn_queue_depth ",
    ] {
        assert!(text.contains(expected), "missing `{expected}` in:\n{text}");
    }
}

fn str_value(s: &str) -> Option<AnyValue> {
    Some(AnyValue {
        value: Some(Value::StringValue(s.to_string())),
    })
}

fn string_attr(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: str_value(value),
        ..Default::default()
    }
}

fn post_to(path: &str, token: Option<&str>, body: Vec<u8>) -> Request<Body> {
    let mut b = Request::post(path).header("content-type", PB);
    if let Some(t) = token {
        b = b.header("x-huginn-token", t);
    }
    b.body(Body::from(body)).unwrap()
}

async fn body_bytes(resp: axum::response::Response) -> Bytes {
    resp.into_body().collect().await.unwrap().to_bytes()
}

fn logs_with_resource(attributes: Vec<KeyValue>) -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes,
                ..Default::default()
            }),
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord::default()],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

fn traces_request() -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    name: "lookup for ann@example.org".to_string(),
                    attributes: vec![string_attr("user.email", "bob@example.org")],
                    events: vec![Event {
                        name: "mail sent to cy@example.org".to_string(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

#[tokio::test]
async fn missing_token_header_gets_401() {
    let h = harness(false, 8, &[("a", "tok-a", 100, 100)]).await;
    for path in ["/v1/logs", "/v1/traces"] {
        let resp = send(&h.app, post_to(path, None, vec![])).await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{path}");
    }
}

#[tokio::test]
async fn traces_are_redacted_end_to_end() {
    let mut h = harness(false, 8, &[("a", "tok-a", 100, 100)]).await;
    let resp = send(
        &h.app,
        post_to("/v1/traces", Some("tok-a"), traces_request()),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);

    let (path, bytes) = recv(&mut h.seen).await;
    assert_eq!(path, "/otlp/v1/traces");
    let got = ExportTraceServiceRequest::decode(bytes).unwrap();
    let span = &got.resource_spans[0].scope_spans[0].spans[0];
    assert_eq!(span.name, "lookup for <email>");
    assert_eq!(
        span.attributes[0]
            .value
            .as_ref()
            .and_then(|v| v.value.clone()),
        Some(Value::StringValue("<email>".to_string()))
    );
    assert_eq!(span.events[0].name, "mail sent to <email>");
    assert!(!got.encode_to_vec().contains(&b'@'));
}

#[tokio::test]
async fn spoofed_project_attribute_is_replaced_by_the_token_project() {
    let mut h = harness(
        false,
        8,
        &[
            ("tenant-a", "tok-a", 100, 100),
            ("tenant-b", "tok-b", 100, 100),
        ],
    )
    .await;
    let body = logs_with_resource(vec![
        string_attr("huginn.project", "tenant-a"),
        string_attr("service.name", "checkout"),
        string_attr("huginn.project", "tenant-a"),
    ]);
    let resp = send(&h.app, post_to("/v1/logs", Some("tok-b"), body)).await;
    assert_eq!(resp.status(), StatusCode::OK);

    let (_, bytes) = recv(&mut h.seen).await;
    let got = ExportLogsServiceRequest::decode(bytes).unwrap();
    let attrs = &got.resource_logs[0].resource.as_ref().unwrap().attributes;
    let projects: Vec<_> = attrs
        .iter()
        .filter(|kv| kv.key == "huginn.project")
        .collect();
    assert_eq!(projects.len(), 1);
    assert_eq!(projects[0].value, str_value("tenant-b"));
    assert!(attrs.iter().any(|kv| kv.key == "service.name"));
}

#[tokio::test]
async fn success_returns_an_empty_protobuf_export_response() {
    let h = harness(false, 8, &[("a", "tok-a", 100, 100)]).await;
    let resp = send(
        &h.app,
        post_to("/v1/logs", Some("tok-a"), logs_request(&["x"])),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["content-type"], PB);
    let bytes = body_bytes(resp).await;
    assert_eq!(
        ExportLogsServiceResponse::decode(bytes).unwrap(),
        ExportLogsServiceResponse::default()
    );

    let resp = send(
        &h.app,
        post_to("/v1/traces", Some("tok-a"), traces_request()),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["content-type"], PB);
    let bytes = body_bytes(resp).await;
    assert_eq!(
        ExportTraceServiceResponse::decode(bytes).unwrap(),
        ExportTraceServiceResponse::default()
    );
}

#[tokio::test]
async fn tokens_never_appear_in_metrics_or_error_bodies() {
    let valid = "fake-valid-token-7f3a";
    let unknown = "fake-unknown-token-9c1d";
    let h = harness(false, 8, &[("a", valid, 100, 100)]).await;
    let mut bodies = Vec::new();
    let ok = send(
        &h.app,
        post_to("/v1/logs", Some(valid), logs_request(&["x"])),
    )
    .await;
    assert_eq!(ok.status(), StatusCode::OK);
    bodies.push(body_bytes(ok).await);
    let denied = send(
        &h.app,
        post_to("/v1/logs", Some(unknown), logs_request(&["x"])),
    )
    .await;
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    bodies.push(body_bytes(denied).await);
    let bad = send(&h.app, post_to("/v1/logs", Some(valid), vec![0xff; 8])).await;
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    bodies.push(body_bytes(bad).await);
    let metrics = send(
        &h.app,
        Request::get("/metrics").body(Body::empty()).unwrap(),
    )
    .await;
    bodies.push(body_bytes(metrics).await);

    assert!(bodies.len() == 4);
    for body in bodies {
        let text = String::from_utf8_lossy(&body);
        assert!(!text.contains(valid), "valid token leaked in:\n{text}");
        assert!(!text.contains(unknown), "unknown token leaked in:\n{text}");
    }
}

#[tokio::test]
async fn readyz_reports_503_when_the_queue_is_nearly_full() {
    let mut h = harness(true, 10, &[("a", "tok-a", 1000, 1000)]).await;
    let ready = |app: Router| async move {
        app.oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    };
    assert_eq!(ready(h.app.clone()).await, StatusCode::OK);

    // The first batch goes in flight. The backend never answers.
    let body = logs_request(&["x"]);
    let resp = send(&h.app, post_to("/v1/logs", Some("tok-a"), body.clone())).await;
    assert_eq!(resp.status(), StatusCode::OK);
    recv(&mut h.seen).await;
    // 8 of 10 slots are full: below 90 %.
    for _ in 0..8 {
        let resp = send(&h.app, post_to("/v1/logs", Some("tok-a"), body.clone())).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }
    assert_eq!(ready(h.app.clone()).await, StatusCode::OK);
    // 9 of 10 slots are full: 90 %.
    let resp = send(&h.app, post_to("/v1/logs", Some("tok-a"), body)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(ready(h.app.clone()).await, StatusCode::SERVICE_UNAVAILABLE);
}
