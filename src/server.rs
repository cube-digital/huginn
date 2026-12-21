//! HTTP server: OTLP ingest, metrics and health endpoints.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, FromRequest, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;
use prost::Message;
use tokio::sync::Semaphore;

use crate::admission::Admission;
use crate::config::Config;
use crate::export::{Batch, ExportHandle, ExportMetrics};
use crate::pipeline::Pipeline;
use crate::tenant::{TenantId, Tenants};

const TOKEN_HEADER: &str = "x-huginn-token";
const PROTOBUF: &str = "application/x-protobuf";
const UNKNOWN_TENANT: &str = "unknown";
const READY_BELOW: f64 = 0.9;

type Labels = Vec<(String, String)>;

#[derive(Clone, Copy)]
enum Signal {
    Logs,
    Traces,
}

impl Signal {
    fn label(self) -> &'static str {
        match self {
            Signal::Logs => "logs",
            Signal::Traces => "traces",
        }
    }
}

struct Inner {
    tenants: Tenants,
    admission: Admission,
    pipeline: Pipeline,
    export: ExportHandle,
    max_body_bytes: usize,
    inflight: Semaphore,
    registry: Registry,
    requests: Family<Labels, Counter>,
    records: Family<Labels, Counter>,
    queue_depth: Gauge,
}

/// Shared state of the HTTP handlers.
#[derive(Clone)]
pub struct AppState(Arc<Inner>);

impl AppState {
    /// `tokens` holds `(tenant name, token)` in the order of `cfg.tenants`.
    /// This is the order that `config::resolve_tokens` returns.
    pub fn new(
        cfg: &Config,
        tokens: Vec<(String, String)>,
        export: ExportHandle,
        export_metrics: ExportMetrics,
    ) -> Self {
        let limits: Vec<(u32, u32)> = cfg
            .tenants
            .iter()
            .map(|t| (t.records_per_second, t.burst))
            .collect();
        let mut registry = Registry::default();
        let requests = Family::<Labels, Counter>::default();
        let records = Family::<Labels, Counter>::default();
        let queue_depth = Gauge::default();
        registry.register(
            "huginn_requests",
            "Ingest requests by tenant, signal and response code",
            requests.clone(),
        );
        registry.register(
            "huginn_records",
            "Records accepted by tenant and signal",
            records.clone(),
        );
        registry.register(
            "huginn_export_dropped",
            "Batches dropped after export failed",
            export_metrics.dropped,
        );
        registry.register(
            "huginn_queue_depth",
            "Batches waiting in the export queue",
            queue_depth.clone(),
        );
        Self(Arc::new(Inner {
            tenants: Tenants::new(tokens),
            admission: Admission::new(&limits),
            pipeline: Pipeline::new(),
            export,
            max_body_bytes: cfg.max_body_bytes,
            inflight: Semaphore::new(cfg.max_in_flight.max(1)),
            registry,
            requests,
            records,
            queue_depth,
        }))
    }

    fn tenant_name(&self, id: Option<TenantId>) -> &str {
        id.map_or(UNKNOWN_TENANT, |id| self.0.tenants.name(id))
    }

    fn count_request(&self, tenant: &str, signal: Signal, code: StatusCode) {
        self.0
            .requests
            .get_or_create(&vec![
                ("tenant".to_string(), tenant.to_string()),
                ("signal".to_string(), signal.label().to_string()),
                ("code".to_string(), code.as_u16().to_string()),
            ])
            .inc();
    }
}

/// Builds the HTTP router.
/// Serves `router` on `listener` over HTTP/1.1 only, until `shutdown` completes.
///
/// HTTP/1-only serving costs less memory per idle connection than axum's
/// protocol auto-detection (design decision D6). After `shutdown`, the server
/// stops accepting, lets in-flight requests finish, and closes idle keep-alive
/// connections. It waits at most `drain_timeout`, then returns even if
/// connections remain.
pub async fn serve(
    listener: tokio::net::TcpListener,
    router: Router,
    shutdown: impl Future<Output = ()>,
    drain_timeout: Duration,
) {
    use hyper_util::rt::TokioIo;
    use hyper_util::server::graceful::GracefulShutdown;
    use hyper_util::service::TowerToHyperService;

    let graceful = GracefulShutdown::new();
    tokio::pin!(shutdown);
    loop {
        let stream = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _peer)) => stream,
                Err(e) => {
                    // For example EMFILE. Keep serving. The pause prevents a hot loop.
                    tracing::warn!(error = %e, "accept failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
            () = &mut shutdown => break,
        };
        let conn = hyper::server::conn::http1::Builder::new()
            .max_buf_size(8192)
            .serve_connection(
                TokioIo::new(stream),
                TowerToHyperService::new(router.clone()),
            );
        // `watch` subscribes now, so a shutdown that starts later reaches this connection.
        let conn = graceful.watch(conn);
        tokio::spawn(async move {
            let _ = conn.await;
        });
    }
    drop(listener);
    let open = graceful.count();
    if tokio::time::timeout(drain_timeout, graceful.shutdown())
        .await
        .is_err()
    {
        tracing::warn!(
            abandoned = open,
            "drain timeout; abandoning open connections"
        );
    }
}

pub fn router(state: AppState) -> Router {
    let limit = state.0.max_body_bytes;
    Router::new()
        .route("/v1/logs", post(ingest_logs))
        .route("/v1/traces", post(ingest_traces))
        .route("/metrics", get(metrics))
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/readyz", get(readyz))
        .layer(DefaultBodyLimit::max(limit))
        .with_state(state)
}

async fn ingest_logs(State(state): State<AppState>, req: Request) -> Response {
    ingest(state, req, Signal::Logs).await
}

async fn ingest_traces(State(state): State<AppState>, req: Request) -> Response {
    ingest(state, req, Signal::Traces).await
}

fn reject(status: StatusCode) -> Response {
    if status == StatusCode::TOO_MANY_REQUESTS {
        let mut resp = status.into_response();
        resp.headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
        resp
    } else {
        status.into_response()
    }
}

fn is_protobuf(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case(PROTOBUF))
}

async fn ingest(state: AppState, req: Request, signal: Signal) -> Response {
    let tenant = req
        .headers()
        .get(TOKEN_HEADER)
        .and_then(|v| state.0.tenants.resolve(v.as_bytes()));
    let name = state.tenant_name(tenant).to_string();
    let result = handle(&state, req, signal, tenant, &name).await;
    let (status, body) = match result {
        Ok(records) => {
            state
                .0
                .records
                .get_or_create(&vec![
                    ("tenant".to_string(), name.clone()),
                    ("signal".to_string(), signal.label().to_string()),
                ])
                .inc_by(u64::from(records));
            (StatusCode::OK, Some(empty_response(signal)))
        }
        Err(status) => (status, None),
    };
    state.count_request(&name, signal, status);
    match body {
        Some(body) => (
            status,
            [(header::CONTENT_TYPE, HeaderValue::from_static(PROTOBUF))],
            body,
        )
            .into_response(),
        None => reject(status),
    }
}

fn empty_response(signal: Signal) -> Vec<u8> {
    match signal {
        Signal::Logs => ExportLogsServiceResponse::default().encode_to_vec(),
        Signal::Traces => ExportTraceServiceResponse::default().encode_to_vec(),
    }
}

/// Runs the checks in the documented order. Returns the record count on success.
/// Order: content type (415), token (401), in-flight limit (429), body read (413),
/// decode (400), tenant quota (429), queue (429).
async fn handle(
    state: &AppState,
    req: Request,
    signal: Signal,
    tenant: Option<TenantId>,
    name: &str,
) -> Result<u32, StatusCode> {
    if !is_protobuf(req.headers()) {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    // The token check comes before the body read. A client without a valid token
    // makes Huginn buffer nothing.
    let Some(tenant) = tenant else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    // The permit stays until `handle` returns. It bounds the memory of the bodies
    // that Huginn buffers and decodes at the same time.
    let _permit = state
        .0
        .inflight
        .try_acquire()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    let body: Bytes = Bytes::from_request(req, &())
        .await
        .map_err(|rejection| rejection.status())?;
    let (records, batch) = match signal {
        Signal::Logs => {
            let mut msg =
                ExportLogsServiceRequest::decode(body).map_err(|_| StatusCode::BAD_REQUEST)?;
            let records = Pipeline::count_logs(&msg);
            admit(state, tenant, records)?;
            state.0.pipeline.process_logs(&mut msg, name);
            (records, Batch::Logs(Bytes::from(msg.encode_to_vec())))
        }
        Signal::Traces => {
            let mut msg =
                ExportTraceServiceRequest::decode(body).map_err(|_| StatusCode::BAD_REQUEST)?;
            let records = Pipeline::count_spans(&msg);
            admit(state, tenant, records)?;
            state.0.pipeline.process_traces(&mut msg, name);
            (records, Batch::Traces(Bytes::from(msg.encode_to_vec())))
        }
    };
    state
        .0
        .export
        .try_enqueue(batch)
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    Ok(records)
}

fn admit(state: &AppState, tenant: TenantId, records: u32) -> Result<(), StatusCode> {
    if state
        .0
        .admission
        .try_acquire(tenant, records, Instant::now())
    {
        Ok(())
    } else {
        Err(StatusCode::TOO_MANY_REQUESTS)
    }
}

async fn metrics(State(state): State<AppState>) -> Response {
    state
        .0
        .queue_depth
        .set(i64::try_from(state.0.export.depth()).unwrap_or(i64::MAX));
    let mut out = String::new();
    if encode(&mut out, &state.0.registry).is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    (
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/openmetrics-text; version=1.0.0; charset=utf-8"),
        )],
        Body::from(out),
    )
        .into_response()
}

async fn readyz(State(state): State<AppState>) -> StatusCode {
    if state.0.export.depth_ratio() < READY_BELOW {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::export::{self, ExportMetrics};
    use tower::ServiceExt;

    #[tokio::test]
    async fn requests_over_the_in_flight_limit_get_429_without_waiting() {
        let text = "listen = \"127.0.0.1:0\"\nmax_body_bytes = 1024\nqueue_capacity = 4\n\
                    max_in_flight = 1\n[exporter]\nendpoint = \"http://127.0.0.1:1\"\n\
                    batch_max_requests = 1\nbatch_max_wait_ms = 10\n\
                    [[tenant]]\nname = \"a\"\ntoken_env = \"T\"\n\
                    records_per_second = 100\nburst = 100\n";
        let cfg: Config = toml::from_str(text).unwrap();
        let tokens = vec![("a".to_string(), "tok-a".to_string())];
        let metrics = ExportMetrics::new();
        let (handle, _task) = export::spawn(
            &cfg.exporter,
            vec![],
            cfg.queue_capacity,
            cfg.queue_max_bytes,
            metrics.clone(),
        );
        let state = AppState::new(&cfg, tokens, handle, metrics);
        let app = router(state.clone());
        let post = |token: &str| {
            Request::post("/v1/logs")
                .header(header::CONTENT_TYPE, PROTOBUF)
                .header(TOKEN_HEADER, token)
                .body(Body::empty())
                .unwrap()
        };

        // Another request holds the only permit.
        let permit = state.0.inflight.try_acquire().unwrap();
        let resp = app.clone().oneshot(post("tok-a")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(resp.headers()[header::RETRY_AFTER], "5");
        // An unknown token gets 401 and needs no permit.
        let resp = app.clone().oneshot(post("wrong")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        // The permit is free again.
        drop(permit);
        let resp = app.oneshot(post("tok-a")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }
}
