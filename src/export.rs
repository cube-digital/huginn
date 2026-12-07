//! Bounded export queue and OTLP/HTTP exporter with retry and backoff.

use std::time::Duration;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prometheus_client::metrics::counter::Counter;
use prost::Message;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::config::ExporterConfig;

const MAX_ATTEMPTS: u32 = 5;
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// One unit of work in the export queue.
pub enum Batch {
    Logs(ExportLogsServiceRequest),
    Traces(ExportTraceServiceRequest),
}

/// The queue has no space (or the exporter has stopped).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("export queue is full")]
pub struct QueueFull;

/// Metrics that the exporter updates.
#[derive(Clone, Default)]
pub struct ExportMetrics {
    /// Number of batches dropped after a final failure.
    pub dropped: Counter,
}

impl ExportMetrics {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Producer side of the bounded queue.
#[derive(Clone)]
pub struct ExportHandle {
    tx: mpsc::Sender<Batch>,
}

impl ExportHandle {
    /// Err(QueueFull) when the queue is full. Never awaits.
    pub fn try_enqueue(&self, b: Batch) -> Result<(), QueueFull> {
        self.tx.try_send(b).map_err(|_| QueueFull)
    }

    /// Number of batches in the queue.
    pub fn depth(&self) -> usize {
        self.tx.max_capacity() - self.tx.capacity()
    }

    /// Queue depth divided by queue capacity. Used by /readyz.
    pub fn depth_ratio(&self) -> f64 {
        self.depth() as f64 / self.tx.max_capacity() as f64
    }
}

/// Owner of the exporter task.
pub struct ExportTask {
    stop: watch::Sender<bool>,
    join: JoinHandle<()>,
}

impl ExportTask {
    /// Closes the queue and drains it until `deadline`. The task is aborted after that.
    pub async fn shutdown(self, deadline: Duration) {
        let _ = self.stop.send(true);
        let mut join = self.join;
        if tokio::time::timeout(deadline, &mut join).await.is_err() {
            tracing::warn!("export drain deadline reached; dropping remaining batches");
            join.abort();
        }
    }
}

/// Starts the exporter task. Must run inside a Tokio runtime.
pub fn spawn(
    cfg: &ExporterConfig,
    headers: Vec<(String, String)>,
    capacity: usize,
    metrics: ExportMetrics,
) -> (ExportHandle, ExportTask) {
    let (tx, rx) = mpsc::channel(capacity.max(1));
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut map = HeaderMap::new();
    for (k, v) in headers {
        match (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            (Ok(name), Ok(mut value)) => {
                value.set_sensitive(true);
                map.append(name, value);
            }
            _ => tracing::warn!(header = %k, "ignoring invalid exporter header"),
        }
    }
    let worker = Worker {
        rx,
        stop: stop_rx,
        client: reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .expect("build HTTP client"),
        endpoint: cfg.endpoint.trim_end_matches('/').to_string(),
        headers: map,
        max_requests: cfg.batch_max_requests.max(1),
        max_wait: Duration::from_millis(cfg.batch_max_wait_ms),
        metrics,
    };
    let join = tokio::spawn(worker.run());
    (
        ExportHandle { tx },
        ExportTask {
            stop: stop_tx,
            join,
        },
    )
}

struct Worker {
    rx: mpsc::Receiver<Batch>,
    stop: watch::Receiver<bool>,
    client: reqwest::Client,
    endpoint: String,
    headers: HeaderMap,
    max_requests: usize,
    max_wait: Duration,
    metrics: ExportMetrics,
}

/// Merges `other` into `into`. Gives `other` back when the signals differ.
fn merge(into: &mut Batch, other: Batch) -> Result<(), Batch> {
    match (into, other) {
        (Batch::Logs(a), Batch::Logs(b)) => {
            a.resource_logs.extend(b.resource_logs);
            Ok(())
        }
        (Batch::Traces(a), Batch::Traces(b)) => {
            a.resource_spans.extend(b.resource_spans);
            Ok(())
        }
        (_, other) => Err(other),
    }
}

fn retryable(status: StatusCode) -> bool {
    matches!(status.as_u16(), 429 | 502 | 503 | 504)
}

impl Worker {
    async fn run(mut self) {
        let mut carry: Option<Batch> = None;
        loop {
            if *self.stop.borrow() {
                break;
            }
            let first = match carry.take() {
                Some(b) => b,
                None => tokio::select! {
                    b = self.rx.recv() => match b {
                        Some(b) => b,
                        None => return,
                    },
                    _ = self.stop.changed() => break,
                },
            };
            let batch = self.collect(first, &mut carry, true).await;
            self.send(batch).await;
        }
        self.drain(carry).await;
    }

    /// Closes the queue and sends everything that is left.
    async fn drain(&mut self, mut carry: Option<Batch>) {
        self.rx.close();
        while let Some(first) = carry.take().or_else(|| self.rx.try_recv().ok()) {
            let batch = self.collect(first, &mut carry, false).await;
            self.send(batch).await;
        }
    }

    /// Merges queued requests of the same signal into `first`.
    /// A request of the other signal goes to `carry`.
    async fn collect(&mut self, mut batch: Batch, carry: &mut Option<Batch>, wait: bool) -> Batch {
        let deadline = Instant::now() + self.max_wait;
        let mut merged = 1;
        while merged < self.max_requests {
            let next = if wait {
                tokio::select! {
                    r = tokio::time::timeout_at(deadline, self.rx.recv()) => r.unwrap_or_default(),
                    _ = self.stop.changed() => None,
                }
            } else {
                self.rx.try_recv().ok()
            };
            let Some(next) = next else { break };
            match merge(&mut batch, next) {
                Ok(()) => merged += 1,
                Err(other) => {
                    *carry = Some(other);
                    break;
                }
            }
        }
        batch
    }

    async fn send(&self, batch: Batch) {
        let (path, body) = match &batch {
            Batch::Logs(r) => ("v1/logs", r.encode_to_vec()),
            Batch::Traces(r) => ("v1/traces", r.encode_to_vec()),
        };
        let url = format!("{}/{}", self.endpoint, path);
        let body = bytes::Bytes::from(body);
        let mut delay = INITIAL_BACKOFF;
        for attempt in 1..=MAX_ATTEMPTS {
            let result = self
                .client
                .post(&url)
                .headers(self.headers.clone())
                .header(CONTENT_TYPE, "application/x-protobuf")
                .body(body.clone())
                .send()
                .await;
            match result {
                Ok(resp) if resp.status().is_success() => return,
                Ok(resp) if retryable(resp.status()) => {
                    tracing::warn!(status = resp.status().as_u16(), attempt, "export retry");
                }
                Ok(resp) => {
                    tracing::warn!(status = resp.status().as_u16(), "export rejected; dropping");
                    self.metrics.dropped.inc();
                    return;
                }
                Err(e) => {
                    tracing::warn!(error = %e.without_url(), attempt, "export failed");
                }
            }
            if attempt < MAX_ATTEMPTS {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(MAX_BACKOFF);
            }
        }
        tracing::warn!("export retries exhausted; dropping batch");
        self.metrics.dropped.inc();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::HeaderMap as AxumHeaders;
    use axum::routing::post;
    use opentelemetry_proto::tonic::logs::v1::ResourceLogs;
    use tokio::net::TcpListener;

    type Seen = (String, Option<String>, Bytes);

    /// Fake backend. Reports each request on the channel. When `hang` is set, it never answers.
    async fn fake_backend(hang: bool) -> (String, mpsc::UnboundedReceiver<Seen>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let app = Router::new()
            .route(
                "/otlp/v1/logs",
                post(
                    move |State(tx): State<mpsc::UnboundedSender<Seen>>,
                          h: AxumHeaders,
                          body: Bytes| async move {
                        let ct = h
                            .get("content-type")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        let _ = tx.send(("/otlp/v1/logs".to_string(), ct, body));
                        if hang {
                            std::future::pending::<()>().await;
                        }
                    },
                ),
            )
            .with_state(tx);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}/otlp"), rx)
    }

    fn cfg(endpoint: String) -> ExporterConfig {
        ExporterConfig {
            endpoint,
            headers_env: None,
            batch_max_requests: 1,
            batch_max_wait_ms: 10,
        }
    }

    fn logs() -> Batch {
        Batch::Logs(ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs::default()],
        })
    }

    #[tokio::test]
    async fn batch_reaches_backend_with_otlp_path_and_content_type() {
        let (endpoint, mut seen) = fake_backend(false).await;
        let (handle, task) = spawn(&cfg(endpoint), vec![], 4, ExportMetrics::new());
        handle.try_enqueue(logs()).unwrap();
        let (path, ct, body) = tokio::time::timeout(Duration::from_secs(2), seen.recv())
            .await
            .expect("backend received a request")
            .unwrap();
        assert_eq!(path, "/otlp/v1/logs");
        assert_eq!(ct.as_deref(), Some("application/x-protobuf"));
        let decoded = ExportLogsServiceRequest::decode(body).unwrap();
        assert_eq!(decoded.resource_logs.len(), 1);
        task.shutdown(Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn stalled_backend_fills_queue_and_enqueue_returns_full() {
        let (endpoint, mut seen) = fake_backend(true).await;
        let capacity = 3;
        let (handle, _task) = spawn(&cfg(endpoint), vec![], capacity, ExportMetrics::new());
        // The first batch goes in flight and the backend never answers.
        handle.try_enqueue(logs()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), seen.recv())
            .await
            .expect("backend received the in-flight request");
        // The exporter does not read the queue now. `capacity` more batches fit.
        for _ in 0..capacity {
            handle.try_enqueue(logs()).unwrap();
        }
        assert_eq!(handle.try_enqueue(logs()), Err(QueueFull));
        assert!((handle.depth_ratio() - 1.0).abs() < f64::EPSILON);
    }
}
