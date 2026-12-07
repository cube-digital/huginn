//! Bounded export queue and OTLP/HTTP exporter with retry and backoff.

use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use prometheus_client::metrics::counter::Counter;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::config::ExporterConfig;

const MAX_ATTEMPTS: u32 = 5;
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// One unit of work in the export queue: an encoded `Export*ServiceRequest`.
/// The queue holds encoded bytes, so the byte budget equals the memory in the queue.
pub enum Batch {
    Logs(Bytes),
    Traces(Bytes),
}

impl Batch {
    fn body(&self) -> &Bytes {
        match self {
            Batch::Logs(b) | Batch::Traces(b) => b,
        }
    }

    fn path(&self) -> &'static str {
        match self {
            Batch::Logs(_) => "v1/logs",
            Batch::Traces(_) => "v1/traces",
        }
    }
}

/// A queue item. The permit holds the item's share of the byte budget.
/// The permit is released when the item is dropped.
struct Queued {
    batch: Batch,
    permit: OwnedSemaphorePermit,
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
    tx: mpsc::Sender<Queued>,
    budget: Arc<Semaphore>,
    max_bytes: u32,
}

impl ExportHandle {
    /// Err(QueueFull) when the queue has no free slot or the byte budget is spent.
    /// Never awaits.
    pub fn try_enqueue(&self, b: Batch) -> Result<(), QueueFull> {
        // A single item that is larger than the whole budget takes the whole budget.
        let n = u32::try_from(b.body().len())
            .unwrap_or(u32::MAX)
            .min(self.max_bytes);
        let permit = Arc::clone(&self.budget)
            .try_acquire_many_owned(n)
            .map_err(|_| QueueFull)?;
        self.tx
            .try_send(Queued { batch: b, permit })
            .map_err(|_| QueueFull)
    }

    /// Bytes that the queue and the batch in flight hold.
    pub fn depth_bytes(&self) -> usize {
        self.max_bytes as usize - self.budget.available_permits()
    }

    /// Number of batches in the queue.
    pub fn depth(&self) -> usize {
        self.tx.max_capacity() - self.tx.capacity()
    }

    /// The larger of queue depth divided by queue capacity and bytes held divided by
    /// the byte budget. Used by /readyz.
    pub fn depth_ratio(&self) -> f64 {
        let count = self.depth() as f64 / self.tx.max_capacity() as f64;
        let bytes = self.depth_bytes() as f64 / f64::from(self.max_bytes);
        count.max(bytes)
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
    queue_max_bytes: usize,
    metrics: ExportMetrics,
) -> (ExportHandle, ExportTask) {
    let (tx, rx) = mpsc::channel(capacity.max(1));
    let max_bytes = u32::try_from(queue_max_bytes).unwrap_or(u32::MAX).max(1);
    let budget = Arc::new(Semaphore::new(max_bytes as usize));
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
            .timeout(Duration::from_millis(cfg.request_timeout_ms))
            .build()
            .expect("build HTTP client"),
        endpoint: cfg.endpoint.trim_end_matches('/').to_string(),
        headers: map,
        max_requests: cfg.batch_max_requests.max(1),
        max_batch_bytes: cfg.batch_max_bytes.max(1),
        max_wait: Duration::from_millis(cfg.batch_max_wait_ms),
        metrics,
    };
    let join = tokio::spawn(worker.run());
    (
        ExportHandle {
            tx,
            budget,
            max_bytes,
        },
        ExportTask {
            stop: stop_tx,
            join,
        },
    )
}

struct Worker {
    rx: mpsc::Receiver<Queued>,
    stop: watch::Receiver<bool>,
    client: reqwest::Client,
    endpoint: String,
    headers: HeaderMap,
    max_requests: usize,
    max_batch_bytes: usize,
    max_wait: Duration,
    metrics: ExportMetrics,
}

/// Requests of one signal that the exporter sends in one HTTP request.
struct Pending {
    path: &'static str,
    parts: Vec<Bytes>,
    len: usize,
    /// The byte budget of all parts. Released after the send ends.
    permit: OwnedSemaphorePermit,
}

impl Pending {
    fn new(first: Queued) -> Self {
        Self {
            path: first.batch.path(),
            len: first.batch.body().len(),
            parts: vec![first.batch.body().clone()],
            permit: first.permit,
        }
    }

    fn push(&mut self, next: Queued) {
        self.len += next.batch.body().len();
        self.parts.push(next.batch.body().clone());
        self.permit.merge(next.permit);
    }

    /// Joins the parts into one body. The concatenation of encoded
    /// `Export*ServiceRequest` messages is one valid message, because the
    /// resource list is a repeated field. A single part is not copied.
    fn into_body(mut self) -> (&'static str, Bytes, OwnedSemaphorePermit) {
        let body = if self.parts.len() == 1 {
            self.parts.remove(0)
        } else {
            let mut joined = BytesMut::with_capacity(self.len);
            for part in &self.parts {
                joined.extend_from_slice(part);
            }
            joined.freeze()
        };
        (self.path, body, self.permit)
    }
}

fn retryable(status: StatusCode) -> bool {
    matches!(status.as_u16(), 429 | 502 | 503 | 504)
}

impl Worker {
    async fn run(mut self) {
        let mut carry: Option<Queued> = None;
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
    async fn drain(&mut self, mut carry: Option<Queued>) {
        self.rx.close();
        while let Some(first) = carry.take().or_else(|| self.rx.try_recv().ok()) {
            let batch = self.collect(first, &mut carry, false).await;
            self.send(batch).await;
        }
    }

    /// Merges queued requests of the same signal into `first`.
    /// A request of the other signal, or a request that would take the batch
    /// above `batch_max_bytes`, goes to `carry`.
    async fn collect(&mut self, first: Queued, carry: &mut Option<Queued>, wait: bool) -> Pending {
        let deadline = Instant::now() + self.max_wait;
        let mut batch = Pending::new(first);
        while batch.parts.len() < self.max_requests {
            let next = if wait {
                tokio::select! {
                    r = tokio::time::timeout_at(deadline, self.rx.recv()) => r.unwrap_or_default(),
                    _ = self.stop.changed() => None,
                }
            } else {
                self.rx.try_recv().ok()
            };
            let Some(next) = next else { break };
            if next.batch.path() != batch.path
                || batch.len + next.batch.body().len() > self.max_batch_bytes
            {
                *carry = Some(next);
                break;
            }
            batch.push(next);
        }
        batch
    }

    /// Encodes nothing: the body is already encoded. Every retry reuses the same `Bytes`.
    async fn send(&self, batch: Pending) {
        let (path, body, _permit) = batch.into_body();
        let url = format!("{}/{}", self.endpoint, path);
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
    use axum::extract::{OriginalUri, State};
    use axum::http::HeaderMap as AxumHeaders;
    use axum::routing::post;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::logs::v1::ResourceLogs;
    use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
    use prost::Message;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    type Seen = (String, Option<String>, Bytes);

    struct BackendState {
        tx: mpsc::UnboundedSender<Seen>,
        /// Status codes in answer order. The last one repeats when the script ends.
        script: Vec<u16>,
        calls: AtomicUsize,
        hang: bool,
    }

    async fn record(
        State(st): State<Arc<BackendState>>,
        OriginalUri(uri): OriginalUri,
        h: AxumHeaders,
        body: Bytes,
    ) -> StatusCode {
        let ct = h
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let _ = st.tx.send((uri.path().to_string(), ct, body));
        if st.hang {
            std::future::pending::<()>().await;
        }
        let i = st.calls.fetch_add(1, Ordering::SeqCst);
        let code = st.script[i.min(st.script.len() - 1)];
        StatusCode::from_u16(code).unwrap()
    }

    /// Fake backend on the real HTTP wire protocol. It records every request on the
    /// channel and answers with the scripted status codes. When `hang` is set, it never answers.
    async fn backend(script: Vec<u16>, hang: bool) -> (String, mpsc::UnboundedReceiver<Seen>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let state = Arc::new(BackendState {
            tx,
            script,
            calls: AtomicUsize::new(0),
            hang,
        });
        let app = Router::new()
            .route("/otlp/v1/logs", post(record))
            .route("/otlp/v1/traces", post(record))
            .with_state(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}/otlp"), rx)
    }

    /// Fake backend that answers 200. When `hang` is set, it never answers.
    async fn fake_backend(hang: bool) -> (String, mpsc::UnboundedReceiver<Seen>) {
        backend(vec![200], hang).await
    }

    /// The next request that the backend saw. Fails the test after 3 s.
    async fn next_request(seen: &mut mpsc::UnboundedReceiver<Seen>) -> Seen {
        tokio::time::timeout(Duration::from_secs(3), seen.recv())
            .await
            .expect("backend received a request")
            .unwrap()
    }

    fn cfg(endpoint: String) -> ExporterConfig {
        ExporterConfig {
            endpoint,
            headers_env: None,
            batch_max_requests: 1,
            batch_max_wait_ms: 10,
            batch_max_bytes: 4 * 1024 * 1024,
            request_timeout_ms: 10_000,
        }
    }

    const BIG: usize = 1 << 20;

    fn logs() -> Batch {
        Batch::Logs(Bytes::from(
            ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs::default()],
            }
            .encode_to_vec(),
        ))
    }

    /// One encoded request. The resource has a schema URL, so that the request is not empty.
    fn logs_with_schema(url: &str) -> Batch {
        Batch::Logs(Bytes::from(
            ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    schema_url: url.to_string(),
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
        ))
    }

    #[tokio::test]
    async fn batch_reaches_backend_with_otlp_path_and_content_type() {
        let (endpoint, mut seen) = fake_backend(false).await;
        let (handle, task) = spawn(&cfg(endpoint), vec![], 4, BIG, ExportMetrics::new());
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
        let (handle, _task) = spawn(&cfg(endpoint), vec![], capacity, BIG, ExportMetrics::new());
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

    #[tokio::test]
    async fn byte_budget_gives_queue_full_before_the_count_limit() {
        let (endpoint, mut seen) = fake_backend(true).await;
        // Room for 100 batches by count, but only for 3 by bytes.
        let item = logs_with_schema("0123456789");
        let size = match &item {
            Batch::Logs(b) | Batch::Traces(b) => b.len(),
        };
        let (handle, _task) = spawn(&cfg(endpoint), vec![], 100, size * 3, ExportMetrics::new());
        handle.try_enqueue(item).unwrap();
        tokio::time::timeout(Duration::from_secs(2), seen.recv())
            .await
            .expect("backend received the in-flight request");
        // The in-flight batch still holds its bytes: two more fit, the third does not.
        handle.try_enqueue(logs_with_schema("0123456789")).unwrap();
        handle.try_enqueue(logs_with_schema("0123456789")).unwrap();
        assert_eq!(
            handle.try_enqueue(logs_with_schema("0123456789")),
            Err(QueueFull)
        );
        assert_eq!(handle.depth(), 2);
        assert_eq!(handle.depth_bytes(), size * 3);
    }

    #[tokio::test]
    async fn merged_batch_stops_at_batch_max_bytes_and_stays_valid() {
        let (endpoint, mut seen) = fake_backend(false).await;
        let item = logs_with_schema("0123456789");
        let size = match &item {
            Batch::Logs(b) | Batch::Traces(b) => b.len(),
        };
        let mut c = cfg(endpoint);
        c.batch_max_requests = 10;
        c.batch_max_wait_ms = 300;
        c.batch_max_bytes = size * 2 + 1; // Two requests fit. A third does not.
        let (handle, task) = spawn(&c, vec![], 10, BIG, ExportMetrics::new());
        for _ in 0..3 {
            handle.try_enqueue(logs_with_schema("0123456789")).unwrap();
        }
        let (_, _, first) = tokio::time::timeout(Duration::from_secs(2), seen.recv())
            .await
            .expect("first request")
            .unwrap();
        let (_, _, second) = tokio::time::timeout(Duration::from_secs(2), seen.recv())
            .await
            .expect("second request")
            .unwrap();
        assert_eq!(first.len(), size * 2);
        assert_eq!(
            ExportLogsServiceRequest::decode(first)
                .unwrap()
                .resource_logs
                .len(),
            2
        );
        assert_eq!(
            ExportLogsServiceRequest::decode(second)
                .unwrap()
                .resource_logs
                .len(),
            1
        );
        task.shutdown(Duration::from_secs(1)).await;
    }

    fn traces_with_schema(url: &str) -> Batch {
        Batch::Traces(Bytes::from(
            ExportTraceServiceRequest {
                resource_spans: vec![ResourceSpans {
                    schema_url: url.to_string(),
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
        ))
    }

    fn body_len(b: &Batch) -> usize {
        b.body().len()
    }

    #[tokio::test]
    async fn retryable_status_then_success_delivers_the_batch_once() {
        let (endpoint, mut seen) = backend(vec![503, 200], false).await;
        let metrics = ExportMetrics::new();
        let (handle, task) = spawn(&cfg(endpoint), vec![], 4, BIG, metrics.clone());
        handle
            .try_enqueue(logs_with_schema("retry-then-success"))
            .unwrap();
        let (_, _, first) = next_request(&mut seen).await;
        let (_, _, second) = next_request(&mut seen).await;
        // The shutdown returns after the exporter finishes the batch.
        task.shutdown(Duration::from_secs(2)).await;
        assert_eq!(first, second);
        assert!(seen.try_recv().is_err(), "no third request");
        assert_eq!(metrics.dropped.get(), 0);
    }

    #[tokio::test]
    async fn non_retryable_status_drops_without_retry_and_counts() {
        let (endpoint, mut seen) = backend(vec![400], false).await;
        let metrics = ExportMetrics::new();
        let (handle, task) = spawn(&cfg(endpoint), vec![], 4, BIG, metrics.clone());
        handle.try_enqueue(logs()).unwrap();
        next_request(&mut seen).await;
        task.shutdown(Duration::from_secs(2)).await;
        assert!(seen.try_recv().is_err(), "no retry after a 400");
        assert_eq!(metrics.dropped.get(), 1);
    }

    /// The only test that waits for the real backoff: 100 + 200 + 400 + 800 ms.
    #[tokio::test]
    async fn exhausted_retries_drop_the_batch_and_release_the_byte_budget() {
        let (endpoint, mut seen) = backend(vec![503], false).await;
        let metrics = ExportMetrics::new();
        let item = logs_with_schema("exhausted");
        let size = body_len(&item);
        // The budget holds exactly one batch. A second batch fits only after the release.
        let (handle, task) = spawn(&cfg(endpoint), vec![], 4, size, metrics.clone());
        handle.try_enqueue(item).unwrap();
        assert_eq!(
            handle.try_enqueue(logs_with_schema("exhausted")),
            Err(QueueFull)
        );
        for _ in 0..MAX_ATTEMPTS {
            next_request(&mut seen).await;
        }
        // Wait until the exporter releases the budget. The drop counter is set before that.
        let released = tokio::time::timeout(
            Duration::from_secs(3),
            Arc::clone(&handle.budget).acquire_many_owned(size as u32),
        )
        .await
        .expect("byte budget is released after the drop")
        .unwrap();
        assert_eq!(metrics.dropped.get(), 1);
        assert!(seen.try_recv().is_err(), "no sixth attempt");
        drop(released);
        handle
            .try_enqueue(logs_with_schema("exhausted"))
            .expect("the queue accepts a batch that needs the released budget");
        task.shutdown(Duration::from_millis(100)).await;
    }

    /// A backend that accepts the connection and never answers must not wedge the exporter.
    #[tokio::test]
    async fn backend_that_never_answers_times_out_then_drops_and_releases_the_budget() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/otlp", listener.local_addr().unwrap());
        let (conn_tx, mut conns) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            // Holds every accepted socket open and never reads or writes.
            while let Ok((sock, _)) = listener.accept().await {
                let _ = conn_tx.send(sock);
            }
        });
        let mut c = cfg(endpoint);
        c.request_timeout_ms = 100;
        let metrics = ExportMetrics::new();
        let item = logs_with_schema("never-answers");
        let size = body_len(&item);
        let (handle, task) = spawn(&c, vec![], 4, size, metrics.clone());
        handle.try_enqueue(item).unwrap();
        // The attempts take 5 x 100 ms plus the backoff of 1.5 s.
        // Expected about 2 s (5 x 100 ms timeouts plus 1.5 s backoff). The limit
        // only bounds a hang, so it leaves room for slow CI runners.
        let _released = tokio::time::timeout(
            Duration::from_secs(10),
            Arc::clone(&handle.budget).acquire_many_owned(size as u32),
        )
        .await
        .expect("byte budget is released after the timeouts")
        .unwrap();
        assert_eq!(metrics.dropped.get(), 1);
        let mut attempts = 0;
        while conns.try_recv().is_ok() {
            attempts += 1;
        }
        assert_eq!(attempts, MAX_ATTEMPTS, "every attempt reached the backend");
        task.shutdown(Duration::from_millis(100)).await;
    }

    #[tokio::test]
    async fn logs_and_traces_are_never_merged_into_one_request() {
        let (endpoint, mut seen) = backend(vec![200], false).await;
        let mut c = cfg(endpoint);
        c.batch_max_requests = 10;
        c.batch_max_wait_ms = 50;
        let (handle, task) = spawn(&c, vec![], 4, BIG, ExportMetrics::new());
        // The exporter does not run before the first await, so it sees both batches queued.
        handle.try_enqueue(logs_with_schema("signal-logs")).unwrap();
        handle
            .try_enqueue(traces_with_schema("signal-traces"))
            .unwrap();
        let (logs_path, _, logs_body) = next_request(&mut seen).await;
        let (traces_path, _, traces_body) = next_request(&mut seen).await;
        assert_eq!(logs_path, "/otlp/v1/logs");
        assert_eq!(traces_path, "/otlp/v1/traces");
        let logs = ExportLogsServiceRequest::decode(logs_body).unwrap();
        assert_eq!(logs.resource_logs.len(), 1);
        assert_eq!(logs.resource_logs[0].schema_url, "signal-logs");
        let traces = ExportTraceServiceRequest::decode(traces_body).unwrap();
        assert_eq!(traces.resource_spans.len(), 1);
        assert_eq!(traces.resource_spans[0].schema_url, "signal-traces");
        task.shutdown(Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn a_lone_request_is_flushed_after_batch_max_wait() {
        let (endpoint, mut seen) = backend(vec![200], false).await;
        let mut c = cfg(endpoint);
        c.batch_max_requests = 1000; // The count limit never fires.
        c.batch_max_wait_ms = 200;
        let (handle, task) = spawn(&c, vec![], 4, BIG, ExportMetrics::new());
        let start = Instant::now();
        handle.try_enqueue(logs()).unwrap();
        let (_, _, body) = next_request(&mut seen).await;
        // The exporter holds the request for the batch window, then sends it alone.
        assert!(start.elapsed() >= Duration::from_millis(200));
        assert_eq!(
            ExportLogsServiceRequest::decode(body)
                .unwrap()
                .resource_logs
                .len(),
            1
        );
        task.shutdown(Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn shutdown_delivers_queued_batches() {
        let (endpoint, mut seen) = backend(vec![200], false).await;
        let mut c = cfg(endpoint);
        c.batch_max_requests = 10;
        c.batch_max_wait_ms = 1000;
        let (handle, task) = spawn(&c, vec![], 4, BIG, ExportMetrics::new());
        for name in ["drain-0", "drain-1", "drain-2"] {
            handle.try_enqueue(logs_with_schema(name)).unwrap();
        }
        task.shutdown(Duration::from_secs(2)).await;
        // Each send ended before the shutdown returned, so every request is on the channel.
        let mut delivered = Vec::new();
        while let Ok((_, _, body)) = seen.try_recv() {
            for rl in ExportLogsServiceRequest::decode(body)
                .unwrap()
                .resource_logs
            {
                delivered.push(rl.schema_url);
            }
        }
        delivered.sort();
        assert_eq!(delivered, ["drain-0", "drain-1", "drain-2"]);
    }

    #[tokio::test]
    async fn shutdown_returns_within_the_deadline_when_the_backend_hangs() {
        let (endpoint, mut seen) = fake_backend(true).await;
        let (handle, task) = spawn(&cfg(endpoint), vec![], 4, BIG, ExportMetrics::new());
        handle.try_enqueue(logs()).unwrap();
        // The request is in flight and the backend never answers.
        next_request(&mut seen).await;
        let start = Instant::now();
        tokio::time::timeout(
            Duration::from_secs(1),
            task.shutdown(Duration::from_millis(300)),
        )
        .await
        .expect("shutdown returned within 1 s");
        assert!(start.elapsed() >= Duration::from_millis(300));
    }
}
