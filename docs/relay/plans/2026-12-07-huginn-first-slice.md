# Huginn first slice Plan

**Goal:** A running Huginn gateway that accepts OTLP/HTTP traces and logs per project, enforces quotas, redacts emails, applies bounded backpressure, and forwards to an OTLP/HTTP backend.
**Design:** docs/relay/designs/2026-12-07-huginn.md (draft, 2026-12-07, commit `447cb35`)
**Architecture:** One crate `huginn` with a library (`src/lib.rs`) and two binaries (`src/main.rs`, `src/bin/loadgen.rs`). Each component lives in its own module file. `server.rs` wires the components into an axum router. A bounded tokio channel connects the request path to the exporter task.

## Global Constraints

- Rust edition 2024. Stable toolchain. No `unsafe`.
- Heimdall CI runs `cargo fmt --all --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --locked --all-features`, `cargo deny check`. Every task must keep all four green.
- Only T0 changes `Cargo.toml` and `Cargo.lock`. If a later task needs a new dependency, stop and report it.
- Every new dependency must have a license in `deny.toml` `allow`. Use `rustls`, not OpenSSL.
- Tokens come only from environment variables. Never log a token.
- Metric names use the prefix `huginn_`.
- Response codes: 200, 400 (body does not decode), 401 (missing or unknown token), 413 (body above `max_body_bytes`), 415 (content type is not `application/x-protobuf`), 429 (tenant over quota or queue full, with header `Retry-After: 5`).

## Review Focus

- Memory must stay bounded when the backend is blocked. No unbounded `Vec`, channel, or retry buffer anywhere on the path.
- Token comparison must be constant-time. Token values must not appear in logs, errors, or metrics.
- One tenant over quota must not cause 429 for another tenant.
- Redaction must cover log bodies and string attributes on logs and spans. Redaction must not touch non-string values.
- Shutdown must stop accepting requests, then drain the queue for at most 5 s.

## Tasks

### T0: Dependencies and module scaffold
Add these dependencies with `cargo add` at their latest compatible versions:

- `tokio` features `rt-multi-thread`, `macros`, `sync`, `time`, `signal`, `net`
- `axum` (default features)
- `bytes`
- `prost`
- `opentelemetry-proto` features `gen-tonic-messages`, `trace`, `logs` (no `with-serde`)
- `reqwest` default-features off, features `rustls-tls`, `http2`
- `serde` feature `derive`
- `toml`
- `regex`
- `subtle`
- `prometheus-client`
- `tracing`, `tracing-subscriber` feature `env-filter`
- `hdrhistogram`
- `anyhow`, `thiserror`
- dev-dependencies: `tokio` feature `test-util`, `tower` feature `util`, `http-body-util`

Create `src/lib.rs`:

```rust
//! Huginn library. See docs/relay/designs/2026-12-07-huginn.md.
pub mod admission;
pub mod config;
pub mod export;
pub mod pipeline;
pub mod server;
pub mod tenant;
```

Create each module file (`src/admission.rs`, `src/config.rs`, `src/export.rs`, `src/pipeline.rs`, `src/server.rs`, `src/tenant.rs`) with one doc comment line `//! <module purpose>` and no code.

Create `huginn.example.toml`:

```toml
listen = "0.0.0.0:4318"
max_body_bytes = 4194304
queue_capacity = 1024

[exporter]
endpoint = "https://otlp-gateway.example.com/otlp"
headers_env = "HUGINN_EXPORTER_HEADERS"   # "k1=v1,k2=v2", same format as OTEL_EXPORTER_OTLP_HEADERS
batch_max_requests = 512
batch_max_wait_ms = 1000

[[tenant]]
name = "billing-api"
token_env = "HUGINN_TOKEN_BILLING_API"
records_per_second = 2000
burst = 4000
```

Run `cargo deny check`. If a license fails, add it to `deny.toml` `allow` only when it is permissive (MIT-like, BSD-like, Apache-like). Otherwise stop and report.

### T1: Configuration
In `src/config.rs` define `Config`, `ExporterConfig`, `TenantConfig` matching `huginn.example.toml`. Derive `serde::Deserialize`. Reject unknown fields (`#[serde(deny_unknown_fields)]`).

`pub fn load(path: &Path) -> anyhow::Result<Config>` reads and parses the file. `pub fn resolve_tokens(cfg: &Config, env: impl Fn(&str) -> Option<String>) -> anyhow::Result<Vec<(String, String)>>` returns `(tenant name, token)` pairs. It fails when a variable is missing or empty, or when two tenants share a name or a token. The error names the variable, never the value. Parse `headers_env` the same way: `pub fn exporter_headers(cfg: &Config, env: ...) -> anyhow::Result<Vec<(String, String)>>`; an absent variable gives an empty list.

Tests in the same file (`#[cfg(test)]`): example file parses; missing token variable fails with the variable name in the message and no token in it.

### T2: Tenants and admission
`src/tenant.rs`: `pub struct Tenants` built from `Vec<(String, String)>`. `pub fn resolve(&self, token: &[u8]) -> Option<TenantId>`. Compare against every token with `subtle::ConstantTimeEq`; do not return early. `TenantId` is a `u32` index plus a `name()` lookup.

`src/admission.rs`: one token bucket per tenant. `pub fn try_acquire(&self, tenant: TenantId, records: u32, now: Instant) -> bool`. Refill at `records_per_second`, cap at `burst`. A request with more records than `burst` is admitted only when the bucket is full, and then empties it (so huge batches are not rejected forever). Use a `Mutex` per bucket (one per tenant, not one global lock). Take `now` as a parameter so tests are deterministic.

Tests: unknown token → `None`; bucket refills over time; tenant A exhausted does not affect tenant B.

### T3: Redaction pipeline
`src/pipeline.rs`: `pub struct Pipeline` with `pub fn new() -> Self` and:

- `pub fn process_logs(&self, req: &mut ExportLogsServiceRequest, project: &str)`
- `pub fn process_traces(&self, req: &mut ExportTraceServiceRequest, project: &str)`

Each function returns the record or span count as `u32` so admission can use it. Redaction replaces every match of the email regex `(?i)[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}` with `<email>`. Apply it to string `AnyValue`s in log bodies, log attributes, span attributes, span event attributes, and nested arrays and kvlists. Leave non-string values unchanged. Add or overwrite resource attribute `huginn.project` with `project` on every resource.

Split counting from processing if needed: `pub fn count_logs(&ExportLogsServiceRequest) -> u32` and `pub fn count_spans(&ExportTraceServiceRequest) -> u32` are acceptable.

Tests: email in body and in nested kvlist is redacted, int attribute is unchanged, and `huginn.project` is set.

### T4: Bounded queue and exporter
`src/export.rs`:

```rust
pub enum Batch { Logs(ExportLogsServiceRequest), Traces(ExportTraceServiceRequest) }
pub struct ExportHandle { tx: tokio::sync::mpsc::Sender<Batch> }
impl ExportHandle {
    /// Err(Full) when the queue is full. Never awaits.
    pub fn try_enqueue(&self, b: Batch) -> Result<(), QueueFull>;
    pub fn depth_ratio(&self) -> f64; // used by /readyz
}
pub fn spawn(cfg: &ExporterConfig, headers: Vec<(String, String)>, capacity: usize, metrics: ExportMetrics) -> (ExportHandle, ExportTask);
```

The exporter task reads the channel. It merges up to `batch_max_requests` requests of the same signal, or waits up to `batch_max_wait_ms`. It sends `POST {endpoint}/v1/logs` or `/v1/traces` with `Content-Type: application/x-protobuf`. On 429, 502, 503, 504 or a connection error it retries with exponential backoff (100 ms, doubling, max 5 s, max 5 attempts), then drops the batch and increments `huginn_export_dropped_total`. Other 4xx: drop at once and count. While retrying, the task does not read the channel. This is how a slow backend fills the queue.

`ExportTask` exposes `async fn shutdown(self, deadline: Duration)`. It closes the channel and drains until the deadline.

Tests with a local axum fake backend on `127.0.0.1:0`: a batch arrives with the right path and content type; with the fake backend never responding, `try_enqueue` returns `Full` after `capacity` + in-flight items.

### T5: HTTP server and wiring
`src/server.rs`: `pub fn router(state: AppState) -> axum::Router` with:

- `POST /v1/logs`, `POST /v1/traces`. Order of checks: content type (415) → body size (413, use `DefaultBodyLimit::max(max_body_bytes)`) → token from header `x-huginn-token` (401) → decode with `prost::Message::decode` (400) → count records → admission (429) → pipeline → `try_enqueue` (429 when full) → 200 with an empty `Export*ServiceResponse` protobuf body.
- `GET /metrics` (prometheus-client text format). Counters: `huginn_requests_total{tenant,signal,code}`, `huginn_records_total{tenant,signal}`, `huginn_export_dropped_total`, gauge `huginn_queue_depth`. Unknown tenants use label `tenant="unknown"`.
- `GET /healthz` → 200. `GET /readyz` → 200 when queue depth ratio < 0.9, else 503.

`src/main.rs`: init `tracing-subscriber` from `RUST_LOG`, load config from `HUGINN_CONFIG` (default `./huginn.toml`), build state, serve, and on SIGTERM or Ctrl-C stop the listener and call `shutdown(Duration::from_secs(5))`.

Acceptance tests in `tests/ingest.rs` using the router with `tower::ServiceExt::oneshot` and a fake backend: scenarios 1–5 of the design (redacted delivery; 401 and 415; tenant A 429 while tenant B 200; queue full → 429 with `Retry-After: 5`; `/metrics` shows per-tenant counts).

### T6: Load generator
`src/bin/loadgen.rs`. CLI (parse `std::env::args` by hand; no new dependency): `--url`, `--token`, `--rate` (requests/s), `--duration` (s), `--records` (log records per request, default 50), `--connections` (default 64), `--out` (CSV path).

Open-loop: schedule request `i` at `start + i / rate`. Measure latency from the scheduled time, not from the send time (coordinated-omission correction). Record into one `hdrhistogram::Histogram<u64>` in microseconds. Each log body contains one email address so redaction does work. At the end print p50, p90, p99, p999, max, and counts per status code. Write the same to `--out` as CSV, one row per second plus a final summary row.

### T7: Container and usage docs
`Dockerfile`: build stage `rust:1-alpine` with `musl-dev`, `cargo build --release --locked --bin huginn`. Runtime stage `gcr.io/distroless/static-debian12:nonroot`. Copy only the binary. `EXPOSE 4318`. `ENTRYPOINT ["/huginn"]`.

`README.md`: what Huginn is (two sentences, link to the design), how a project connects (the three `OTEL_EXPORTER_OTLP_*` variables plus `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`), how to run locally with `huginn.example.toml`, how to run `loadgen`.

```relay-plan
{
  "slug": "huginn-first-slice",
  "suite": "cargo test --locked --all-features",
  "setup": "cargo fetch --locked",
  "tasks": [
    {
      "id": "T0", "title": "Dependencies and module scaffold", "tier": "cheap", "code": "complete", "risk": "low",
      "files": ["Cargo.toml", "Cargo.lock", "deny.toml", "src/lib.rs", "src/admission.rs", "src/config.rs", "src/export.rs", "src/pipeline.rs", "src/server.rs", "src/tenant.rs", "huginn.example.toml"],
      "deps": [],
      "behaviors": ["crate builds with all dependencies and empty modules"],
      "tests": 0,
      "done": "cargo clippy --all-targets --all-features -- -D warnings && cargo deny check"
    },
    {
      "id": "T1", "title": "Configuration", "tier": "mid", "code": "prose", "risk": "medium",
      "files": ["src/config.rs"], "deps": ["T0"],
      "behaviors": ["example config parses", "missing token variable fails without leaking a value"],
      "tests": 2,
      "done": "cargo test --locked --lib config"
    },
    {
      "id": "T2", "title": "Tenants and admission", "tier": "mid", "code": "prose", "risk": "high",
      "files": ["src/tenant.rs", "src/admission.rs"], "deps": ["T0"],
      "behaviors": ["unknown token resolves to none", "bucket refills over time", "one tenant over quota does not affect another"],
      "tests": 3,
      "done": "cargo test --locked --lib tenant admission"
    },
    {
      "id": "T3", "title": "Redaction pipeline", "tier": "mid", "code": "prose", "risk": "high",
      "files": ["src/pipeline.rs"], "deps": ["T0"],
      "behaviors": ["emails in log bodies and nested string values become <email>", "non-string values are unchanged", "huginn.project resource attribute is set"],
      "tests": 3,
      "done": "cargo test --locked --lib pipeline"
    },
    {
      "id": "T4", "title": "Bounded queue and exporter", "tier": "strong", "code": "prose", "risk": "high",
      "files": ["src/export.rs"], "deps": ["T0", "T1"],
      "behaviors": ["batches reach the backend with the OTLP path and content type", "a stalled backend fills the queue and try_enqueue returns Full"],
      "tests": 2,
      "done": "cargo test --locked --lib export"
    },
    {
      "id": "T5", "title": "HTTP server and wiring", "tier": "strong", "code": "prose", "risk": "high",
      "files": ["src/server.rs", "src/main.rs", "tests/ingest.rs"], "deps": ["T1", "T2", "T3", "T4"],
      "behaviors": ["valid request is redacted and delivered", "401 for unknown token and 415 for wrong content type", "tenant over quota gets 429 while another tenant gets 200", "full queue gives 429 with Retry-After 5", "/metrics shows per-tenant counts"],
      "tests": 5,
      "done": "cargo test --locked --test ingest"
    },
    {
      "id": "T6", "title": "Load generator", "tier": "mid", "code": "prose", "risk": "low",
      "files": ["src/bin/loadgen.rs"], "deps": ["T0"],
      "behaviors": ["open-loop fixed-rate sender reports corrected latency percentiles"],
      "tests": 0,
      "done": "cargo clippy --locked --bin loadgen -- -D warnings"
    },
    {
      "id": "T7", "title": "Container and usage docs", "tier": "cheap", "code": "prose", "risk": "low",
      "files": ["Dockerfile", "README.md"], "deps": ["T5"],
      "behaviors": ["image builds a static huginn binary on distroless", "README shows how a project connects"],
      "tests": 0,
      "done": "test -f Dockerfile && grep -q OTEL_EXPORTER_OTLP_HEADERS README.md"
    }
  ]
}
```
