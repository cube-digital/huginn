# Huginn - Agent Instructions

## Project Context
Huginn is an OTLP/HTTP telemetry gateway written in Rust. Company services send traces and logs to Huginn with the standard OpenTelemetry SDK. Huginn identifies the project by token, enforces per-project quotas, redacts email addresses, and forwards the data to an OTLP backend (Grafana). It keeps no durable data: telemetry is best-effort, and delivery is at-least-once.

Huginn is also the first outside adopter of the central CI platform `cube-digital/heimdall`, and a measured comparison of Rust against a minimal Python baseline. Design: `docs/relay/designs/2026-12-07-huginn.md`.

## Tech Stack
- Rust 2024 edition, stable toolchain. tokio, axum, prost, opentelemetry-proto, reqwest (rustls), prometheus-client.
- Python 3.13 with uv and aiohttp, only in `baseline/python/` (never deployed).
- CI through Heimdall reusable workflows (`.github/workflows/*.yml`).

## Project Structure
- `src/config.rs`: `huginn.toml` loading, tokens and exporter headers from environment variables.
- `src/tenant.rs`: token to project mapping, constant-time comparison.
- `src/admission.rs`: per-project token buckets.
- `src/pipeline.rs`: email redaction and the `huginn.project` resource attribute.
- `src/export.rs`: bounded queue (count and bytes), batcher, OTLP/HTTP exporter with retry.
- `src/server.rs`: HTTP routes, check order, response codes, metrics, health.
- `src/main.rs`: startup and graceful shutdown.
- `src/bin/loadgen.rs`: open-loop load generator with coordinated-omission correction.
- `src/bin/nullsink.rs`: discard-everything OTLP backend for benchmarks.
- `tests/ingest.rs`: end-to-end acceptance scenarios against a fake backend.
- `baseline/python/`: the comparison gateway. `bench/`: benchmark runner.

## High-Risk Areas
- Token handling (`src/tenant.rs`, `src/config.rs`, `src/server.rs`): comparison must stay constant-time; a token must never reach a log line, error message, metric label or loadgen output.
- Tenant isolation (`src/admission.rs`, `src/pipeline.rs`): one project must never consume another project's quota or label data as another project (`huginn.project` must be replaced, never appended).
- Redaction coverage (`src/pipeline.rs`): every string the plan lists must be redacted; non-string values must stay unchanged.
- Memory bounds (`src/export.rs`, `src/server.rs`): every buffer on the request and export path must be bounded by count and bytes; a stalled backend must produce 429, never growth. Permits and byte budgets must be released on every path.
- Benchmark fairness (`baseline/python/`, `bench/`): the baseline must do the same work per request as Huginn. A change to Huginn's per-request work needs the same change in the baseline.

## Coding Rules
- No `unsafe`. No new dependency without a permissive license that is in `deny.toml` and `.github/policies/dependency-review.yml`.
- Response codes are a contract: 200, 400, 401, 413, 415, 429 with `Retry-After: 5`.
- Metric names use the prefix `huginn_`.
- Errors that concern a secret name the environment variable, never the value.

## Testing Expectations
Unit tests live in `#[cfg(test)]` modules next to the code. End-to-end scenarios live in `tests/ingest.rs`. The Python baseline has its own tests in `baseline/python/tests/`. A behavior change needs a test that fails without it.

## Local Verification
```sh
cargo fmt --all --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --locked --all-features
cargo deny check
(cd baseline/python && uv run --group dev pytest -q)
```

## PR Review Expectations
Prioritize, in order: token leaks and constant-time comparison; tenant isolation; unbounded memory on the request or export path; redaction gaps; response-code contract changes; benchmark fairness drift between Huginn and the baseline. Style issues that `cargo fmt` or `clippy` would catch are not review findings.
