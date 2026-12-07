# Python baseline Plan

**Goal:** A deliberately minimal Python equivalent of Huginn, plus the tooling to load both under identical conditions, so every Huginn number has a comparison.
**Design:** docs/relay/designs/2026-12-07-huginn.md (implemented first slice, decision A3: Python baseline with aiohttp, 2026-12-07)
**Architecture:** One Python file under `baseline/python/` that implements the same HTTP contract, config file, quotas, redaction, bounded queue and exporter as Huginn, with idiomatic asyncio. A Rust `nullsink` binary is a backend that accepts and discards OTLP, so the backend is never the bottleneck. `bench/run.sh` runs the same loadgen against either gateway and saves the results.

## Global Constraints

- The baseline must be a fair comparison, not a strawman. Use the fast paths a competent Python developer would use: protobuf with its C (upb) backend, one compiled `re` pattern, `asyncio`, `aiohttp`. No Cython, no Rust extensions, no PyPy.
- "Deliberately minimal": one module, `baseline/python/huginn_baseline.py`, under 400 lines. No framework beyond aiohttp.
- The baseline must accept Huginn's `huginn.toml` unchanged (read with `tomllib`) and the same environment variables (`HUGINN_CONFIG`, each tenant `token_env`, `exporter.headers_env` with percent-decoded values).
- Same HTTP contract as Huginn, so `loadgen` works unchanged: `POST /v1/logs`, `POST /v1/traces`; check order 401 (token, before reading the body) → 415 → 413 → 400 → 429 (quota, in-flight, queue count or bytes; header `Retry-After: 5`) → 200 with an empty `Export*ServiceResponse` protobuf body. `GET /metrics`, `/healthz`, `/readyz` (503 when queue depth ratio ≥ 0.9).
- Same redaction regex and coverage as `src/pipeline.rs` (read it): log bodies, all attribute lists (resource, scope, log, span, span event, span link), nested arrays and kvlists, span name, span status message, event name, log event_name. Remove every `huginn.project` resource attribute, then add one.
- Python 3.13 managed by `uv`. Dependencies pinned in `baseline/python/uv.lock`.
- Tokens are never printed or logged.
- Rust changes keep all four Heimdall gates green: `cargo fmt --all --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --locked --all-features`, `cargo deny check`. No new Rust dependencies.

## Review Focus

- Fairness: the baseline does the same work per request as Huginn (decode, count, quota, redact, re-encode on export, batch merge). It must not skip work Huginn does, and must not do avoidable extra work.
- The baseline's queue is bounded by count and bytes, as in Huginn; a stalled backend gives 429, not memory growth.
- `bench/run.sh` gives both gateways the same config, rates, records per request, connections and sink.

## Tasks

### T1: Python baseline service
Create `baseline/python/pyproject.toml` (project `huginn-baseline`, `requires-python = ">=3.13"`, dependencies `aiohttp`, `opentelemetry-proto`, `protobuf`; dev group `pytest`, `pytest-aiohttp`) and run `uv lock` to create `baseline/python/uv.lock`. Add `.python-version` with `3.13`.

Create `baseline/python/huginn_baseline.py` implementing the Global Constraints:
- Config: load `HUGINN_CONFIG` (default `./huginn.toml`) with `tomllib`; same keys and defaults as `src/config.rs` (read it): `listen`, `max_body_bytes`, `queue_capacity`, `queue_max_bytes`, `max_in_flight`, `[exporter]` `endpoint`, `headers_env`, `batch_max_requests`, `batch_max_wait_ms`, `batch_max_bytes`, `[[tenant]]` `name`, `token_env`, `records_per_second`, `burst`.
- Token lookup with `hmac.compare_digest` against every token (no early return).
- Per-tenant token bucket, same refill and oversized-batch rule as `src/admission.rs`.
- In-flight counter (`max_in_flight`), `asyncio.Queue(maxsize=queue_capacity)` plus a byte budget (`queue_max_bytes`) counted on the encoded size; over either → 429.
- Exporter task: merge queued requests of one signal up to `batch_max_requests`, `batch_max_bytes`, or `batch_max_wait_ms`; POST encoded protobuf to `{endpoint}/v1/logs` or `/v1/traces`; retry 429/502/503/504/connection errors with backoff 100 ms doubling, max 5 s, 5 attempts; encode once per batch, not per retry; count drops.
- Metrics in Prometheus text format with the same names as Huginn (`huginn_requests_total{tenant,signal,code}`, `huginn_records_total{tenant,signal}`, `huginn_export_dropped_total`, `huginn_queue_depth`).
- CLI: `uv run huginn_baseline.py [--workers N]`. With N > 1, start N processes that each bind `listen` with `reuse_port=True` (per-process quotas, like per-instance quotas in Huginn). Default 1.
- Graceful shutdown on SIGTERM/SIGINT: stop accepting, drain the queue for at most 5 s.

Create `baseline/python/tests/test_baseline.py` with `pytest-aiohttp`: valid request is redacted and queued (inspect the queued payload); 401 for an unknown token before the body is read; 415 for a wrong content type; 429 with `Retry-After: 5` when the queue is full.

Create `baseline/python/README.md`: purpose (comparison only, never deployed), how to run, the fairness rules above, the `--workers` note (SO_REUSEPORT spreads connections on Linux; macOS does not balance them, so multi-worker numbers are only meaningful on Linux).

### T2: Null sink and bench runner
Create `src/bin/nullsink.rs`: an axum server on `--listen` (default `127.0.0.1:14319`) that accepts `POST /v1/logs` and `POST /v1/traces`, reads the body, counts requests and bytes in atomics, and returns 200 with an empty body. `GET /stats` returns `requests=<n> bytes=<n>`. No decoding. Use only existing dependencies.

Create `bench/run.sh` (bash, `set -euo pipefail`). Usage: `bench/run.sh <huginn|baseline> <rate> <duration> [records] [connections]`. It:
1. Builds release binaries (`cargo build --release --locked`).
2. Writes a temp config from `huginn.example.toml` with `exporter.endpoint = "http://127.0.0.1:14319"` and a tenant quota high enough not to limit (`records_per_second = 10000000`, `burst = 20000000`); generates a random token into an env var (never echoed).
3. Starts `nullsink`, then the chosen gateway (`target/release/huginn`, or `uv run --project baseline/python baseline/python/huginn_baseline.py`), waits for `/healthz`.
4. Samples the gateway's RSS and CPU every second into `bench/results/<timestamp>-<gateway>-<rate>/resources.csv` (`ps -o rss=,%cpu=` on the gateway PID, resolved with `pgrep`, not the wrapper shell).
5. Runs `target/release/loadgen` with the given arguments, `--out .../latency.csv`.
6. Writes `summary.txt` with loadgen's summary, peak and final RSS, mean CPU, and nullsink `/stats`. Stops both processes.

Create `bench/README.md`: what each file means, an example comparison command for both gateways, the caveat that loadgen, gateway and sink share one machine. Add `bench/results/` to `.gitignore`.

```relay-plan
{
  "slug": "python-baseline",
  "suite": "cargo test --locked --all-features",
  "setup": "cargo fetch --locked",
  "tasks": [
    {
      "id": "T1", "title": "Python baseline service", "tier": "mid", "code": "prose", "risk": "medium",
      "files": ["baseline/python/pyproject.toml", "baseline/python/uv.lock", "baseline/python/.python-version", "baseline/python/huginn_baseline.py", "baseline/python/tests/test_baseline.py", "baseline/python/README.md"],
      "deps": [],
      "behaviors": ["valid request is redacted and queued", "401 before body read for unknown token", "415 for wrong content type", "429 with Retry-After 5 when the queue is full"],
      "tests": 4,
      "done": "cd baseline/python && uv run --group dev pytest -q"
    },
    {
      "id": "T2", "title": "Null sink and bench runner", "tier": "mid", "code": "prose", "risk": "low",
      "files": ["src/bin/nullsink.rs", "bench/run.sh", "bench/README.md", ".gitignore"],
      "deps": [],
      "behaviors": ["nullsink accepts OTLP and reports counts", "bench/run.sh runs one gateway under loadgen and writes latency, resource and summary files"],
      "tests": 0,
      "done": "cargo clippy --locked --bin nullsink -- -D warnings && bash -n bench/run.sh"
    }
  ]
}
```
