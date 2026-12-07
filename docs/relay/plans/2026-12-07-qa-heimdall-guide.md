# QA tests from the Heimdall guide Plan

**Goal:** Close the Tier 1 and Tier 2 gaps in `.github/testing/critical-test-plan.md` with tests written to `docs/heimdall/QA_TEST_GENERATION_GUIDE.md`.
**Design:** docs/relay/designs/2026-12-07-huginn.md (implemented first slice); test plan `.github/testing/critical-test-plan.md` (2026-12-07)
**Architecture:** Tests only. Each lane owns one set of files: exporter unit tests (`src/export.rs`), end-to-end HTTP tests (`tests/ingest.rs`), and config/admission unit tests (`src/config.rs`, `src/admission.rs`). Production code changes only when a test exposes a real bug, and then minimally.

## Global Constraints

- Follow the guide's Quality Bar for every test: it fails when the targeted behavior breaks (check by temporarily breaking the code, then restore it), passes in isolation and in any order, has no `sleep` in test code (wait on channels, `Notify`, or backend signals), uses only fake tokens, has a behavior-describing name, and does not duplicate an existing test.
- Extend existing conventions: unit tests in the module's `#[cfg(test)] mod tests`; end-to-end tests in `tests/ingest.rs` with its existing helpers (`tower::ServiceExt::oneshot`, the local axum fake backend). Reuse helpers; add new ones next to them.
- Use a fake OTLP backend speaking the real HTTP wire protocol (axum on `127.0.0.1:0`). Never mock `reqwest`.
- No new dependencies (dev or normal). `Cargo.toml` and `Cargo.lock` must not change.
- Production code changes are allowed only to fix a bug a test exposes. Report each such change. Do not refactor for testability; if a test is impossible without a production change, report it instead of writing the test.
- The exporter's real backoff (100 ms doubling, 5 attempts, about 1.5 s to exhaustion) may be awaited by at most one test; no test may exceed 3 s.
- All four Heimdall gates stay green: `cargo fmt --all --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --locked --all-features`, `cargo deny check`.

## Review Focus

- Each new test would actually fail if its behavior broke (no coverage theater, no testing the mock).
- No flakiness: no wall-clock sleeps in tests, no fixed ports, no order dependence.
- Token values never appear in test assertions' failure messages printed on success paths, and tests prove absence of tokens where they claim to.

## Tasks

### Q1: Exporter retry, batching and shutdown tests
In `src/export.rs` tests, using the existing fake backend helper (extend it to return a scripted sequence of status codes and to record every request):
1. `retryable_status_then_success_delivers_the_batch_once`: backend answers 503 then 200. Exactly two requests arrive with identical bodies; `huginn_export_dropped_total` stays 0.
2. `non_retryable_status_drops_without_retry_and_counts`: backend answers 400. Exactly one request arrives; dropped counter becomes 1.
3. `exhausted_retries_drop_the_batch_and_release_the_byte_budget`: backend always answers 503. After 5 attempts the dropped counter is 1, and the queue accepts a new batch whose size needs the released byte budget.
4. `logs_and_traces_are_never_merged_into_one_request`: enqueue a logs batch and a traces batch; two requests arrive at `/v1/logs` and `/v1/traces`, each decoding as its own type.
5. `a_lone_request_is_flushed_after_batch_max_wait`: with `batch_max_requests` large, one enqueued batch arrives without further enqueues (wait on the backend channel with a timeout well above `batch_max_wait_ms`).
6. `shutdown_delivers_queued_batches`: enqueue 3 batches, call `shutdown(Duration::from_secs(2))`; all 3 reach the backend (merged or not).
7. `shutdown_returns_within_the_deadline_when_the_backend_hangs`: hanging backend; `shutdown(Duration::from_millis(300))` returns in under 1 s.

### Q2: End-to-end contract and isolation tests
In `tests/ingest.rs`, using its existing router and fake backend helpers:
1. `missing_token_header_gets_401`.
2. `traces_are_redacted_end_to_end`: `POST /v1/traces` with an email in a span attribute, the span name, and an event name; the backend receives `<email>` in each and no `@`.
3. `spoofed_project_attribute_is_replaced_by_the_token_project`: a valid tenant-B request whose resource already carries `huginn.project = "tenant-a"` (and a second duplicate entry) arrives with exactly one `huginn.project = <tenant B>`.
4. `success_returns_an_empty_protobuf_export_response`: for logs and traces, status 200, `content-type: application/x-protobuf`, body decodes as the empty `Export*ServiceResponse`.
5. `tokens_never_appear_in_metrics_or_error_bodies`: send a request with a valid token, one with an unknown token, one malformed body; the `/metrics` text and every response body contain neither token string.
6. `readyz_reports_503_when_the_queue_is_nearly_full`: with a hanging backend and a small `queue_capacity`, `/readyz` is 200 when empty and 503 once depth ≥ 90 %.

### Q3: Config and admission tests
In `src/config.rs` tests:
1. Strengthen `missing_token_variable_fails_without_leaking_a_value` so it can fail: set one tenant's variable to a known fake value and leave another missing, then assert the error names the missing variable and contains neither fake value.
2. `duplicate_token_is_rejected_without_printing_it`: two tenants whose variables hold the same fake token; `resolve_tokens` fails, and the error contains neither the token nor fails silently.
3. `duplicate_tenant_name_is_rejected`.

In `src/admission.rs` tests:
4. `batch_larger_than_burst_is_admitted_only_when_the_bucket_is_full`: with `burst = 10`, a 25-record request is admitted when full, then rejected until the bucket refills to full again (drive `now` explicitly).

```relay-plan
{
  "slug": "qa-heimdall-guide",
  "suite": "cargo test --locked --all-features",
  "setup": "cargo fetch --locked",
  "tasks": [
    {
      "id": "Q1", "title": "Exporter retry, batching and shutdown tests", "tier": "strong", "code": "prose", "risk": "high",
      "files": ["src/export.rs"], "deps": [],
      "behaviors": ["retryable status then success delivers once", "non-retryable status drops without retry", "exhausted retries drop and release the byte budget", "logs and traces never merged", "lone request flushed after batch_max_wait", "shutdown delivers queued batches", "shutdown returns within the deadline on a hung backend"],
      "tests": 7,
      "done": "cargo test --locked --lib export"
    },
    {
      "id": "Q2", "title": "End-to-end contract and isolation tests", "tier": "mid", "code": "prose", "risk": "high",
      "files": ["tests/ingest.rs"], "deps": [],
      "behaviors": ["missing token header gets 401", "traces redacted end to end", "spoofed huginn.project replaced by the token's project", "200 returns an empty protobuf export response", "tokens never in metrics or error bodies", "readyz 503 when the queue is nearly full"],
      "tests": 6,
      "done": "cargo test --locked --test ingest"
    },
    {
      "id": "Q3", "title": "Config and admission tests", "tier": "mid", "code": "prose", "risk": "medium",
      "files": ["src/config.rs", "src/admission.rs"], "deps": [],
      "behaviors": ["missing-token test can fail", "duplicate token rejected without printing it", "duplicate tenant name rejected", "oversized batch admitted only when the bucket is full"],
      "tests": 4,
      "done": "cargo test --locked --lib config admission"
    }
  ]
}
```
