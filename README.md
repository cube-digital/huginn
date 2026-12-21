# Huginn

Huginn is an OTLP telemetry gateway written in Rust. It gives every project one endpoint for traces and logs, with per-project quotas and PII redaction. See the [design](docs/relay/designs/2026-12-07-huginn.md).

## Connect a project

Each project gets a token. The operator sets the token in the Huginn environment (see `huginn.example.toml`). The project sends the token in the `x-huginn-token` header. Set these variables in the project:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://huginn.internal:4318
OTEL_EXPORTER_OTLP_HEADERS=x-huginn-token=<project token>
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
```

Huginn accepts `POST /v1/traces` and `POST /v1/logs` with content type `application/x-protobuf`. Response codes:

| Code | Meaning |
|------|---------|
| 200 | Accepted. |
| 400 | The body does not decode. |
| 401 | The token is missing or unknown. |
| 413 | The body is larger than `max_body_bytes`. |
| 415 | The content type is not `application/x-protobuf`. |
| 429 | Too many requests are in flight (`max_in_flight`), the tenant is over quota, or the queue is full (by count or by bytes). The response has `Retry-After: 5`. |

Other endpoints: `GET /metrics` (Prometheus), `GET /healthz`, `GET /readyz`.

## Run locally

```sh
cp huginn.example.toml huginn.toml
export HUGINN_TOKEN_BILLING_API=dev-token
export HUGINN_EXPORTER_HEADERS="authorization=Bearer%20backend-token"
HUGINN_CONFIG=./huginn.toml cargo run --release --bin huginn
```

Edit `exporter.endpoint` in `huginn.toml` to point to your backend. Huginn reads the config path from `HUGINN_CONFIG` (default `./huginn.toml`). Each `token_env` and the `headers_env` name an environment variable. Tokens come only from the environment. The `headers_env` value has the format `k1=v1,k2=v2`. Huginn percent-decodes the values (`%20` is a space), as in `OTEL_EXPORTER_OTLP_HEADERS`. A bad `%` escape stops the start. The error names the variable, not the value.

Docker:

```sh
docker build -t huginn:dev .
docker run --rm -p 4318:4318 -v "$PWD/huginn.toml:/huginn.toml:ro" \
  -e HUGINN_CONFIG=/huginn.toml -e HUGINN_TOKEN_BILLING_API=dev-token \
  -e HUGINN_EXPORTER_HEADERS="authorization=Bearer%20backend-token" huginn:dev
```

The image uses a static musl binary on `gcr.io/distroless/static-debian12:nonroot`.

## Load generator

`loadgen` sends synthetic OTLP load to Huginn and writes the measured latency.

```sh
HUGINN_LOADGEN_TOKEN=dev-token cargo run --release --bin loadgen -- \
  --url http://127.0.0.1:4318/v1/logs \
  --rate 1000 --duration 30 --records 10 --connections 8 --out result.csv
```

| Option | Meaning |
|--------|---------|
| `--url` | Target ingest URL. |
| `--token` | Project token. Prefer the `HUGINN_LOADGEN_TOKEN` environment variable: an argument is visible to other local users in `ps`. The flag wins when both are set. |
| `--rate` | Requests per second. |
| `--duration` | Test length in seconds. |
| `--records` | Records in each request. |
| `--connections` | Limit of requests in flight. |
| `--out` | Output file for the result (CSV). |

## Metrics

`huginn_requests_total` (by tenant, signal, code), `huginn_records_total` (by tenant, signal), `huginn_export_dropped_total`, `huginn_queue_depth`.

## Known limits of the first slice

- `huginn_export_dropped_total` counts batches, not requests.
- Each export HTTP request has a time limit, `exporter.request_timeout_ms` (default 10000). A timeout counts as a failed attempt. The exporter retries up to 5 times, then drops the batch and releases its bytes.
- A request that is rejected because the queue is full still spends the tenant's quota.
- Memory is bounded in three places. Huginn buffers at most `max_in_flight` x `max_body_bytes` of request bodies (default 256 x 4 MiB). It decodes each body, so a decoded request can use more memory than its wire size. The export queue and the batch in flight hold at most `queue_max_bytes` of encoded data (default 64 MiB). The exporter adds one copy of a merged batch, up to `batch_max_bytes` (default 4 MiB). Set these values below the container memory limit.
- A request with an unknown token gets 401 before Huginn reads the body.
- Queued data is lost when Huginn restarts. Telemetry is best-effort.
- The OTLP/HTTP port serves HTTP/1.1 only. OpenTelemetry SDKs use HTTP/1.1 for OTLP/HTTP by default. Huginn does not accept HTTP/2 on this port.
- Shutdown waits at most 5 s for open connections. In-flight requests finish and idle keep-alive connections close. Then shutdown waits at most 5 s for the export queue. A client that stalls a request cannot delay shutdown past the first 5 s.
- Only the resource attribute `huginn.project` is authoritative. A client can still set `huginn.project` on scope or record attributes.

## CI

CI runs through `cube-digital/heimdall` `rust-ci.yml@v1`. That workflow runs `cargo fmt`, `cargo clippy`, `cargo test` and `cargo deny check`. It requires `deny.toml`.
