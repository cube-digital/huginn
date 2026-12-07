# Huginn Python baseline

A minimal Python (aiohttp) equivalent of Huginn. It exists only to compare
performance with the Rust gateway. Never deploy it.

## Run

```sh
cd baseline/python
HUGINN_CONFIG=../../huginn.example.toml HUGINN_TOKEN_BILLING_API=secret \
  uv run huginn_baseline.py [--workers N]
```

It reads the same `huginn.toml` and the same environment variables as Huginn
(`HUGINN_CONFIG`, each tenant `token_env`, `exporter.headers_env` with
percent-decoded values). It has the same HTTP contract, so `loadgen` works
unchanged. Run the tests with `uv run --group dev pytest -q`.

## Fairness rules

The baseline must be a fair comparison, not a strawman.

- Protobuf uses the C (upb) backend. No Cython, no Rust extensions, no PyPy.
- One compiled `re` pattern does the redaction. The coverage matches `src/pipeline.rs`.
- `asyncio` and `aiohttp` only. No other framework.
- The exporter encodes once per batch, not per retry, and merges requests like Huginn.
- Python 3.13, managed by `uv`. Dependencies are pinned in `uv.lock`.

## `--workers`

With `N > 1`, the program starts N processes. Each process binds `listen` with
`SO_REUSEPORT`. Quotas, queues and metrics are per process, like per-instance
quotas in Huginn. On Linux, `SO_REUSEPORT` spreads connections across the
processes. macOS does not balance them. Multi-worker numbers are meaningful
only on Linux.
