# Benchmark harness

This directory loads Huginn and the Python baseline under identical conditions.

## Files

- `run.sh`: runs one gateway under `loadgen`. Usage: `bench/run.sh <huginn|baseline> <rate> <duration> [records] [connections]`.
- `bench/results/<timestamp>-<gateway>-<rate>/`: output of one run. Git ignores this directory.
  - `latency.csv`: per-second and total latency from `loadgen`. Latency is measured from the scheduled send time.
  - `resources.csv`: gateway RSS (`rss_kb`) and `%cpu` (`cpu_pct`), sampled every second with `ps`.
  - `summary.txt`: the `loadgen` summary, peak and final RSS, mean CPU, and the nullsink counts.
  - `loadgen.txt`, `gateway.log`, `nullsink.log`: raw output of each process.
- `src/bin/nullsink.rs`: the export target. It accepts `POST /v1/logs` and `POST /v1/traces`, decodes nothing, and returns 200. `GET /stats` returns `requests=<n> bytes=<n>`. Default `--listen` is `127.0.0.1:14319`.

## What `run.sh` does

1. Builds release binaries with `cargo build --release --locked`.
2. Writes a temp config from `huginn.example.toml`. The exporter points at the nullsink. The tenant quota is `records_per_second = 10000000` and `burst = 20000000`, so it does not limit.
3. Generates a random token and passes it through the environment. The script never prints it. `loadgen` takes the token as a `--token` argument, so other local users can see it in `ps` during the run.
4. Starts the nullsink, then the gateway, and waits for `/healthz`.
5. Samples the gateway process (not the `uv` or shell wrapper) every second.
6. Runs `loadgen`, writes `summary.txt`, and stops all processes. Ctrl-C also stops them.

Both gateways use the same config and token variable. The baseline starts with `uv run --project baseline/python baseline/python/huginn_baseline.py`.

## Example comparison

```sh
bench/run.sh huginn 2000 30 50 64
bench/run.sh baseline 2000 30 50 64
```

Compare the two `summary.txt` files. Raise the rate until a gateway returns 429 or its latency grows.

## Caveats

- `loadgen`, the gateway and the nullsink share one machine. They compete for CPU and memory bandwidth. Treat the results as relative, not absolute.
- `ps` `%cpu` differs between macOS (decaying recent average) and Linux (average since process start). Compare runs on the same operating system only.
- Short runs measure start-up effects. Use a duration of 30 seconds or more for comparisons.
