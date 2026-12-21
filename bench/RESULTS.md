# Huginn vs Python baseline: first benchmark round

Date: 2026-12-21. Commit: `858d393` (main) plus the bench tools in this change.
Raw data: [`bench/data/2026-12-21/`](data/2026-12-21/). Every number below comes from those CSVs.

## Read this first

- **One machine.** Gateway, load generator and null sink all run on the same laptop: Apple M5, 10 cores (4 performance + 6 efficiency), 16 GB, macOS 26.7. Other Docker containers were running. Numbers show the relative difference between the two gateways under identical conditions, not production capacity.
- **Identical work.** Both gateways read the same `huginn.toml`, return the same response codes, decode, count, apply the same per-project quota, run the same email redaction, re-encode and batch to the same null sink. The baseline is Python 3.13, aiohttp, protobuf with its C (upb) backend, one process (the GIL means one core). Huginn is Rust 1.98, tokio, default worker threads (10) unless stated.
- **Load.** `loadgen`: open loop, fixed rate, latency measured from each request's scheduled time (coordinated-omission correction). 50 log records per request (about 2.5 KB) unless stated. Every record contains an email address, so redaction always does work. 256 connections.
- **CPU** is cumulative CPU time divided by wall time (100 % = one core). Per-request CPU is not comparable across load levels on this machine: at low load macOS runs work on the slower efficiency cores. Compare CPU only at the same rate.
- **Runs** are 20 s for sweeps, 30 s for overload, 120 s for steady load. One run per point; no confidence intervals yet.

## Summary

| Brief point | Result | Verdict |
|---|---|---|
| 1. Flat tail latency | Same rate (4,000 req/s, 2 min): p99 **2.6 ms vs 6.8 ms**, p999 **12.5 ms vs 37 ms**, max 44 vs 97 ms | Huginn's tail is about 3× tighter. Neither spikes badly at this rate |
| 2. Multicore | Heavy requests (500 records): 1 thread 3,000 req/s, 2 threads 6,000 (**linear**), 4 threads about 10,000, 10 threads about 17,000. Python: 700 | Linear to 2 threads, then bent by the hardware (4 performance cores, shared with the load generator) |
| 3. CPU work inline | Redaction runs inline in both. Per core: one Huginn thread does **at least 5×** the baseline's work (40,000 vs about 8,000 req/s at 50 records; 3,000 vs 700 at 500 records) | Clear |
| 5. Memory per connection | Idle keep-alive: Huginn **30 KiB** per connection, baseline **9.5 KiB**. Huginn starts at 3 MiB, baseline at 37 MiB; they cross at about 1,500 connections | **Python wins** per idle connection in the current Huginn. See findings |
| 6. Overload | At 2× capacity the baseline queues: **p50 1.9 s**, almost no 429s. Huginn at 1.5× sheds 3.7 % with fast 429s, p50 1.8 ms | Huginn sheds predictably; the baseline degrades. Huginn at 2× could not be measured on one machine |
| 8. Footprint | Image **5.3 MB vs 65.3 MB** (compressed), 22.8 vs 277 MB on disk. Cold start to healthy: **41 ms vs 221 ms** native, 180 vs 605 ms in a container | 12× smaller, 3–5× faster start |
| 4, 7, 9 | Not in this round (zero-copy experiment, race-safety demo, 12–24 h soak) | To do |

## Capacity (50 records per request)

Capacity = highest tested rate with every request accepted and p99 ≤ 5 ms (20 s runs).

| Gateway | Capacity | Where it breaks | How it breaks |
|---|---|---|---|
| Baseline | about **5,000** req/s (250 k records/s) | 6,000: p99 14 ms; 8,000: p99 101 ms; 10,000: p50 1 s | Queues. Latency grows to seconds; almost nothing is rejected |
| Huginn (10 threads) | about **60,000** req/s (3 M records/s) | 80,000: 7 % rejected with 429, p50 1.8 ms | Sheds with 429. Beyond about 80,000 the load generator saturates (3+ cores) and results mix client and server effects |

Over a 2-minute run at 40,000 req/s Huginn rejected 0.1 % and p99 rose to 9.7 ms, so its clean *sustained* rate on this shared machine is somewhat below the 20 s figure.

## 1. Tail latency at the same rate (4,000 req/s, 120 s, 480,000 requests each)

| | p50 | p99 | p999 | max | Peak memory | CPU |
|---|---|---|---|---|---|---|
| Baseline | 1.7 ms | 6.8 ms | 37.4 ms | 96.8 ms | 54.7 MiB | 61 % |
| Huginn | 1.3 ms | 2.6 ms | 12.5 ms | 44.4 ms | 18.3 MiB | 53 % |

The baseline runs at about 80 % of its capacity here and Huginn at about 7 %, which is part of the gap. A soak at load (point 9) is the real test of "no GC spikes".

## 2. Scaling (500 records per request)

With 50 records per request, a single Huginn thread already outruns what the load generator can drive on the same machine (40,000 req/s clean at 73 % of one core), so scaling was measured with 500 records per request: 10× the work per request for the same client cost.

| Configuration | Clean at | Next tested rate |
|---|---|---|
| Baseline (1 process) | 700 | 1,000: p99 21 ms |
| Huginn, 1 thread | 3,000 | 5,000: p99 106 ms |
| Huginn, 2 threads | 6,000 | 10,000: p99 55 ms |
| Huginn, 4 threads | about 10,000 | 12,000: 0.9 % rejected, p99 102 ms |
| Huginn, 10 threads | about 17,000 | 20,000: 1.7 % rejected, p99 40 ms |

The grid is coarse, so each capacity is bracketed, not exact. A clean curve needs a dedicated Linux host with identical cores and a separate load machine. The Python baseline's `--workers N` (multi-process) mode was not measured: macOS does not spread `SO_REUSEPORT` connections across processes.

## 5. Memory per idle connection

Each connection sends one `GET /healthz` and stays open. Memory is the macOS physical footprint (`vmmap`), which counts compressed pages; plain RSS under-reported the idle Python process.

| | Idle | 1,000 connections | 10,000 connections | Per connection |
|---|---|---|---|---|
| Huginn | 2.7 MiB | 34.5 MiB | 296.6 MiB | about 30 KiB |
| Baseline | 36.7 MiB | 43.2 MiB | 129.0 MiB | about 9.5 KiB |

100,000 connections is not possible from one client address on macOS (about 16,000 ephemeral ports).

## 6. Overload (30 s at 1.5× and 2× each gateway's own capacity)

| Gateway | Rate | Accepted | 429 | p50 | p99 | Gateway CPU | Loadgen CPU |
|---|---|---|---|---|---|---|---|
| Baseline 1.5× | 7,500 | 100 % | 0 | 2.0 ms | 39 ms | 90 % | 21 % |
| Baseline 2× | 10,000 | 99.9 % | 164 | **1.9 s** | 3.4 s | 99 % | 26 % |
| Huginn 1.5× | 90,000 | 96.3 % | 99,064 | 1.8 ms | 21 ms | 395 % | 277 % |
| Huginn 2× | 120,000 | 26 % | 2.65 M | 1.6 s | 3.8 s | 457 % | 338 % |

The baseline's 2× result is its own behavior: it is at 99 % CPU while the load generator uses 26 %. Huginn's 2× result is not attributable to Huginn: the load generator uses 3.4 cores and falls behind its schedule, and the coordinated-omission correction counts that delay as latency.

## 8. Deployment footprint

| | Huginn | Baseline |
|---|---|---|
| Image, compressed | 5.3 MB | 65.3 MB |
| Image, on disk | 22.8 MB | 277 MB |
| Base image | `distroless/static` (static binary) | `python:3.13-slim` + venv |
| Native cold start, mean of 5 | 41 ms (36–54) | 221 ms (201–274) |
| Container cold start, mean of 5 | 180 ms (143–287) | 605 ms (550–778) |

Cold start is launch until `/healthz` returns 200, and includes about 20 ms of measurement overhead in every sample.

## Findings and follow-ups

1. **Huginn uses 3× more memory per idle connection than the baseline.** The cause is the HTTP server configuration, not the allocator: see the experiment below. Serving HTTP/1 only cuts it from 32 to 18.5 KiB per connection.
2. **More Huginn threads cost more CPU at the same rate.** At 40,000 req/s, Huginn with 1 thread used 73 % CPU and the load generator 52 %; with 10 threads, 219 % and 165 %. Cross-thread wake-ups on a shared machine are the likely cause. Worth checking on a dedicated host before choosing a production thread count.
3. **The load generator is the limit above about 60,000 req/s on one machine.** Overload at 2× and the scaling curve need a separate load machine.
4. **Python is closer per core than expected** (at least 5×, not 10×+), because its hot paths (protobuf decode/encode, regex) run in C. Huginn's advantage here comes from using all cores, its tail latency and its overload behavior more than from raw per-core speed.

## Experiment: memory per idle connection (follow-up to finding 1)

Branch `exp/conn-memory` (not merged) adds two switches: `HUGINN_EXP_SERVER=http1` serves with hyper's HTTP/1-only connection builder (`max_buf_size(8192)`, the minimum) instead of `axum::serve` (HTTP/1 + HTTP/2 auto-detection), and the cargo feature `mimalloc` swaps the allocator. Same method as section 5. Data: [`connections-experiment.csv`](data/2026-12-21/connections-experiment.csv).

| Allocator | Server | 1,000 connections | 10,000 connections | Per connection |
|---|---|---|---|---|
| system | axum default (auto HTTP/1 + HTTP/2) | 34.4 MiB | 318.4 MiB | 32.3 KiB |
| system | hyper HTTP/1 only | 21.7 MiB | 182.9 MiB | **18.5 KiB** |
| mimalloc | axum default | 36.0 MiB | 319.9 MiB | 32.3 KiB |
| mimalloc | hyper HTTP/1 only | 22.8 MiB | 188.3 MiB | 18.9 KiB |

- The allocator makes no difference. The HTTP/1+HTTP/2 auto builder costs about 14 KiB per connection.
- HTTP/1 only is still about 2× the baseline's 9.5 KiB. What remains is hyper's per-connection read and write buffers (about 8 KiB each, kept while idle; hyper does not allow a read buffer below 8 KiB). Python's asyncio holds no buffer between requests. Going lower would mean working around hyper.
- No throughput cost. 20 s runs at 50 records per request:

| Server | 40,000 req/s: p99 / rejected | 60,000 req/s: p99 / rejected | Peak memory at 60,000 |
|---|---|---|---|
| axum default | 3.8 ms / 0 | 3.5 ms / 1,045 | 26.3 MiB |
| HTTP/1 only | 3.4 ms / 0 | 3.2 ms / 0 | 24.1 MiB |

Trade-off: HTTP/1 only drops HTTP/2 on the OTLP/HTTP port. OpenTelemetry SDKs send OTLP/HTTP over HTTP/1.1 by default; OTLP/gRPC (HTTP/2) is a separate future listener (design decision D2), so nothing in use today needs HTTP/2 on this port. A production change also needs graceful shutdown that drains open connections (`hyper-util`'s `GracefulShutdown`), which the experiment does not implement.

## Reproduce

```sh
bench/sweep.sh baseline 20 50 256 capacity 1000 2000 3000 4000 5000 6000 7000 8000 10000 12000
bench/sweep.sh huginn 20 50 256 capacity 5000 10000 20000 30000 40000 60000 80000 100000 140000
bench/sweep.sh baseline 120 50 256 steady 4000
bench/sweep.sh huginn 120 50 256 steady 4000 40000
bench/sweep.sh baseline 30 50 256 overload 7500 10000
bench/sweep.sh huginn 30 50 256 overload 90000 120000
TOKIO_WORKER_THREADS=1 bench/sweep.sh huginn 20 500 256 heavy-t1 3000 5000 7000
bench/sweep.sh baseline 20 500 256 heavy-baseline 400 700 1000
bench/connections.sh huginn 1000 10000
bench/connections.sh baseline 1000 10000
docker build -t huginn:bench . && docker build -f bench/baseline.Dockerfile -t huginn-baseline:bench .
bench/coldstart.sh 5
```
