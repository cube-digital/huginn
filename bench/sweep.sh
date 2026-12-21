#!/usr/bin/env bash
# Run bench/run.sh for one gateway at several rates and collect one CSV row per run.
# Usage: bench/sweep.sh <huginn|baseline> <duration> <records> <connections> <label> <rate>...
# Environment passes through to the gateway (for example TOKIO_WORKER_THREADS=2).
set -euo pipefail

[ $# -ge 6 ] || { echo "usage: bench/sweep.sh <gateway> <duration> <records> <connections> <label> <rate>..." >&2; exit 2; }
GATEWAY=$1 DURATION=$2 RECORDS=$3 CONNECTIONS=$4 LABEL=$5
shift 5

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
CSV="bench/results/sweep-${LABEL}.csv"
mkdir -p bench/results
[ -f "$CSV" ] || echo "label,gateway,rate,duration,records,connections,requests,ok,non_ok,p50_us,p99_us,p999_us,max_us,peak_rss_mib,gateway_cpu_pct,loadgen_cpu_pct,results_dir" >"$CSV"

field() { awk -v k="$1" '$1 == k ":" || $1 == k { print $2; exit }' "$2"; }

for RATE in "$@"; do
  bench/run.sh "$GATEWAY" "$RATE" "$DURATION" "$RECORDS" "$CONNECTIONS" >/dev/null 2>&1 || true
  DIR=$(ls -dt bench/results/*-"$GATEWAY"-"$RATE" | head -1)
  S="$DIR/summary.txt"
  REQ=$(field requests "$S")
  OK=$(awk '/^status 200:/ { print $3 }' "$S")
  OK=${OK:-0}
  NONOK=$(( ${REQ:-0} - OK ))
  echo "$LABEL,$GATEWAY,$RATE,$DURATION,$RECORDS,$CONNECTIONS,${REQ:-0},$OK,$NONOK,$(field p50_us "$S"),$(field p99_us "$S"),$(field p999_us "$S"),$(field max_us "$S"),$(field peak_rss_mib "$S"),$(field gateway_cpu_pct "$S"),$(field loadgen_cpu_pct "$S"),$DIR" | tee -a "$CSV"
  sleep 2
done
