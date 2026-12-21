#!/usr/bin/env bash
# Run one gateway (Huginn or the Python baseline) under loadgen with a null sink.
# Usage: bench/run.sh <huginn|baseline> <rate> <duration> [records] [connections]
set -euo pipefail

usage() {
  echo "usage: bench/run.sh <huginn|baseline> <rate> <duration> [records] [connections]" >&2
  exit 2
}

[ $# -ge 3 ] && [ $# -le 5 ] || usage
GATEWAY=$1
RATE=$2
DURATION=$3
RECORDS=${4:-}
CONNECTIONS=${5:-}
case "$GATEWAY" in huginn | baseline) ;; *) usage ;; esac

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"

GATEWAY_PORT=${BENCH_GATEWAY_PORT:-4318}
SINK_PORT=${BENCH_SINK_PORT:-14319}
STAMP=$(date +%Y%m%d-%H%M%S)
OUT="bench/results/${STAMP}-${GATEWAY}-${RATE}"
TMP=$(mktemp -d "${TMPDIR:-/tmp}/huginn-bench.XXXXXX")

SINK_PID=""
GW_LAUNCH_PID=""
GW_PID=""
SAMPLER_PID=""

cleanup() {
  trap - EXIT INT TERM
  local p
  for p in "$SAMPLER_PID" "$GW_PID" "$GW_LAUNCH_PID" "$SINK_PID"; do
    [ -n "$p" ] && kill "$p" 2>/dev/null || true
  done
  for p in "$GW_PID" "$GW_LAUNCH_PID" "$SINK_PID"; do
    [ -n "$p" ] && wait "$p" 2>/dev/null || true
  done
  rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

port_in_use() {
  if command -v lsof >/dev/null 2>&1; then
    lsof -nP -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1
  else
    nc -z 127.0.0.1 "$1" >/dev/null 2>&1
  fi
}
for port in "$GATEWAY_PORT" "$SINK_PORT"; do
  if port_in_use "$port"; then
    echo "port $port already has a listener; stop it or set BENCH_GATEWAY_PORT / BENCH_SINK_PORT" >&2
    exit 1
  fi
done

echo "== build =="
cargo build --release --locked

mkdir -p "$OUT"

# Temp config. Plain sed expressions without -i work with BSD and GNU sed.
sed \
  -e "s|^listen = .*|listen = \"127.0.0.1:${GATEWAY_PORT}\"|" \
  -e "s|^endpoint = .*|endpoint = \"http://127.0.0.1:${SINK_PORT}\"|" \
  -e "s|^records_per_second = .*|records_per_second = 10000000|" \
  -e "s|^burst = .*|burst = 20000000|" \
  huginn.example.toml >"$TMP/huginn.toml"

# The token goes only into the environment. Never print it.
BENCH_TOKEN=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
export HUGINN_TOKEN_BILLING_API="$BENCH_TOKEN"
# loadgen reads it from the environment, so it never appears in `ps`.
export HUGINN_LOADGEN_TOKEN="$BENCH_TOKEN"
export HUGINN_EXPORTER_HEADERS="x-bench=1"
export HUGINN_CONFIG="$TMP/huginn.toml"

echo "== start nullsink =="
target/release/nullsink --listen "127.0.0.1:${SINK_PORT}" >"$OUT/nullsink.log" 2>&1 &
SINK_PID=$!

echo "== start $GATEWAY =="
if [ "$GATEWAY" = huginn ]; then
  target/release/huginn >"$OUT/gateway.log" 2>&1 &
else
  uv run --project baseline/python baseline/python/huginn_baseline.py >"$OUT/gateway.log" 2>&1 &
fi
GW_LAUNCH_PID=$!

wait_healthy() {
  local url=$1 i
  for i in $(seq 1 120); do
    if curl -fsS -o /dev/null "$url" 2>/dev/null; then return 0; fi
    kill -0 "$GW_LAUNCH_PID" 2>/dev/null || break
    kill -0 "$SINK_PID" 2>/dev/null || break
    sleep 0.5
  done
  return 1
}

if ! wait_healthy "http://127.0.0.1:${GATEWAY_PORT}/healthz"; then
  echo "gateway did not become healthy; see $OUT/gateway.log" >&2
  exit 1
fi

# The sink and the started gateway must still run. A failed bind ends the process.
kill -0 "$SINK_PID" 2>/dev/null || { echo "nullsink exited; see $OUT/nullsink.log" >&2; exit 1; }
kill -0 "$GW_LAUNCH_PID" 2>/dev/null || { echo "gateway exited; see $OUT/gateway.log" >&2; exit 1; }

# List a process and all its descendants.
descendants() {
  local c
  echo "$1"
  for c in $(pgrep -P "$1" || true); do descendants "$c"; done
}

# Resolve the gateway process itself, not the uv or shell wrapper.
resolve_pid() {
  if [ "$GATEWAY" = huginn ]; then
    echo "$GW_LAUNCH_PID"
  else
    local p pick=""
    for p in $(descendants "$GW_LAUNCH_PID"); do
      case "$(ps -o comm= -p "$p" 2>/dev/null | tr 'A-Z' 'a-z')" in
        *python*) pick=$p ;;
      esac
    done
    echo "${pick:-$GW_LAUNCH_PID}"
  fi
}
GW_PID=$(resolve_pid)
[ -n "$GW_PID" ] || { echo "cannot find the gateway process" >&2; exit 1; }
echo "gateway pid: $GW_PID"

echo "elapsed_s,rss_kb,cpu_pct" >"$OUT/resources.csv"
sample() {
  local line
  line=$(ps -o rss=,%cpu= -p "$GW_PID" 2>/dev/null) || return 1
  [ -n "$line" ] || return 1
  # shellcheck disable=SC2086
  set -- $line
  echo "$(($(date +%s) - T0)),$1,$2" >>"$OUT/resources.csv"
}
T0=$(date +%s)
(
  while sample; do sleep 1; done
) &
SAMPLER_PID=$!

# Cumulative CPU seconds of a process (ps "time" is [[HH:]MM:]SS[.ss] on macOS and Linux).
cpu_seconds() {
  ps -o time= -p "$1" 2>/dev/null | awk -F: '{ s = 0; for (i = 1; i <= NF; i++) s = s * 60 + $i; printf "%.2f", s }'
}
GW_CPU0=$(cpu_seconds "$GW_PID")

echo "== loadgen =="
LG_ARGS=(--url "http://127.0.0.1:${GATEWAY_PORT}/v1/logs"
  --rate "$RATE" --duration "$DURATION" --out "$OUT/latency.csv")
[ -z "$RECORDS" ] || LG_ARGS+=(--records "$RECORDS")
[ -z "$CONNECTIONS" ] || LG_ARGS+=(--connections "$CONNECTIONS")
LG_STATUS=0
# /usr/bin/time -p reports the loadgen's own CPU, so a saturated load generator is visible.
/usr/bin/time -p bash -c '"$@" >"$0" 2>&1' "$OUT/loadgen.txt" target/release/loadgen "${LG_ARGS[@]}" \
  2>"$OUT/loadgen.time" || LG_STATUS=$?
GW_CPU1=$(cpu_seconds "$GW_PID")
cat "$OUT/loadgen.txt"

# Let the gateway drain its queue, then take a final sample.
sleep 2
sample || true
kill "$SAMPLER_PID" 2>/dev/null || true
wait "$SAMPLER_PID" 2>/dev/null || true
SAMPLER_PID=""

SINK_STATS=$(curl -fsS "http://127.0.0.1:${SINK_PORT}/stats" || echo "unavailable")

{
  echo "gateway: $GATEWAY"
  echo "rate: $RATE  duration: $DURATION  records: ${RECORDS:-default}  connections: ${CONNECTIONS:-default}"
  echo "loadgen exit status: $LG_STATUS"
  echo "--- loadgen ---"
  cat "$OUT/loadgen.txt"
  echo "--- resources ---"
  awk -F, 'NR > 1 {
      if ($2 > peak) peak = $2
      last = $2; cpu += $3; n++
    }
    END {
      if (n == 0) { print "no samples"; exit }
      printf "peak_rss_mib: %.1f\nfinal_rss_mib: %.1f\nmean_cpu_pct: %.1f\nsamples: %d\n", peak / 1024, last / 1024, cpu / n, n
    }' "$OUT/resources.csv"
  awk -v c0="$GW_CPU0" -v c1="$GW_CPU1" '$1 == "real" { r = $2 } $1 == "user" { u = $2 } $1 == "sys" { y = $2 }
    END {
      if (r > 0) {
        printf "gateway_cpu_pct: %.1f\n", (c1 - c0) * 100 / r
        printf "loadgen_cpu_pct: %.1f\n", (u + y) * 100 / r
      }
    }' "$OUT/loadgen.time"
  echo "--- nullsink ---"
  echo "$SINK_STATS"
} >"$OUT/summary.txt"

echo "== summary =="
cat "$OUT/summary.txt"
echo "results: $OUT"
exit "$LG_STATUS"
