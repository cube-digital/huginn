#!/usr/bin/env bash
# Memory per connection: start one gateway, then hold N idle keep-alive
# connections for each N and record the gateway's RSS.
# Usage: bench/connections.sh <huginn|baseline> <count>...
# Writes bench/results/connections.csv (appends).
set -euo pipefail

[ $# -ge 2 ] || { echo "usage: bench/connections.sh <huginn|baseline> <count>..." >&2; exit 2; }
GATEWAY=$1
shift
case "$GATEWAY" in huginn | baseline) ;; *) echo "unknown gateway" >&2; exit 2 ;; esac

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
PORT=${BENCH_GATEWAY_PORT:-4318}
SINK_PORT=${BENCH_SINK_PORT:-14319}
TMP=$(mktemp -d "${TMPDIR:-/tmp}/huginn-conn.XXXXXX")
CSV=bench/results/connections.csv
mkdir -p bench/results
[ -f "$CSV" ] || echo "gateway,connections,footprint_mib,delta_mib,kib_per_connection" >"$CSV"
ulimit -n 65536

SINK_PID="" GW_LAUNCH_PID="" HOLD_PID=""
cleanup() {
  for p in "$HOLD_PID" "$GW_LAUNCH_PID" "$SINK_PID"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  pkill -P "${GW_LAUNCH_PID:-0}" 2>/dev/null || true
  rm -rf "$TMP"
}
trap cleanup EXIT

sed -e "s|^listen = .*|listen = \"127.0.0.1:${PORT}\"|" \
    -e "s|^endpoint = .*|endpoint = \"http://127.0.0.1:${SINK_PORT}\"|" \
    huginn.example.toml >"$TMP/huginn.toml"
export HUGINN_CONFIG="$TMP/huginn.toml"
HUGINN_TOKEN_BILLING_API=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
export HUGINN_TOKEN_BILLING_API

target/release/nullsink --listen "127.0.0.1:${SINK_PORT}" >/dev/null 2>&1 &
SINK_PID=$!
if [ "$GATEWAY" = huginn ]; then
  "${HUGINN_BIN:-target/release/huginn}" >/dev/null 2>&1 &
else
  baseline/python/.venv/bin/python baseline/python/huginn_baseline.py >/dev/null 2>&1 &
fi
GW_LAUNCH_PID=$!
for _ in $(seq 1 60); do curl -fsS -o /dev/null "http://127.0.0.1:${PORT}/healthz" 2>/dev/null && break; sleep 0.5; done

# Memory in MiB. macOS: physical footprint from vmmap (counts compressed pages,
# unlike RSS, which drops when macOS compresses idle memory). Linux: RSS.
rss_mib() {
  if command -v vmmap >/dev/null 2>&1; then
    vmmap --summary "$GW_LAUNCH_PID" 2>/dev/null | awk '/^Physical footprint:/ {
      v = $3; u = substr(v, length(v)); n = substr(v, 1, length(v) - 1)
      if (u == "G") n *= 1024; else if (u == "K") n /= 1024
      printf "%.1f", n; exit }'
  else
    ps -o rss= -p "$GW_LAUNCH_PID" | awk '{ printf "%.1f", $1 / 1024 }'
  fi
}
sleep 2
BASE=$(rss_mib)
echo "$GATEWAY,0,$BASE,0,0" | tee -a "$CSV"

for N in "$@"; do
  python3 -I bench/hold_connections.py 127.0.0.1 "$PORT" "$N" >"$TMP/hold.out" 2>&1 &
  HOLD_PID=$!
  for _ in $(seq 1 240); do grep -q "^held" "$TMP/hold.out" 2>/dev/null && break; kill -0 "$HOLD_PID" 2>/dev/null || break; sleep 0.5; done
  grep -q "^held" "$TMP/hold.out" || { echo "holder failed at $N: $(tail -1 "$TMP/hold.out")" >&2; exit 1; }
  sleep 3
  R=$(rss_mib)
  awk -v g="$GATEWAY" -v n="$N" -v r="$R" -v b="$BASE" \
    'BEGIN { d = r - b; printf "%s,%d,%.1f,%.1f,%.1f\n", g, n, r, d, d * 1024 / n }' | tee -a "$CSV"
  kill "$HOLD_PID" 2>/dev/null || true
  wait "$HOLD_PID" 2>/dev/null || true
  HOLD_PID=""
  # Closed client sockets sit in TIME_WAIT (30 s on macOS) and hold ephemeral
  # ports; about 16k exist, so wait before opening the next batch.
  sleep 35
done
