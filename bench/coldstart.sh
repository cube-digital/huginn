#!/usr/bin/env bash
# Cold start: time from launch until /healthz answers 200, for the native
# process and for the container image of each gateway.
# Usage: bench/coldstart.sh [runs]   (default 5). Writes bench/results/coldstart.csv.
set -euo pipefail
RUNS=${1:-5}
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
PORT=4398
TMP=$(mktemp -d "${TMPDIR:-/tmp}/huginn-cold.XXXXXX")
trap 'rm -rf "$TMP"' EXIT
CSV=bench/results/coldstart.csv
mkdir -p bench/results
echo "gateway,mode,run,ms_to_healthy" >"$CSV"

sed -e "s|^listen = .*|listen = \"0.0.0.0:${PORT}\"|" huginn.example.toml >"$TMP/huginn.toml"
export HUGINN_TOKEN_BILLING_API=not-a-real-token

now_ms() { python3 -c 'import time; print(int(time.time() * 1000))'; }
wait_ms() {
  local t0=$1
  until curl -fsS -o /dev/null "http://127.0.0.1:${PORT}/healthz" 2>/dev/null; do sleep 0.005; done
  echo $(( $(now_ms) - t0 ))
}

for i in $(seq 1 "$RUNS"); do
  t0=$(now_ms); HUGINN_CONFIG="$TMP/huginn.toml" target/release/huginn >/dev/null 2>&1 & p=$!
  echo "huginn,native,$i,$(wait_ms "$t0")" | tee -a "$CSV"; kill "$p"; wait "$p" 2>/dev/null || true

  t0=$(now_ms); HUGINN_CONFIG="$TMP/huginn.toml" baseline/python/.venv/bin/python baseline/python/huginn_baseline.py >/dev/null 2>&1 & p=$!
  echo "baseline,native,$i,$(wait_ms "$t0")" | tee -a "$CSV"; kill "$p"; wait "$p" 2>/dev/null || true

  for img in huginn:bench huginn-baseline:bench; do
    name=$([ "$img" = huginn:bench ] && echo huginn || echo baseline)
    t0=$(now_ms)
    docker run -d --rm --name "cold-$name" -p "${PORT}:${PORT}" -v "$TMP/huginn.toml:/huginn.toml:ro" \
      -e HUGINN_CONFIG=/huginn.toml -e HUGINN_TOKEN_BILLING_API "$img" >/dev/null
    echo "$name,container,$i,$(wait_ms "$t0")" | tee -a "$CSV"
    docker stop -t 2 "cold-$name" >/dev/null
  done
done
