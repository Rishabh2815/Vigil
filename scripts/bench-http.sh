#!/usr/bin/env bash
# Runs a matrix of HTTP benchmarks against fresh servers. Output: one JSON line per config.
set -euo pipefail
BIN=${BIN:-./target/release}; ADDR=${ADDR:-127.0.0.1:18081}; SECS=${SECS:-8}
run() { # name, env..., -- loadargs...
  local name=$1; shift; local envs=(); while [ "$1" != "--" ]; do envs+=("$1"); shift; done; shift
  local dir; dir=$(mktemp -d /tmp/vigil-b.XXXXXX)
  env VIGIL_ADDR=$ADDR VIGIL_DATA_DIR=$dir VIGIL_WAL_MAX_MB=4096 "${envs[@]}" "$BIN/vigil" >"$dir/log" 2>&1 & local pid=$!
  for _ in $(seq 100); do curl -fs "http://$ADDR/readyz" >/dev/null 2>&1 && break; sleep 0.1; done
  printf '%s ' "$name"; "$BIN/vigil-load" --addr $ADDR --secs $SECS --json "$@"
  local m; m=$(curl -fs "http://$ADDR/metrics"); echo "   server: 429s=$(echo "$m" | awk '$1=="vigil_write_429_total"{print $2}') 5xx=$(echo "$m" | awk '$1=="vigil_write_5xx_total"{print $2}') queue_rejected_points=$(echo "$m" | awk '/reason="backpressure"/{print $2}') rss_mib=$(( $(awk '/VmRSS/{print $2}' /proc/$pid/status)/1024 ))"
  kill -TERM $pid; wait $pid || true; rm -rf "$dir"
}
run "fsync=interval:100 batch=500 conns=8   " VIGIL_FSYNC=interval:100 -- --conns 8 --batch 500 --series 2000
run "fsync=always       batch=500 conns=8   " VIGIL_FSYNC=always       -- --conns 8 --batch 500 --series 2000
run "fsync=never        batch=500 conns=8   " VIGIL_FSYNC=never        -- --conns 8 --batch 500 --series 2000
run "fsync=interval:100 batch=50  conns=32  " VIGIL_FSYNC=interval:100 -- --conns 32 --batch 50 --series 2000
run "OVERLOAD queue_cap=2 conns=128 batch=2000" VIGIL_QUEUE_CAP=2 VIGIL_FSYNC=always -- --conns 128 --batch 2000 --series 4000
