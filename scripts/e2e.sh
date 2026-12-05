#!/usr/bin/env bash
# End-to-end smoke + load + recovery test against the real release binary.
set -euo pipefail
BIN=${BIN:-./target/release}
ADDR=${ADDR:-127.0.0.1:18080}
DIR=$(mktemp -d /tmp/vigil-e2e.XXXXXX)
SECS=${SECS:-10}
export VIGIL_ADDR=$ADDR VIGIL_DATA_DIR=$DIR VIGIL_MAX_SERIES=${VIGIL_MAX_SERIES:-100000}

start() { "$BIN/vigil" >"$DIR/server.log" 2>&1 & PID=$!; for _ in $(seq 100); do curl -fs "http://$ADDR/readyz" >/dev/null 2>&1 && return 0; sleep 0.1; done; echo "server did not become ready"; cat "$DIR/server.log"; exit 1; }
metric() { curl -fs "http://$ADDR/metrics" | awk -v k="$1" '$1==k {print $2}'; }

echo "== start (fsync=${VIGIL_FSYNC:-interval:100}, shards=${VIGIL_SHARDS:-auto})"
start
echo "== load ${SECS}s"
"$BIN/vigil-load" --addr "$ADDR" --conns 8 --batch 500 --series 2000 --secs "$SECS" --readers 1

echo "== anomaly injection through the public API"
NOW=$(($(date +%s%3N) - 3600000))
{ for i in $(seq 0 599); do v=$(awk -v i=$i 'BEGIN{srand(i); printf "%.3f", 100 + 2*(rand()+rand()+rand()-1.5)}'); [ $i -eq 450 ] && v=190; echo "demo.latency_ms $((NOW + i*1000)) $v"; done; } > "$DIR/demo.txt"
curl -fs -X POST --data-binary @"$DIR/demo.txt" "http://$ADDR/api/v1/write"; echo
echo "alerts for demo.latency_ms:"; curl -fs "http://$ADDR/api/v1/anomalies?series=demo.latency_ms"; echo

echo "== metrics snapshot"
for m in vigil_points_accepted_total vigil_series vigil_chunk_bytes vigil_wal_bytes_total vigil_wal_fsyncs_total vigil_write_429_total vigil_write_5xx_total; do printf '%-34s %s\n' "$m" "$(metric $m)"; done
echo "write p50/p99 (server-side, bucket-interpolated) from histogram:"; curl -fs "http://$ADDR/metrics" | grep -E '^vigil_write_seconds_(sum|count)'
ACC=$(metric vigil_points_accepted_total); SER=$(metric vigil_series)
echo "self-monitor series present: $(curl -fs "http://$ADDR/api/v1/series?limit=10000" | tr ',' '\n' | grep -c 'vigil.self' || true)"
RSS=$(awk '/VmRSS/ {print $2}' /proc/$PID/status); echo "server RSS: $((RSS/1024)) MiB for $SER series / $ACC points"
WALSZ=$(du -sb "$DIR"/*.wal | awk '{s+=$1} END {print s}'); echo "WAL on disk: $((WALSZ/1024/1024)) MiB"

echo "== graceful shutdown (SIGTERM)"
kill -TERM $PID; wait $PID && echo "exit code 0" || echo "exit code $?"
tail -n 3 "$DIR/server.log"

echo "== restart + recovery"
T0=$(date +%s.%N); start; T1=$(date +%s.%N)
echo "ready after $(awk -v a=$T0 -v b=$T1 'BEGIN{printf "%.2f", b-a}') s; replayed_points=$(metric vigil_replayed_points) series=$(metric vigil_series)"
curl -fs "http://$ADDR/api/v1/query?series=demo.latency_ms&limit=3"; echo
echo "== kill -9 + recovery"
kill -9 $PID; wait $PID 2>/dev/null || true
start; echo "after SIGKILL: replayed_points=$(metric vigil_replayed_points) wal_truncated_bytes=$(metric vigil_wal_truncated_bytes) series=$(metric vigil_series)"
kill -TERM $PID; wait $PID || true
rm -rf "$DIR"
echo "== e2e OK"
