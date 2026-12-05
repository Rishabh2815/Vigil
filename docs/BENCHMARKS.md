# Benchmarks

**Everything here was measured, on one machine, by the commands shown. Nothing is extrapolated.**

## Environment
* 1 vCPU (virtualised Intel Xeon), 4 GB RAM, ext4 on a virtio disk. **The load generator and the server share that one core.**
* Rust 1.89.0, `--release` (thin LTO, `panic=abort`). Loopback networking.
* Sandbox `fdatasync` latency (4 KiB append): **p50 0.085 ms, p99 0.129 ms**. This is far faster than typical cloud block storage (≈0.5–3 ms),
  so the `fsync=always` rows are *optimistic* for real disks.
* Because there is only one core, shard count was 1. **Multi-core scaling is not measured.**

## In-process (`./target/release/vigil-eval bench`)
```
cores available: 1

## Detector
2000000 points in 0.039s = 20 ns/point = 50.66 M points/s/core (3877 alerts)
state per series: 128 bytes

## Gorilla compression (chunks of 240 points; raw = 16 B/point)

| dataset | B/point | ratio |
|---|---|---|
| noisy float gauge, 1 s cadence               |   7.06 |   2.3x |
| noisy float gauge, +-20 ms timestamp jitter  |   8.04 |   2.0x |
| gauge rounded to 2 decimals                  |   7.05 |   2.3x |
| integer counter (monotone, small steps)      |   1.34 |  12.0x |
| constant value                               |   0.33 |  49.2x |

## In-process engine ingest (no HTTP)

| fsync policy | shards | points/s | p50 batch ms | p99 batch ms |
|---|---|---|---|---|
| never | 1 | 3875851 | 0.78 | 1.45 |
| interval:100ms | 1 | 3393842 | 0.77 | 2.17 |
| always (group commit) | 1 | 2857875 | 1.09 | 2.10 |
```
(Ingest rows include client-side point construction; batches are 1,000 points over 250 series ×4 timestamps, 4 concurrent writers, 4 s each.)

## HTTP (`SECS=8 bash scripts/bench-http.sh`)
Closed loop, keep-alive, line protocol. Latency is client-side per request (includes the load generator's CPU on the same core).
```
fsync=interval:100 batch=500 conns=8    {"batch":500,"conns":8,"duplicates_seen":0,"errors":0,"http_429":0,"points_accepted":11977500,"points_per_sec":1496250.8938852996,"read_ms":{"n":0,"p50":0.0,"p99":0.0},"secs":8.005007749,"series":2000,"write_ms":{"max":9.125,"p50":2.486,"p90":3.29,"p99":6.744,"p999":8.038},"write_requests_ok":23955}
   server: 429s=0 5xx=0 queue_rejected_points=0 rss_mib=109
fsync=always       batch=500 conns=8    {"batch":500,"conns":8,"duplicates_seen":0,"errors":0,"http_429":0,"points_accepted":10939000,"points_per_sec":1367256.8177388166,"read_ms":{"n":0,"p50":0.0,"p99":0.0},"secs":8.0006915,"series":2000,"write_ms":{"max":5.118,"p50":2.799,"p90":3.389,"p99":3.883,"p999":4.208},"write_requests_ok":21878}
   server: 429s=0 5xx=0 queue_rejected_points=0 rss_mib=101
fsync=never        batch=500 conns=8    {"batch":500,"conns":8,"duplicates_seen":0,"errors":0,"http_429":0,"points_accepted":12149000,"points_per_sec":1518446.9290713456,"read_ms":{"n":0,"p50":0.0,"p99":0.0},"secs":8.000938174,"series":2000,"write_ms":{"max":7.98,"p50":2.516,"p90":3.292,"p99":4.436,"p999":5.927},"write_requests_ok":24298}
   server: 429s=0 5xx=0 queue_rejected_points=0 rss_mib=109
fsync=interval:100 batch=50  conns=32   {"batch":50,"conns":32,"duplicates_seen":0,"errors":0,"http_429":0,"points_accepted":7513050,"points_per_sec":939009.7605650495,"read_ms":{"n":0,"p50":0.0,"p99":0.0},"secs":8.001035043,"series":2000,"write_ms":{"max":7.191,"p50":1.644,"p90":2.087,"p99":5.525,"p999":6.468},"write_requests_ok":150261}
   server: 429s=0 5xx=0 queue_rejected_points=0 rss_mib=72
OVERLOAD queue_cap=2 conns=128 batch=2000 {"batch":2000,"conns":128,"duplicates_seen":0,"errors":0,"http_429":12477,"points_accepted":8518000,"points_per_sec":1059096.6602492542,"read_ms":{"n":0,"p50":0.0,"p99":0.0},"secs":8.042703107,"series":4000,"write_ms":{"max":160.811,"p50":91.117,"p90":109.435,"p99":134.376,"p999":154.48},"write_requests_ok":4259}
   server: 429s=12477 5xx=0 queue_rejected_points=24954028 rss_mib=96
```
Reading the overload row (queue cap 2, 128 connections × 2,000-point batches): the engine **shed 12,477 requests with 429** (24.95 M points rejected, all retryable
idempotently), produced **zero 5xx and zero client errors**, kept RSS at 96 MiB, and still sustained ≈1.06 M points/s; latency rose to p50 91 ms because
clients queue behind a saturated core, which is the intended behaviour (bounded queue, explicit signal).

## End-to-end run (`bash scripts/e2e.sh`, 10 s, fsync=interval:100)
* 13,035,142 points / 2,005 series ingested at **1.30 M points/s**; write p50 2.60 ms, p99 7.22 ms, p99.9 9.28 ms; concurrent reader (200-point queries): p50 1.91 ms, p99 6.18 ms.
* **max write latency 840 ms = a WAL compaction**: the log shows `wal compacted ... took_ms=837` (268 MB → 181 MB). Compaction is stop-the-world per shard (known limitation).
* Server RSS 117 MiB; compressed chunks 87.3 MB (**6.7 B/point**); WAL on disk 211 MiB; self-monitor series present.
* SIGTERM: exit code 0, "clean shutdown complete". Restart: **ready in 1.2 s, 13,035,142 points replayed**. After `kill -9`: recovered, `wal_truncated_bytes=0`.

## Crash loop (`python3 scripts/chaos.py`)
40 `SIGKILL`s delivered by a timer thread at random instants (mid-request), `fsync=always`: **525,000 acknowledged points all present after every restart,
no holes, no reordering, no duplicates; 280 points from post-crash retries of in-flight batches were rejected idempotently** (they were durable but un-acked).
Also passed with `fsync=interval:100` (process kill does not lose page-cache data). *A first version of this test killed only between requests and so
never hit an in-flight request; that weakness was found by inspecting its own output (0 duplicates, 0 un-acked-durable) and fixed.*
`SIGKILL` cannot simulate power loss; see THREAT_MODEL.md.

## Not measured
Multi-core scaling · real-disk fsync behaviour · network (non-loopback) · multi-hour soak · very high cardinality (the 100k-series cap is enforced and tested, not benchmarked at the cap) ·
query performance on large ranges.
