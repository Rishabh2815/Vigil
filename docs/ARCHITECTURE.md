# Architecture

## Goals and non-goals
**Goals:** correct and fast single-node ingest of metric points; anomaly verdicts in the write path (O(1)/point, no
training step); crash safety with honest guarantees; operable (metrics, probes, runbook); bounded memory under abuse.
**Non-goals:** replication/consensus, SQL, long-term downsampled storage, multi-tenant auth. See "Scaling & what this is not".

## Data path
1. **HTTP (axum).** Body cap (4 MiB default → 413), points-per-request cap (50k → 413), strict parsing (→ 400), in-flight
   limiter (semaphore → 503 + Retry-After).
2. **Validation** (`Engine::validate`): name `[A-Za-z0-9_.:/-]{1,200}`, finite value, `0 <= ts <= now + skew`.
3. **Routing.** `fnv1a(name) % shards`; one bounded `sync_channel` per shard; `try_send` only. A full queue is reported
   as `backpressured` and becomes HTTP 429. **Nothing blocks and no queue is unbounded.**
4. **Shard thread** (the only owner of its data): drains up to 64 messages, and for each point:
   per-series monotonic check → detector → Gorilla append → (if accepted) WAL frame. Then one `fdatasync` for the whole
   drained batch (**group commit**) per policy, then acks are released.
5. **Queries** are messages to the owning shard, so they are serialised with writes (read-your-writes after an ack, no locks).

## Key decisions and trade-offs

| Decision | Why | Cost |
|---|---|---|
| Shard-per-thread actors, no locks | no contention; deterministic per-series ordering; cache-friendly | one hot shard can bottleneck; cross-series queries need fan-out |
| Strictly increasing timestamp per series | makes retries **idempotent** (duplicate = out-of-order = dropped) and Gorilla chunks monotone | late/back-filled data is rejected |
| `try_send` + 429 instead of blocking | latency stays bounded; memory stays bounded; clients get a clear signal | clients must retry (safe, by idempotency) |
| WAL replay *is* the recovery path (no separate snapshot format) | one durable format to get right; detectors are deterministic so replay rebuilds their state exactly | start-up time grows with retained data (13 M points: 1.2 s) |
| Detector state not persisted | same as above | detectors re-warm after a *compaction + restart* (history trimmed) |
| Gorilla chunks of 240 points, bounded retention (`retain_chunks`) | bounded RAM per series; cheap range skipping via chunk min/max ts | retention is by point count, not wall time |
| Group commit fsync | one fsync amortised over many writers' points | ack latency ≥ one fsync under `always` |
| Fail-stop on WAL error | never ack data that might not be durable ("fsyncgate") | availability loss for that shard until restart |
| `meta.json` pins shard count | resharding would strand series in the wrong WAL | changing shards requires an offline migration (not implemented) |
| Hand-rolled lock-free metrics | zero allocation/locks on hot path; tiny dependency set | no label cardinality management beyond the fixed set |

## Durability model (what an ack means)
| `VIGIL_FSYNC` | Ack means | Survives `SIGKILL` | Survives power loss |
|---|---|---|---|
| `always` | on disk (`fdatasync` done) | yes | yes (to the extent the disk honours flushes) |
| `interval:N` (default 100 ms) | in the OS page cache | yes | loses ≤ N ms |
| `never` | in the OS page cache | yes | loses unsynced tail |

Recovery rules (`src/wal.rs`): a **torn tail** (partial or CRC-bad *last* frame) is truncated; corruption **followed by
valid data** is a hard startup error (media damage, not a crash) unless `VIGIL_WAL_RECOVERY=truncate`.
Compaction rewrites retained data to a temp file → fsync → atomic rename → fsync dir.

## Failure modes
| Failure | Behaviour |
|---|---|
| Process killed | restart replays WAL; torn tail truncated; acked data present (crash-loop tested) |
| Disk full / EIO on append, fsync or compaction | shard fail-stops, writes → 503, `/readyz` red, alert `VigilShardFailedClosed`; reads keep working |
| Queue full | 429 + `Retry-After`; `vigil_write_429_total`, `vigil_points_rejected_total{reason="backpressure"}` |
| Too many in-flight requests | 503 + `Retry-After` |
| Series explosion | new series rejected past `max_series` (`reason="cardinality"`); existing series unaffected |
| Far-future timestamp | rejected (otherwise it would lock the series out of all real data) |
| Two instances on one data dir | second refuses to start (LOCK file with PID liveness check; stale/own-PID locks are reclaimed, which matters because container PID 1 repeats) |
| Shard thread panic | release builds `panic=abort` → process exits → orchestrator restarts → WAL recovery |

## Observability
`/metrics` (Prometheus): ingest/reject counters by reason, 429/5xx, queue depth per shard, WAL bytes/fsyncs/compactions/errors,
fsync + write + query + shard-batch latency histograms, series, compressed bytes, in-flight, failed shards, alerts by kind.
`deploy/alerts.yml` has the paging/ticket rules; `deploy/grafana/dashboards/vigil.json` is provisioned automatically.
**Dogfooding:** every second the engine writes `vigil.self.{write_latency_ms,fsync_ms,ingest_points_per_sec,queue_depth}` into itself,
so its own latency regressions raise anomaly alerts through the same detectors.

## Scaling & what this is not
One process uses all cores via shards (measured on 1 vCPU only; **multi-core scaling is designed for but not measured here**).
Beyond one node, shard by series name across independent instances at the client/load balancer; there is no replication,
so durability across node loss requires volume snapshots/backups of the WAL directory. Adding Raft/replication
or a segmented, incremental compaction would be the next engineering steps (see Limitations in `THREAT_MODEL.md`).
