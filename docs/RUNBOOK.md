# Runbook

All commands assume Prometheus metrics from `/metrics` and logs on stdout.

## <a id="down"></a>Vigil is down / not ready
1. `curl -s :8080/healthz` (process alive?) and `/readyz` (ready?). Not ready right after start = WAL replay in progress
   (≈1.2 s per 13 M points measured); Kubernetes `startupProbe` allows 5 minutes.
2. Logs: `wal replayed`, `recovery complete`. A startup failure prints `startup failed: …` and exits 1 (see below).
3. `startup failed: … locked by live process N` → another instance owns the data dir. Do not delete `LOCK` while `N` is alive.
4. `startup failed: … created with N shards but VIGIL_SHARDS=M` → restore the original `VIGIL_SHARDS`. Resharding is unsupported.
5. `startup failed: WAL corrupt at offset X with valid-looking data after it` → media damage. **Stop.** Copy the data dir aside, then either restore from backup,
   or accept the loss of everything after offset X with `VIGIL_WAL_RECOVERY=truncate`. (A *torn tail* after a crash is handled automatically and logged as `truncated_bytes`.)

## <a id="shard-failed"></a>Alert `VigilShardFailedClosed` (a WAL I/O error)
Meaning: an append, `fdatasync` or compaction failed; the shard now rejects writes (503) to avoid acknowledging data that is not durable. Reads still work.
1. Check disk: `df -h`, `dmesg | tail`, volume health.
2. Fix the cause (free space, replace volume). **Do not try to resume in place.**
3. Restart the process/pod. Recovery replays the durable prefix; clients retrying their last batches is safe (duplicates are dropped).

## High write latency / `VigilWriteP99High`
* `vigil_fsync_seconds` p99 high ⇒ storage; consider `interval:100` (loses ≤100 ms on power loss) if you currently use `always`.
* Periodic spikes of ~hundreds of ms ⇒ WAL compaction (`vigil_wal_compactions_total`, log `wal compacted … took_ms`). Mitigate by raising `VIGIL_WAL_MAX_MB` (fewer, larger compactions) or lowering `VIGIL_RETAIN_CHUNKS`.
* `vigil_queue_depth` high / `VigilLoadShedding` ⇒ CPU-bound; add cores and shards (new data dir) or shard clients across instances.

## Cardinality alert
`vigil_points_rejected_total{reason="cardinality"}` increasing ⇒ a producer is minting series names (e.g. a request ID in the name). Fix the producer; raise `VIGIL_MAX_SERIES` only if legitimate (≈2 KB detector+chunk state per series plus chunks).

## Backup / restore
Stop writes (or accept a fuzzy copy), snapshot the data volume (the WAL files are self-describing and replayable; a copy taken mid-write recovers like a crash).
Restore = put the files back with the *same shard count*, start Vigil.

## Planned shutdown
`SIGTERM` → stops accepting, drains queues, fsyncs, exits 0. Allow ≥ 30 s (`stop_grace_period`, `terminationGracePeriodSeconds: 60`).
