# Threat model, loophole review and test evidence

Method: (1) enumerate how each layer can be abused or can fail; (2) fix by design; (3) write a test that fails if the
fix is removed; (4) **verify that claim by mutation** (below); (5) list what remains open.

## Abuse and failure matrix

| # | Threat / loophole | Mitigation | Evidence (test) |
|---|---|---|---|
| 1 | Oversized body (memory DoS) | `DefaultBodyLimit` 4 MiB → 413 | `oversize_body_is_413_and_server_survives` |
| 2 | Millions of tiny points in one request | `max_points_per_request` → 413 (text and JSON) | `too_many_points_is_413` |
| 3 | Malformed / non-UTF-8 / deeply nested JSON / numeric overflow | strict parsers; always 400, never 500/panic | `malformed_requests_are_400_never_500` (14 cases) |
| 4 | NaN/±Inf poisoning the detector or the compressed store | rejected at validation; detector also ignores non-finite input | `non_finite_values_never_reach_the_engine`, `non_finite_input_never_panics_or_poisons` |
| 5 | Hostile series names (injection into logs/metrics/JSON, huge names) | charset `[A-Za-z0-9_.:/-]`, ≤200 B; names are never used as file paths | `hostile_series_names_are_rejected` |
| 6 | **Future timestamp locks a series out** (`last_ts` pinned in 2100 ⇒ all real data "out of order") | reject `ts > now + skew` (default 1 h) and negatives | `far_future_timestamp_cannot_lock_out_a_series` |
| 7 | Cardinality bomb (unbounded series ⇒ OOM) | global cap (per-shard share); existing series keep working | `cardinality_cap_bounds_memory`, `cardinality_bomb_over_http` |
| 8 | Unbounded growth per series | `retain_chunks` bound | `retention_bounds_memory_per_series` |
| 9 | Unbounded WAL growth | atomic compaction at `wal_max_bytes`; anti-thrash guard (`next_compact_at`) | `wal_compaction_bounds_disk_and_survives_restart` (thrash guard itself: **not** tested, see gaps) |
| 10 | Overload ⇒ unbounded queues/latency | bounded queues + `try_send` ⇒ 429 + Retry-After; in-flight limiter ⇒ 503 | `backpressure_sheds_load_instead_of_growing`, `saturation_yields_429_with_retry_after_and_no_5xx`, `inflight_limiter_sheds_with_503_and_recovers`; overload benchmark: 0×5xx |
| 11 | Retry storms double-counting data | idempotent by strictly-increasing timestamps | `retries_are_idempotent`; crash loop: 280 duplicate points rejected |
| 12 | Crash mid-write leaves a torn WAL | CRC framing; torn tail truncated at every cut point | `torn_tail_at_every_cut_point_recovers_a_prefix` (every byte offset), `crash_at_arbitrary_byte_recovers_a_consistent_prefix`, 40× SIGKILL loop |
| 13 | **Mid-log corruption silently dropping valid later data** | hard error unless `VIGIL_WAL_RECOVERY=truncate` | `mid_log_corruption_is_a_hard_error_unless_overridden` |
| 14 | Absurd length field ⇒ giant allocation on replay | `MAX_FRAME` = 64 MiB cap before allocating | `absurd_length_does_not_allocate` |
| 15 | Wrong/foreign file as WAL | magic header check | `wrong_magic_rejected` |
| 16 | **Failed fsync followed by "carry on" ("fsyncgate")** | fail-stop: shard rejects writes until restart; `/readyz` red | `failstop.rs` (fault-injected append *and* fsync; stays down even after the fault clears; restart keeps durable prefix) |
| 17 | Shard count changed between restarts strands series in wrong WAL | `meta.json` pin; refuse to start | `shard_count_change_is_refused` |
| 18 | Two processes on one data dir | LOCK + PID liveness; reclaim stale and own-PID (container PID 1 repeats) | `data_dir_lock_blocks_a_second_live_process_but_not_a_stale_one` |
| 19 | Corrupt/truncated compressed chunks | total decoder (no panic on garbage) | `truncated_input_does_not_panic`, `garbage_input_does_not_panic` |
| 20 | Codec bugs on odd floats (NaN payloads, -0.0, ±Inf, i64 extremes) | bit-exact round trip | proptest `prop_roundtrip_arbitrary` (512 cases, arbitrary i64/f64 bit patterns), `edge_values_roundtrip` |
| 21 | Replay re-firing historical alerts / non-deterministic state | alerts suppressed on replay; detectors deterministic | `clean_restart_preserves_everything_and_does_not_replay_alerts`, `deterministic_given_seed_and_input` |
| 22 | Races between writers/readers/backpressure | single-owner shards; exactly-once check under 8 writers + 3 readers, queue cap 4 | `concurrent_writers_readers_no_loss_no_dup_in_order` |
| 23 | Idle/half-open connections starving service | async accept; real traffic still served with 300 idle + 1 half-sent request | `idle_connections_do_not_starve_real_traffic` (see gap: no in-process timeouts) |

## Do the tests actually bite? Mutation check
Twelve deliberate bugs were injected one at a time (`python3 scripts/mutation.py <ids>`; originals are restored after each); each must make the suite fail.

| Mutant | Caught by |
|---|---|
| WAL: skip CRC verification | `bit_flip_in_last_frame…`, `mid_log_corruption…` |
| WAL: treat mid-log corruption as torn tail | `mid_log_corruption…` |
| Engine: drop future-timestamp guard | `far_future_timestamp_cannot_lock_out_a_series` |
| Engine: allow duplicate timestamps (`<=` → `<`) | `retries_are_idempotent`, `out_of_order…`, `concurrent_writers…` |
| Engine: no fail-stop after WAL error | `wal_errors_fail_closed…` |
| HTTP: remove body limit | `oversize_body_is_413…` |
| Gorilla: break XOR window reuse | 3 codec tests incl. both proptests |
| Engine: no shard-count pin | `shard_count_change_is_refused` |
| Engine: no cardinality cap | `cardinality_cap_bounds_memory` |
| Detector: no winsorisation | `detects_level_shift_then_rebases` |
| Engine: replay re-emits alerts | `clean_restart…does_not_replay_alerts` |
| Engine: retention never trims | `retention_bounds_memory_per_series` |

**12 / 12 killed.** All 55 tests passed on their first run, which is why this check was done: a green suite is only evidence if it can go red.

## Known gaps (not fixed, not hidden)
1. **Power-loss durability is untested.** `SIGKILL` keeps the page cache. Correct fsync *ordering* (e.g. ack-before-fsync under `always`) cannot be caught by any test here; a mutant removing the `always` fsync would survive. Needs a power-fail/`dm-log-writes` harness.
2. **Compaction is stop-the-world per shard** (837 ms measured) ⇒ tail-latency spike every `wal_max_bytes` of ingest. Needs segmented WAL + incremental compaction. The anti-thrash guard has no test.
3. **No in-process auth, TLS, per-client rate limit or request/header timeouts** (slowloris). Terminate TLS and enforce timeouts/limits at a proxy. In-process, idle sockets are cheap but not bounded in count or time.
4. **Single node, no replication or backup tooling.**
5. **Disk-full during compaction** fail-stops the shard (safe) but the temp file is left until restart.
6. **`max_series` is enforced per shard share**: with skewed hashing, a hot shard can hit its share before the global total is reached.
7. **Out-of-order data is dropped**, not back-filled; clock-skewed producers lose points (counted in `vigil_points_rejected_total{reason="out_of_order"}`).
8. **Alert history is in memory** (ring of 2,048) and lost on restart.
9. Query decodes whole overlapping chunks and has no "last N" mode; very large ranges are slow (not benchmarked).
10. Supply chain: dependencies are pinned by `Cargo.lock`; `cargo audit` runs in CI but was **not run here** (no network access to the advisory DB).

## Bugs and flaws found during development (for honesty)
* `FrameBuilder::default()` produced an invalid (header-less) builder and `mem::take` would have panicked: found by code review before it ran.
* HST detector contributed nothing on the first benchmark (see ML.md): found by the threshold sweep.
* The first crash-loop test never killed mid-request: found by reading its own output (0 duplicates), then fixed.
* A YAML error in the CI workflow (unquoted colon): found by parsing it.
* Compaction pause: found only because the benchmark's *max* latency matched a log line.
