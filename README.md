# Vigil

Vigil is a small Rust time-series engine that keeps your metrics close, calls out weird behavior as it happens, and gives you a clear view with Prometheus and Grafana.

Under the hood, it ingests metrics over HTTP, stores them in Gorilla-compressed chunks behind a crash-safe WAL, runs an online ML detector on every point as it arrives, and watches *itself* with the same detectors. It is a single binary with no external runtime dependencies.

```
curl -X POST localhost:8080/api/v1/write --data-binary $'api.latency_ms 1796444555000 101.2\napi.latency_ms 1796444556000 190.0\n'
curl localhost:8080/api/v1/anomalies          # -> spike, z=80.6, expected=99.7
open http://localhost:8080/                   # live dashboard
```

## Why it is interesting

| | |
|---|---|
| **Online ML that earns its place** | Robust Holt forecaster + volatility-regime detector. Held-out **F1 0.985** vs 0.74 for the best rolling-σ baseline at the same false-positive rate (see [docs/ML.md](docs/ML.md)). A streaming isolation forest was implemented, benchmarked, **and rejected on the data**; the negative result is documented. |
| **Real storage engine** | Gorilla delta-of-delta/XOR codec (bit-exact for every `f64` bit pattern), CRC-framed WAL, torn-tail recovery, atomic compaction, bounded retention. |
| **Shard-per-core actors** | Each shard thread owns its series, WAL and detectors: no locks on the data path. Bounded queues shed load with `429 + Retry-After` instead of growing memory. |
| **Fail-stop on I/O errors** | A failed `fsync` is never retried ("fsyncgate"): the shard goes read-only, `/readyz` goes red, restart replays the durable prefix. |
| **Self-observing** | Prometheus metrics, Grafana dashboard, alert rules, structured logs, and the engine feeds its own latency/queue metrics through its own detectors (`vigil.self.*`). |
| **Adversarially tested** | 55 tests incl. byte-granularity crash-cut sweep, property tests, HTTP abuse tests, fault injection; a **mutation check (12/12 injected bugs caught)**; a 40×`SIGKILL` crash loop on the real binary. See [docs/THREAT_MODEL.md](docs/THREAT_MODEL.md). |

## Measured numbers (1 vCPU sandbox, loopback; full methodology in [docs/BENCHMARKS.md](docs/BENCHMARKS.md))

| | |
|---|---|
| HTTP ingest, `fsync=interval:100`, 8 conns × 500-pt batches | **1.50 M points/s**, write p50 2.5 ms / p99 6.7 ms |
| HTTP ingest, `fsync=always` (group commit) | 1.37 M points/s, p99 3.9 ms (sandbox fsync ≈ 0.09 ms; real disks are slower) |
| Overload (128 conns, queue cap 2) | 12,477 requests shed with 429, **0 × 5xx, 0 errors**, RSS flat at 96 MiB |
| Detector cost | 20 ns/point, 128 B/series |
| Compression | 7.1 B/pt noisy float gauge (2.3×), 1.3 B/pt counters (12×), 0.33 B/pt constant (49×) |
| Recovery | 13.0 M points replayed in 1.2 s; clean after `SIGKILL` |
| Crash loop | 40 `SIGKILL`s mid-request: 525,000 acked points all present, no holes/dupes |

These were measured on one virtual core shared by the server *and* the load generator. They are not extrapolated.

## Quick start

```bash
cargo run --release                      # :8080, data in ./data   (Rust >= 1.88)
docker compose up --build                # + Prometheus :9090 + Grafana :3000   (see "Not verified here")
docker compose --profile load up         # + synthetic load
make test | make e2e | make chaos | make bench | make eval
```

## Built-in dashboard

Open [http://localhost:8080/](http://localhost:8080/) after starting Vigil. The dashboard is served by the Vigil API itself and uses the same-origin API by default; use **API connection** in the sidebar to configure a separate API origin.

- **Overview** shows ingestion and active-series summaries, observed values and anomalies over time, event details, and engine metrics. Choose a series and time window to inspect its chart; filter or sort events and select a row to see detector context.
- **Anomalies** provides a dedicated, filterable list of retained detector events.
- **Metrics** lists active time series and lets you search and select a metric to inspect.
- The chart supports live refresh, selectable polling intervals, time-range controls, zoom, and event inspection. The dashboard does not change the write or query API contract.

## Deployment

`vercel.json` configures Vercel to build the repository with its container framework; the root `Dockerfile` runs the Vigil server on port `8080`. Link this repository to the intended Vercel project, configure the production port, then deploy:

```bash
vercel link
vercel env add PORT production   # enter 8080 when prompted
vercel --prod
```

Vercel deployment of the dashboard/server and deployment of the dashboard’s API origin are separate concerns. The browser calls `/metrics`, `/readyz`, `/api/v1/series`, `/api/v1/anomalies`, and `/api/v1/query` against the configured API origin. Same-origin is the default. For a separate Vigil API host, configure **API connection** in the dashboard and set that API deployment’s `VIGIL_CORS_ORIGIN` to the exact dashboard origin (for example, `https://vigil-akzg.vercel.app`). Verify `/readyz` returns `ready` and `/api/v1/series` returns Vigil JSON before using the host as the dashboard API origin; an HTTP 200 HTML page is not a successful API check.

When using Fly, set `app` in `fly.toml` to a Fly app you control before running `fly deploy`. The app must serve this repository’s Vigil container, not another site.

## Repository layout

- `src/`: Rust library, service binary, and command-line tools.
- `static/`: built-in web dashboard.
- `deploy/`: Prometheus, Grafana, and Kubernetes configuration; Fly settings are in the root `fly.toml`.
- `docs/`: architecture, ML, benchmarks, operations, and security notes. Start at [the docs index](docs/README.md).
- `scripts/`: end-to-end, chaos, mutation, and benchmark helpers.
- `tests/`: integration and failure-recovery tests.

## API

| | |
|---|---|
| `POST /api/v1/write` | Line protocol (`<series> <ts_ms> <value>` per line) or JSON `{"points":[{"s","t","v"}]}`. Returns `{accepted,out_of_order,cardinality,invalid,backpressured}`. `429`+`Retry-After` when queues are full. **Idempotent:** retrying a whole batch is safe. |
| `GET /api/v1/query?series=&from=&to=&limit=` | Points, oldest first. |
| `GET /api/v1/anomalies?limit=&series=` | Debounced incidents: kind (`spike`/`burst`/`level_shift`), value, expected, σ, z. |
| `GET /api/v1/series` · `/metrics` · `/healthz` · `/readyz` · `/` | Series list · Prometheus · liveness · readiness · dashboard. |

Configuration is environment-driven (`VIGIL_ADDR`, `VIGIL_DATA_DIR`, `VIGIL_SHARDS`, `VIGIL_FSYNC=always|interval:<ms>|never`,
`VIGIL_QUEUE_CAP`, `VIGIL_MAX_SERIES`, `VIGIL_CHUNK_POINTS`, `VIGIL_RETAIN_CHUNKS`, `VIGIL_WAL_MAX_MB`, `VIGIL_MAX_SKEW_SEC`,
`VIGIL_MAX_INFLIGHT`, `VIGIL_WAL_RECOVERY=strict|truncate`, `VIGIL_SELF_MONITOR`). Defaults are in `src/config.rs`.

## Architecture in one picture

```mermaid
flowchart LR
  C[clients] -->|"HTTP write"| H["axum: validate, limit, route"]
  H -->|"hash(series) % N, bounded queue, try_send"| SH
  subgraph SH["N shard threads (each owns its series, WAL, detectors)"]
    direction TB
    Q["drain up to 64 messages"] --> D["Holt + volatility detector per series"]
    D --> G["Gorilla chunks, bounded retention"]
    Q --> W["WAL append, group-commit fsync"]
  end
  SH -.-> A["alert ring"]
  SH -->|"ack per fsync policy"| H
  M[("lock-free metrics")] --> P[Prometheus] --> GR[Grafana]
  SM["self-monitor: vigil.self.*"] --> H
```

Details, trade-offs and failure modes: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Operations: [docs/RUNBOOK.md](docs/RUNBOOK.md).

## Honest limitations (the short list; the full one is in [docs/THREAT_MODEL.md](docs/THREAT_MODEL.md))

* **Single node, no replication.** Disk loss = data loss. It is a fast, correct *building block*, not a distributed database.
* WAL compaction is stop-the-world per shard: one **837 ms** pause was measured (it shows up as the only >10 ms write in the benchmarks).
* No auth/TLS in-process (terminate at a proxy); slow-client (slowloris) protection is not in-process either.
* Detection quality is measured on **synthetic** labelled data. Real workloads will need threshold tuning.
* Late/out-of-order points are rejected (per-series strictly increasing timestamps) rather than back-filled.

### Not verified here
`Dockerfile`, `docker-compose.yml`, Kubernetes, Fly and CI files are syntax-checked (YAML/TOML/JSON parse; the CI quality-gate script was dry-run), but the
sandbox had no Docker/Kubernetes/GitHub, so they have **not been executed**. Everything else was run.
