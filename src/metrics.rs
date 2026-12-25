//! Lock-free metrics with Prometheus text exposition. Hand-rolled on purpose:
//! atomics only on the hot path, no registry lock, no allocation per update.

use std::fmt::Write;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};

#[derive(Default)]
pub struct Counter(AtomicU64);
impl Counter {
    #[inline]
    pub fn inc(&self) {
        self.0.fetch_add(1, Relaxed);
    }
    #[inline]
    pub fn add(&self, n: u64) {
        self.0.fetch_add(n, Relaxed);
    }
    pub fn get(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

#[derive(Default)]
pub struct Gauge(AtomicI64);
impl Gauge {
    #[inline]
    pub fn set(&self, v: i64) {
        self.0.store(v, Relaxed);
    }
    #[inline]
    pub fn add(&self, v: i64) {
        self.0.fetch_add(v, Relaxed);
    }
    pub fn get(&self) -> i64 {
        self.0.load(Relaxed)
    }
}

pub const BOUNDS: [f64; 17] =
    [0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0];

pub struct Histogram {
    counts: [AtomicU64; BOUNDS.len() + 1],
    sum_ns: AtomicU64,
    count: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Histogram {
            counts: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_ns: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }
}

impl Histogram {
    #[inline]
    pub fn observe_ns(&self, ns: u64) {
        let secs = ns as f64 * 1e-9;
        let idx = BOUNDS.iter().position(|&b| secs <= b).unwrap_or(BOUNDS.len());
        self.counts[idx].fetch_add(1, Relaxed);
        self.sum_ns.fetch_add(ns, Relaxed);
        self.count.fetch_add(1, Relaxed);
    }
    #[inline]
    pub fn observe(&self, d: std::time::Duration) {
        self.observe_ns(d.as_nanos().min(u64::MAX as u128) as u64);
    }
    pub fn count(&self) -> u64 {
        self.count.load(Relaxed)
    }
    pub fn sum_seconds(&self) -> f64 {
        self.sum_ns.load(Relaxed) as f64 * 1e-9
    }

    /// Bucket-interpolated quantile estimate (seconds). Only an estimate:
    /// resolution is the bucket width.
    pub fn quantile(&self, q: f64) -> f64 {
        let total = self.count();
        if total == 0 {
            return 0.0;
        }
        let rank = (q.clamp(0.0, 1.0) * total as f64).ceil().max(1.0);
        let mut cum = 0.0;
        for (i, c) in self.counts.iter().enumerate() {
            let c = c.load(Relaxed) as f64;
            if cum + c >= rank {
                let lo = if i == 0 { 0.0 } else { BOUNDS[i - 1] };
                let hi = if i < BOUNDS.len() { BOUNDS[i] } else { BOUNDS[BOUNDS.len() - 1] * 2.0 };
                let frac = if c > 0.0 { (rank - cum) / c } else { 0.0 };
                return lo + (hi - lo) * frac;
            }
            cum += c;
        }
        BOUNDS[BOUNDS.len() - 1]
    }

    fn render(&self, out: &mut String, name: &str, help: &str) {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} histogram");
        let mut cum = 0u64;
        for (i, b) in BOUNDS.iter().enumerate() {
            cum += self.counts[i].load(Relaxed);
            let _ = writeln!(out, "{name}_bucket{{le=\"{b}\"}} {cum}");
        }
        cum += self.counts[BOUNDS.len()].load(Relaxed);
        let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {cum}");
        let _ = writeln!(out, "{name}_sum {}\n{name}_count {}", self.sum_seconds(), self.count());
    }
}

pub struct Metrics {
    pub points_accepted: Counter,
    pub rej_ooo: Counter,
    pub rej_cardinality: Counter,
    pub rej_invalid: Counter,
    pub rej_backpressure: Counter,
    pub write_requests: Counter,
    pub write_429: Counter,
    pub write_5xx: Counter,
    pub query_requests: Counter,
    pub rejected_overload: Counter,
    pub alerts_spike: Counter,
    pub alerts_burst: Counter,
    pub alerts_shift: Counter,
    pub wal_bytes: Counter,
    pub wal_fsyncs: Counter,
    pub wal_compactions: Counter,
    pub wal_errors: Counter,
    pub wal_truncated_bytes: Gauge,
    pub replayed_points: Gauge,
    pub series: Gauge,
    pub chunk_bytes: Gauge,
    pub inflight: Gauge,
    pub shard_failed: Gauge,
    /// Number of recent per-series forecast samples retained for chart overlays.
    pub forecast_history_samples: Gauge,
    /// Payload bytes for populated expected/sigma samples (excludes allocator overhead).
    pub forecast_history_payload_bytes: Gauge,
    /// Reserved ring capacity for forecast history (excludes allocator metadata).
    pub forecast_history_capacity_bytes: Gauge,
    pub queue_depth: Vec<Gauge>,
    pub write_seconds: Histogram,
    pub query_seconds: Histogram,
    pub shard_batch_seconds: Histogram,
    pub fsync_seconds: Histogram,
}

impl Metrics {
    pub fn new(shards: usize) -> Metrics {
        Metrics {
            points_accepted: Default::default(),
            rej_ooo: Default::default(),
            rej_cardinality: Default::default(),
            rej_invalid: Default::default(),
            rej_backpressure: Default::default(),
            write_requests: Default::default(),
            write_429: Default::default(),
            write_5xx: Default::default(),
            query_requests: Default::default(),
            rejected_overload: Default::default(),
            alerts_spike: Default::default(),
            alerts_burst: Default::default(),
            alerts_shift: Default::default(),
            wal_bytes: Default::default(),
            wal_fsyncs: Default::default(),
            wal_compactions: Default::default(),
            wal_errors: Default::default(),
            wal_truncated_bytes: Default::default(),
            replayed_points: Default::default(),
            series: Default::default(),
            chunk_bytes: Default::default(),
            inflight: Default::default(),
            shard_failed: Default::default(),
            forecast_history_samples: Default::default(),
            forecast_history_payload_bytes: Default::default(),
            forecast_history_capacity_bytes: Default::default(),
            queue_depth: (0..shards).map(|_| Gauge::default()).collect(),
            write_seconds: Default::default(),
            query_seconds: Default::default(),
            shard_batch_seconds: Default::default(),
            fsync_seconds: Default::default(),
        }
    }

    pub fn total_queue_depth(&self) -> i64 {
        self.queue_depth.iter().map(|g| g.get()).sum()
    }

    pub fn render(&self) -> String {
        let mut o = String::with_capacity(8192);
        let c = |o: &mut String, name: &str, help: &str, v: u64| {
            let _ = writeln!(o, "# HELP {name} {help}\n# TYPE {name} counter\n{name} {v}");
        };
        let g = |o: &mut String, name: &str, help: &str, v: i64| {
            let _ = writeln!(o, "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {v}");
        };
        c(
            &mut o,
            "vigil_points_accepted_total",
            "Points durably accepted into the engine.",
            self.points_accepted.get(),
        );
        let _ = writeln!(o, "# HELP vigil_points_rejected_total Points rejected, by reason.\n# TYPE vigil_points_rejected_total counter");
        for (r, v) in [
            ("out_of_order", &self.rej_ooo),
            ("cardinality", &self.rej_cardinality),
            ("invalid", &self.rej_invalid),
            ("backpressure", &self.rej_backpressure),
        ] {
            let _ = writeln!(o, "vigil_points_rejected_total{{reason=\"{r}\"}} {}", v.get());
        }
        c(&mut o, "vigil_write_requests_total", "Write requests received.", self.write_requests.get());
        c(&mut o, "vigil_write_429_total", "Write requests shed with 429 (queue full).", self.write_429.get());
        c(&mut o, "vigil_write_5xx_total", "Write requests failed with 5xx.", self.write_5xx.get());
        c(&mut o, "vigil_query_requests_total", "Query requests received.", self.query_requests.get());
        c(
            &mut o,
            "vigil_overload_rejections_total",
            "Requests rejected by the in-flight limiter.",
            self.rejected_overload.get(),
        );
        let _ =
            writeln!(o, "# HELP vigil_alerts_total Anomaly alerts raised, by kind.\n# TYPE vigil_alerts_total counter");
        for (k, v) in
            [("spike", &self.alerts_spike), ("burst", &self.alerts_burst), ("level_shift", &self.alerts_shift)]
        {
            let _ = writeln!(o, "vigil_alerts_total{{kind=\"{k}\"}} {}", v.get());
        }
        c(&mut o, "vigil_wal_bytes_total", "Bytes appended to the WAL.", self.wal_bytes.get());
        c(&mut o, "vigil_wal_fsyncs_total", "WAL fdatasync calls.", self.wal_fsyncs.get());
        c(&mut o, "vigil_wal_compactions_total", "WAL compactions performed.", self.wal_compactions.get());
        c(&mut o, "vigil_wal_errors_total", "WAL I/O errors (shard fails closed).", self.wal_errors.get());
        g(
            &mut o,
            "vigil_wal_truncated_bytes",
            "Bytes cut from WAL tails during startup recovery.",
            self.wal_truncated_bytes.get(),
        );
        g(&mut o, "vigil_replayed_points", "Points replayed from WAL at startup.", self.replayed_points.get());
        g(&mut o, "vigil_series", "Active series.", self.series.get());
        g(&mut o, "vigil_chunk_bytes", "Compressed bytes held in sealed chunks.", self.chunk_bytes.get());
        g(&mut o, "vigil_inflight_requests", "HTTP requests in flight.", self.inflight.get());
        g(&mut o, "vigil_shards_failed", "Shards that failed closed after a WAL error.", self.shard_failed.get());
        g(&mut o, "vigil_forecast_history_samples", "Recent expected/sigma samples retained in memory.", self.forecast_history_samples.get());
        g(&mut o, "vigil_forecast_history_payload_bytes", "Payload bytes used by populated forecast samples, excluding container overhead.", self.forecast_history_payload_bytes.get());
        g(&mut o, "vigil_forecast_history_capacity_bytes", "Reserved forecast ring capacity across active series, excluding allocator metadata.", self.forecast_history_capacity_bytes.get());
        let _ = writeln!(o, "# HELP vigil_queue_depth Messages queued per shard.\n# TYPE vigil_queue_depth gauge");
        for (i, q) in self.queue_depth.iter().enumerate() {
            let _ = writeln!(o, "vigil_queue_depth{{shard=\"{i}\"}} {}", q.get());
        }
        self.write_seconds.render(&mut o, "vigil_write_seconds", "End-to-end write request latency.");
        self.query_seconds.render(&mut o, "vigil_query_seconds", "Query request latency.");
        self.shard_batch_seconds.render(
            &mut o,
            "vigil_shard_batch_seconds",
            "Shard time to process one drained batch.",
        );
        self.fsync_seconds.render(&mut o, "vigil_fsync_seconds", "WAL fdatasync latency.");
        o
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_quantiles_are_monotone_and_bounded() {
        let h = Histogram::default();
        for i in 1..=1000u64 {
            h.observe_ns(i * 10_000); // 10µs..10ms
        }
        let (p50, p99) = (h.quantile(0.5), h.quantile(0.99));
        assert!(p50 > 0.003 && p50 < 0.008, "p50={p50}");
        assert!(p99 >= p50 && p99 <= 0.025, "p99={p99}");
        assert_eq!(h.count(), 1000);
    }

    #[test]
    fn render_has_cumulative_buckets_and_inf() {
        let m = Metrics::new(2);
        m.write_seconds.observe_ns(200_000);
        m.write_seconds.observe_ns(20_000_000_000);
        let s = m.render();
        assert!(s.contains("vigil_write_seconds_bucket{le=\"+Inf\"} 2"));
        assert!(s.contains("vigil_write_seconds_count 2"));
        assert!(s.contains("vigil_queue_depth{shard=\"1\"} 0"));
    }
}
