//! Sharded actor engine.
//!
//! Each shard is an OS thread that *exclusively owns* its slice of series
//! (routed by FNV-1a(name) % shards), its WAL file and its detectors. No
//! locks on the data path: the only shared state is lock-free metrics and a
//! small mutex-guarded alert ring. Ingest is bounded: a full shard queue
//! sheds load (HTTP 429) instead of growing memory.
//!
//! Failure model: a WAL write/fsync/compaction error puts the shard in
//! **fail-stop** mode (writes rejected, `/readyz` fails). After a failed
//! fsync the kernel may have dropped dirty pages, so retrying and carrying on
//! would acknowledge data that is not on disk ("fsyncgate"). Restart replays
//! the durable prefix.

use crate::config::{Config, FsyncPolicy};
use crate::detect::{Detector, DetectorCtx, Kind};
use crate::gorilla::{Decoder, Encoder};
use crate::metrics::Metrics;
use crate::rng::fnv1a;
use crate::wal::{FrameBuilder, Wal};
use serde::Serialize;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;

#[derive(Clone, Debug)]
pub struct Point {
    pub series: String,
    pub ts: i64,
    pub val: f64,
}

/// Per-shard acknowledgement.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WriteResult {
    pub accepted: u32,
    pub out_of_order: u32,
    pub cardinality: u32,
    /// Shard is fail-stopped; nothing in this request is guaranteed durable.
    pub failed: bool,
}

/// What a caller of `Engine::write` gets back.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct WriteOutcome {
    pub accepted: u32,
    pub out_of_order: u32,
    pub cardinality: u32,
    pub invalid: u32,
    /// Points not enqueued because their shard queue was full. Retrying the
    /// whole request is safe: already-accepted points come back as
    /// `out_of_order` (idempotent by strictly-increasing timestamps).
    pub backpressured: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub enum EngineError {
    ShuttingDown,
    ShardFailed,
    Timeout,
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineError::ShuttingDown => write!(f, "engine is shutting down"),
            EngineError::ShardFailed => write!(f, "a shard failed closed after a WAL error"),
            EngineError::Timeout => write!(f, "timed out waiting for shard"),
        }
    }
}

impl std::error::Error for EngineError {}

#[derive(Clone, Debug, Serialize)]
pub struct Alert {
    pub series: String,
    pub ts: i64,
    pub kind: &'static str,
    pub value: f64,
    pub expected: f64,
    pub sigma: f64,
    pub z: f64,
    pub hst: f64,
}

pub struct AlertRing {
    inner: Mutex<VecDeque<Alert>>,
    cap: usize,
}

impl AlertRing {
    pub fn new(cap: usize) -> Self {
        AlertRing { inner: Mutex::new(VecDeque::with_capacity(cap.min(4096))), cap: cap.max(1) }
    }
    pub fn push(&self, a: Alert) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.len() >= self.cap {
            g.pop_front();
        }
        g.push_back(a);
    }
    /// Newest first.
    pub fn snapshot(&self, limit: usize, series: Option<&str>) -> Vec<Alert> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.iter().rev().filter(|a| series.is_none_or(|s| a.series == s)).take(limit).cloned().collect()
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

pub fn valid_series_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 200
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'/' | b'-'))
}

#[inline]
pub fn shard_of(name: &str, shards: usize) -> usize {
    (fnv1a(name.as_bytes()) % shards as u64) as usize
}

// ───────────────────────── per-shard state ─────────────────────────

struct Sealed {
    bytes: Box<[u8]>,
    count: u32,
    min_ts: i64,
    max_ts: i64,
}

/// Recent detector forecasts retained for graph overlays. At 128 entries and
/// 24 bytes per sample, payload overhead is bounded to 3 KiB per active series.
pub const FORECAST_HISTORY_CAPACITY: usize = 128;

#[derive(Clone, Copy, Debug, Serialize)]
pub struct ForecastSample {
    pub ts: i64,
    pub expected: f64,
    pub sigma: f64,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct QuerySample {
    pub ts: i64,
    pub value: f64,
    pub forecast: Option<ForecastSample>,
}

struct Series {
    sealed: VecDeque<Sealed>,
    open: Encoder,
    open_min: i64,
    last_ts: i64,
    has_points: bool,
    forecasts: VecDeque<ForecastSample>,
    det: Detector,
}

enum Outcome {
    Accepted,
    OutOfOrder,
    Cardinality,
}

struct Core {
    /// Per-shard share of `max_series` (global cap = shards * this >= max_series).
    series_cap: usize,
    cfg: Arc<Config>,
    ctx: Arc<DetectorCtx>,
    metrics: Arc<Metrics>,
    alerts: Arc<AlertRing>,
    series: HashMap<String, Series>,
}

impl Core {
    fn ingest(&mut self, name: &str, ts: i64, v: f64, replay: bool) -> Outcome {
        if !self.series.contains_key(name) {
            if self.series.len() >= self.series_cap {
                return Outcome::Cardinality;
            }
            self.series.insert(
                name.to_owned(),
                Series {
                    sealed: VecDeque::new(),
                    open: Encoder::new(),
                    open_min: 0,
                    last_ts: 0,
                    has_points: false,
                    forecasts: VecDeque::with_capacity(FORECAST_HISTORY_CAPACITY),
                    det: Detector::new(&self.ctx),
                },
            );
            self.metrics.series.add(1);
            self.metrics.forecast_history_capacity_bytes.add(
                (FORECAST_HISTORY_CAPACITY * std::mem::size_of::<ForecastSample>()) as i64,
            );
        }
        let s = self.series.get_mut(name).expect("just inserted");
        if s.has_points && ts <= s.last_ts {
            return Outcome::OutOfOrder;
        }

        let verdict = s.det.observe(&self.ctx, v);
        if verdict.sigma.is_finite() && verdict.sigma > 0.0 {
            if s.forecasts.len() == FORECAST_HISTORY_CAPACITY {
                s.forecasts.pop_front();
                self.metrics.forecast_history_samples.add(-1);
                self.metrics.forecast_history_payload_bytes.add(-(std::mem::size_of::<ForecastSample>() as i64));
            }
            s.forecasts.push_back(ForecastSample { ts, expected: verdict.expected, sigma: verdict.sigma });
            self.metrics.forecast_history_samples.add(1);
            self.metrics.forecast_history_payload_bytes.add(std::mem::size_of::<ForecastSample>() as i64);
        }
        if verdict.alert && !replay {
            if let Some(kind) = verdict.kind {
                match kind {
                    Kind::Spike => self.metrics.alerts_spike.inc(),
                    Kind::Burst => self.metrics.alerts_burst.inc(),
                    Kind::LevelShift => self.metrics.alerts_shift.inc(),
                }
                self.alerts.push(crate::engine::Alert {
                    series: name.to_owned(),
                    ts,
                    kind: kind.as_str(),
                    value: v,
                    expected: verdict.expected,
                    sigma: verdict.sigma,
                    z: verdict.z,
                    hst: verdict.hst,
                });
            }
        }

        if s.open.count() == 0 {
            s.open_min = ts;
        }
        s.open.push(ts, v);
        s.last_ts = ts;
        s.has_points = true;

        if s.open.count() >= self.cfg.chunk_points {
            let old = std::mem::take(&mut s.open);
            let count = old.count();
            let bytes = old.finish().into_boxed_slice();
            self.metrics.chunk_bytes.add(bytes.len() as i64);
            s.sealed.push_back(Sealed { bytes, count, min_ts: s.open_min, max_ts: ts });
            while s.sealed.len() > self.cfg.retain_chunks {
                if let Some(o) = s.sealed.pop_front() {
                    self.metrics.chunk_bytes.add(-(o.bytes.len() as i64));
                }
            }
        }
        Outcome::Accepted
    }

    fn query(&self, name: &str, from: i64, to: i64, limit: usize) -> Vec<(i64, f64)> {
        let mut out = Vec::new();
        let Some(s) = self.series.get(name) else { return out };
        for ch in &s.sealed {
            if ch.max_ts < from || ch.min_ts > to {
                continue;
            }
            for (t, v) in Decoder::new(&ch.bytes, ch.count) {
                if t >= from && t <= to {
                    out.push((t, v));
                    if out.len() >= limit {
                        return out;
                    }
                }
            }
        }
        if s.open.count() > 0 {
            let snap = s.open.snapshot();
            for (t, v) in Decoder::new(&snap, s.open.count()) {
                if t >= from && t <= to {
                    out.push((t, v));
                    if out.len() >= limit {
                        return out;
                    }
                }
            }
        }
        out
    }

    fn query_with_forecast(&self, name: &str, from: i64, to: i64, limit: usize) -> Vec<QuerySample> {
        let Some(series) = self.series.get(name) else { return Vec::new() };
        let forecasts: HashMap<i64, ForecastSample> =
            series.forecasts.iter().map(|sample| (sample.ts, *sample)).collect();
        self.query(name, from, to, limit)
            .into_iter()
            .map(|(ts, value)| QuerySample { ts, value, forecast: forecasts.get(&ts).copied() })
            .collect()
    }

    /// All retained points of every series as WAL frames (for compaction).
    fn compaction_frames(&self) -> impl Iterator<Item = Vec<u8>> + '_ {
        const PER_FRAME: usize = 4096;
        self.series.iter().flat_map(move |(name, s)| {
            let mut pts: Vec<(i64, f64)> = Vec::new();
            for ch in &s.sealed {
                pts.extend(Decoder::new(&ch.bytes, ch.count));
            }
            if s.open.count() > 0 {
                let snap = s.open.snapshot();
                pts.extend(Decoder::new(&snap, s.open.count()));
            }
            pts.chunks(PER_FRAME)
                .map(|c| {
                    let mut fb = FrameBuilder::new();
                    fb.add_group(name, c);
                    fb.finish()
                })
                .collect::<Vec<_>>()
        })
    }
}

// ───────────────────────── messaging ─────────────────────────

enum Msg {
    Write { points: Vec<Point>, ack: Option<oneshot::Sender<WriteResult>> },
    Query { series: String, from: i64, to: i64, limit: usize, reply: oneshot::Sender<Vec<(i64, f64)>> },
    QueryWithForecast { series: String, from: i64, to: i64, limit: usize, reply: oneshot::Sender<Vec<QuerySample>> },
    ListSeries { limit: usize, reply: oneshot::Sender<Vec<String>> },
    Shutdown { done: std::sync::mpsc::Sender<()> },
}

const MAX_DRAIN: usize = 64;

struct ShardRun {
    idx: usize,
    core: Core,
    wal: Wal,
    failed: bool,
    dirty: bool,
    last_sync: Instant,
    next_compact_at: u64,
}

impl ShardRun {
    fn fail(&mut self, what: &str, e: &io::Error) {
        if !self.failed {
            self.failed = true;
            self.core.metrics.shard_failed.add(1);
            tracing::error!(shard = self.idx, "{what}: {e}; shard is now fail-stopped");
        }
        self.core.metrics.wal_errors.inc();
    }

    fn apply_write(&mut self, points: Vec<Point>) -> WriteResult {
        let mut res = WriteResult::default();
        if self.failed {
            res.failed = true;
            return res;
        }
        let mut groups: Vec<(String, Vec<(i64, f64)>)> = Vec::new();
        let mut index: HashMap<String, usize> = HashMap::new();
        for p in points {
            match self.core.ingest(&p.series, p.ts, p.val, false) {
                Outcome::Accepted => {
                    res.accepted += 1;
                    let gi = match index.get(&p.series) {
                        Some(&i) => i,
                        None => {
                            groups.push((p.series.clone(), Vec::new()));
                            index.insert(p.series, groups.len() - 1);
                            groups.len() - 1
                        }
                    };
                    groups[gi].1.push((p.ts, p.val));
                }
                Outcome::OutOfOrder => res.out_of_order += 1,
                Outcome::Cardinality => res.cardinality += 1,
            }
        }
        if !groups.is_empty() {
            let mut fb = FrameBuilder::new();
            let mut frames: Vec<Vec<u8>> = Vec::new();
            for (name, pts) in &groups {
                fb.add_group(name, pts);
                if fb.payload_len() > 8 * 1024 * 1024 {
                    frames.push(std::mem::take(&mut fb).finish());
                }
            }
            if !fb.is_empty() {
                frames.push(fb.finish());
            }
            for f in frames {
                if let Err(e) = self.wal.append_frame(&f) {
                    self.fail("WAL append", &e);
                    res.failed = true;
                    return res;
                }
                self.core.metrics.wal_bytes.add(f.len() as u64);
            }
            self.dirty = true;
        }
        let m = &self.core.metrics;
        m.points_accepted.add(res.accepted as u64);
        m.rej_ooo.add(res.out_of_order as u64);
        m.rej_cardinality.add(res.cardinality as u64);
        res
    }

    fn sync(&mut self) {
        let t = Instant::now();
        match self.wal.sync() {
            Ok(()) => {
                self.core.metrics.wal_fsyncs.inc();
                self.core.metrics.fsync_seconds.observe(t.elapsed());
                self.dirty = false;
                self.last_sync = Instant::now();
            }
            Err(e) => self.fail("WAL fsync", &e),
        }
    }

    fn maybe_compact(&mut self) {
        if self.failed || self.wal.len() < self.next_compact_at {
            return;
        }
        let t = Instant::now();
        let before = self.wal.len();
        let frames = self.core.compaction_frames();
        // disjoint field borrow: `core` (shared) vs `wal` (mutable)
        let r = self.wal.rewrite(frames);
        match r {
            Ok(()) => {
                self.core.metrics.wal_compactions.inc();
                self.dirty = false;
                // if retained data alone exceeds the cap, don't recompact on every batch
                self.next_compact_at = self.core.cfg.wal_max_bytes.max(self.wal.len().saturating_mul(2));
                tracing::info!(
                    shard = self.idx,
                    before_bytes = before,
                    after_bytes = self.wal.len(),
                    took_ms = t.elapsed().as_millis() as u64,
                    "wal compacted"
                );
            }
            Err(e) => self.fail("WAL compaction", &e),
        }
    }
}

fn shard_main(
    idx: usize,
    cfg: Arc<Config>,
    ctx: Arc<DetectorCtx>,
    metrics: Arc<Metrics>,
    alerts: Arc<AlertRing>,
    rx: Receiver<Msg>,
    ready: std::sync::mpsc::Sender<Result<(), String>>,
) {
    let series_cap = cfg.max_series.div_ceil(cfg.shards);
    let mut core = Core { series_cap, cfg: cfg.clone(), ctx, metrics: metrics.clone(), alerts, series: HashMap::new() };
    let path = cfg.data_dir.join(format!("shard-{idx}.wal"));
    let t0 = Instant::now();
    let opened = Wal::open(&path, cfg.wal_allow_truncate, |name, pts| {
        for &(t, v) in pts {
            core.ingest(name, t, v, true);
        }
    });
    let (wal, stats) = match opened {
        Ok(x) => x,
        Err(e) => {
            let _ = ready.send(Err(format!("shard {idx}: WAL recovery failed: {e}")));
            return;
        }
    };
    metrics.replayed_points.add(stats.points as i64);
    metrics.wal_truncated_bytes.add(stats.truncated_bytes as i64);
    if stats.frames > 0 || stats.truncated_bytes > 0 {
        tracing::info!(
            shard = idx,
            frames = stats.frames,
            points = stats.points,
            truncated_bytes = stats.truncated_bytes,
            took_ms = t0.elapsed().as_millis() as u64,
            "wal replayed"
        );
    }
    let next_compact_at = cfg.wal_max_bytes.max(wal.len().saturating_mul(2));
    let mut sh = ShardRun { idx, core, wal, failed: false, dirty: false, last_sync: Instant::now(), next_compact_at };
    let _ = ready.send(Ok(()));

    let interval = match cfg.fsync {
        FsyncPolicy::Interval(d) => Some(d),
        _ => None,
    };

    loop {
        let first = match interval {
            Some(d) => match rx.recv_timeout(d) {
                Ok(m) => Some(m),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => break,
            },
            None => match rx.recv() {
                Ok(m) => Some(m),
                Err(_) => break,
            },
        };

        let mut batch: Vec<Msg> = Vec::new();
        if let Some(m) = first {
            batch.push(m);
            while batch.len() < MAX_DRAIN {
                match rx.try_recv() {
                    Ok(m) => batch.push(m),
                    Err(_) => break,
                }
            }
        }

        let t = Instant::now();
        let mut pending_acks: Vec<(oneshot::Sender<WriteResult>, WriteResult)> = Vec::new();
        let mut shutdown: Option<std::sync::mpsc::Sender<()>> = None;
        let had_batch = !batch.is_empty();

        for msg in batch {
            sh.core.metrics.queue_depth[idx].add(-1);
            match msg {
                Msg::Write { points, ack } => {
                    let r = sh.apply_write(points);
                    if let Some(a) = ack {
                        pending_acks.push((a, r));
                    }
                }
                Msg::Query { series, from, to, limit, reply } => {
                    let _ = reply.send(sh.core.query(&series, from, to, limit));
                }
                Msg::QueryWithForecast { series, from, to, limit, reply } => {
                    let _ = reply.send(sh.core.query_with_forecast(&series, from, to, limit));
                }
                Msg::ListSeries { limit, reply } => {
                    let names: Vec<String> = sh.core.series.keys().take(limit).cloned().collect();
                    let _ = reply.send(names);
                }
                Msg::Shutdown { done } => shutdown = Some(done),
            }
        }

        // durability point
        match cfg.fsync {
            FsyncPolicy::Always => {
                if sh.dirty && !sh.failed {
                    sh.sync();
                }
            }
            FsyncPolicy::Interval(d) => {
                if sh.dirty && !sh.failed && sh.last_sync.elapsed() >= d {
                    sh.sync();
                }
            }
            FsyncPolicy::Never => {}
        }
        if sh.failed {
            for (_, r) in pending_acks.iter_mut() {
                r.failed = true;
            }
        }
        for (a, r) in pending_acks {
            let _ = a.send(r);
        }
        sh.maybe_compact();
        if had_batch {
            sh.core.metrics.shard_batch_seconds.observe(t.elapsed());
        }

        if let Some(done) = shutdown {
            if sh.dirty && !sh.failed {
                sh.sync();
            }
            let _ = done.send(());
            return;
        }
    }
    if sh.dirty && !sh.failed {
        sh.sync();
    }
}

// ───────────────────────── engine ─────────────────────────

struct ShardHandle {
    tx: SyncSender<Msg>,
    join: Mutex<Option<JoinHandle<()>>>,
}

pub struct Engine {
    pub cfg: Arc<Config>,
    pub metrics: Arc<Metrics>,
    pub alerts: Arc<AlertRing>,
    shards: Vec<ShardHandle>,
    shutting_down: AtomicBool,
    lock_path: PathBuf,
}

fn acquire_lock(dir: &std::path::Path) -> io::Result<PathBuf> {
    let p = dir.join("LOCK");
    let me = std::process::id();
    if let Ok(s) = std::fs::read_to_string(&p) {
        if let Ok(pid) = s.trim().parse::<u32>() {
            // pid == me: stale lock from a previous container run (PID 1 is reused)
            // or from an engine in this very process that was dropped uncleanly.
            let alive = pid != me && std::path::Path::new(&format!("/proc/{pid}")).exists();
            if alive {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("data dir {} is locked by live process {pid}", dir.display()),
                ));
            }
        }
    }
    std::fs::write(&p, me.to_string())?;
    Ok(p)
}

impl Engine {
    pub fn open(cfg: Config) -> io::Result<Arc<Engine>> {
        cfg.validate().map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        cfg.detector.validate().map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        std::fs::create_dir_all(&cfg.data_dir)?;
        let lock_path = acquire_lock(&cfg.data_dir)?;

        // series are routed by hash % shards; changing the shard count would
        // silently strand data in the wrong WAL, so pin it.
        let meta = cfg.data_dir.join("meta.json");
        match std::fs::read_to_string(&meta) {
            Ok(s) => {
                let v: serde_json::Value = serde_json::from_str(&s)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("meta.json: {e}")))?;
                let n = v.get("shards").and_then(|x| x.as_u64()).unwrap_or(0) as usize;
                if n != cfg.shards {
                    let _ = std::fs::remove_file(&lock_path);
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "data dir was created with {n} shards but VIGIL_SHARDS={}; resharding is not supported",
                            cfg.shards
                        ),
                    ));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                std::fs::write(&meta, format!("{{\"version\":1,\"shards\":{}}}", cfg.shards))?;
            }
            Err(e) => return Err(e),
        }

        let cfg = Arc::new(cfg);
        let metrics = Arc::new(Metrics::new(cfg.shards));
        let alerts = Arc::new(AlertRing::new(cfg.alert_ring));
        let ctx = Arc::new(DetectorCtx::new(cfg.detector.clone()));

        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let mut shards = Vec::new();
        for idx in 0..cfg.shards {
            let (tx, rx) = sync_channel::<Msg>(cfg.queue_cap);
            let (c, x, m, a, r) = (cfg.clone(), ctx.clone(), metrics.clone(), alerts.clone(), ready_tx.clone());
            let jh = std::thread::Builder::new()
                .name(format!("vigil-shard-{idx}"))
                .spawn(move || shard_main(idx, c, x, m, a, rx, r))?;
            shards.push(ShardHandle { tx, join: Mutex::new(Some(jh)) });
        }
        drop(ready_tx);

        let mut err: Option<String> = None;
        for _ in 0..cfg.shards {
            match ready_rx.recv() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => err = Some(e),
                Err(_) => err = Some("shard thread died during startup".into()),
            }
        }
        let eng = Arc::new(Engine { cfg, metrics, alerts, shards, shutting_down: AtomicBool::new(false), lock_path });
        if let Some(e) = err {
            eng.shutdown();
            return Err(io::Error::other(e));
        }
        Ok(eng)
    }

    pub fn ready(&self) -> bool {
        !self.shutting_down.load(Ordering::Relaxed) && self.metrics.shard_failed.get() == 0
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Validate a point. `now` is epoch ms.
    pub fn validate(&self, p: &Point, now: i64) -> Result<(), &'static str> {
        if !valid_series_name(&p.series) {
            return Err("series name");
        }
        if !p.val.is_finite() {
            return Err("non-finite value");
        }
        if p.ts < 0 {
            return Err("negative timestamp");
        }
        // A far-future timestamp would pin `last_ts` there and lock the series
        // out of all real writes (every later point would be "out of order").
        if p.ts > now.saturating_add(self.cfg.max_future_skew_ms) {
            return Err("timestamp too far in the future");
        }
        Ok(())
    }

    /// Validate, route, enqueue (non-blocking) and await shard acks.
    pub async fn write(&self, points: Vec<Point>) -> Result<WriteOutcome, EngineError> {
        if self.shutting_down.load(Ordering::Relaxed) {
            return Err(EngineError::ShuttingDown);
        }
        let n = self.shards.len();
        let now = now_ms();
        let mut out = WriteOutcome::default();
        let mut groups: Vec<Vec<Point>> = (0..n).map(|_| Vec::new()).collect();
        for p in points {
            if self.validate(&p, now).is_err() {
                out.invalid += 1;
                continue;
            }
            let s = shard_of(&p.series, n);
            groups[s].push(p);
        }
        self.metrics.rej_invalid.add(out.invalid as u64);

        let mut rxs = Vec::new();
        let mut dead = false;
        for (i, g) in groups.into_iter().enumerate() {
            if g.is_empty() {
                continue;
            }
            let cnt = g.len() as u32;
            let (tx, rx) = oneshot::channel();
            self.metrics.queue_depth[i].add(1);
            match self.shards[i].tx.try_send(Msg::Write { points: g, ack: Some(tx) }) {
                Ok(()) => rxs.push(rx),
                Err(TrySendError::Full(_)) => {
                    self.metrics.queue_depth[i].add(-1);
                    out.backpressured += cnt;
                    self.metrics.rej_backpressure.add(cnt as u64);
                }
                Err(TrySendError::Disconnected(_)) => {
                    self.metrics.queue_depth[i].add(-1);
                    dead = true;
                }
            }
        }
        let mut failed = false;
        for rx in rxs {
            match tokio::time::timeout(Duration::from_secs(10), rx).await {
                Ok(Ok(r)) => {
                    out.accepted += r.accepted;
                    out.out_of_order += r.out_of_order;
                    out.cardinality += r.cardinality;
                    failed |= r.failed;
                }
                Ok(Err(_)) => dead = true,
                Err(_) => return Err(EngineError::Timeout),
            }
        }
        if dead || failed {
            return Err(EngineError::ShardFailed);
        }
        Ok(out)
    }

    pub async fn query(&self, series: &str, from: i64, to: i64, limit: usize) -> Result<Vec<(i64, f64)>, EngineError> {
        if !valid_series_name(series) {
            return Ok(Vec::new());
        }
        let i = shard_of(series, self.shards.len());
        let (tx, rx) = oneshot::channel();
        self.metrics.queue_depth[i].add(1);
        match self.shards[i].tx.try_send(Msg::Query { series: series.to_owned(), from, to, limit, reply: tx }) {
            Ok(()) => {}
            Err(e) => {
                self.metrics.queue_depth[i].add(-1);
                return Err(match e {
                    TrySendError::Full(_) => EngineError::Timeout,
                    TrySendError::Disconnected(_) => EngineError::ShardFailed,
                });
            }
        }
        match tokio::time::timeout(Duration::from_secs(10), rx).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(_)) => Err(EngineError::ShardFailed),
            Err(_) => Err(EngineError::Timeout),
        }
    }

    pub async fn query_with_forecast(
        &self,
        series: &str,
        from: i64,
        to: i64,
        limit: usize,
    ) -> Result<Vec<QuerySample>, EngineError> {
        if !valid_series_name(series) {
            return Ok(Vec::new());
        }
        let i = shard_of(series, self.shards.len());
        let (tx, rx) = oneshot::channel();
        self.metrics.queue_depth[i].add(1);
        match self.shards[i].tx.try_send(Msg::QueryWithForecast {
            series: series.to_owned(),
            from,
            to,
            limit,
            reply: tx,
        }) {
            Ok(()) => {}
            Err(e) => {
                self.metrics.queue_depth[i].add(-1);
                return Err(match e {
                    TrySendError::Full(_) => EngineError::Timeout,
                    TrySendError::Disconnected(_) => EngineError::ShardFailed,
                });
            }
        }
        match tokio::time::timeout(Duration::from_secs(10), rx).await {
            Ok(Ok(samples)) => Ok(samples),
            Ok(Err(_)) => Err(EngineError::ShardFailed),
            Err(_) => Err(EngineError::Timeout),
        }
    }

    pub async fn list_series(&self, limit: usize) -> Result<Vec<String>, EngineError> {
        let mut all = Vec::new();
        for (i, sh) in self.shards.iter().enumerate() {
            let (tx, rx) = oneshot::channel();
            self.metrics.queue_depth[i].add(1);
            if sh.tx.try_send(Msg::ListSeries { limit, reply: tx }).is_err() {
                self.metrics.queue_depth[i].add(-1);
                return Err(EngineError::Timeout);
            }
            match tokio::time::timeout(Duration::from_secs(10), rx).await {
                Ok(Ok(mut v)) => all.append(&mut v),
                Ok(Err(_)) => return Err(EngineError::ShardFailed),
                Err(_) => return Err(EngineError::Timeout),
            }
        }
        all.sort();
        all.truncate(limit);
        Ok(all)
    }

    /// Graceful, idempotent: drains queues, fsyncs WALs, joins threads.
    pub fn shutdown(&self) {
        if self.shutting_down.swap(true, Ordering::SeqCst) {
            return;
        }
        let mut dones = Vec::new();
        for sh in &self.shards {
            let (tx, rx) = std::sync::mpsc::channel();
            if sh.tx.send(Msg::Shutdown { done: tx }).is_ok() {
                dones.push(rx);
            }
        }
        for d in dones {
            let _ = d.recv_timeout(Duration::from_secs(30));
        }
        for sh in &self.shards {
            if let Some(j) = sh.join.lock().unwrap_or_else(|e| e.into_inner()).take() {
                let _ = j.join();
            }
        }
        let _ = std::fs::remove_file(&self.lock_path);
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.shutdown();
    }
}
