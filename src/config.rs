use crate::detect::DetectorConfig;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FsyncPolicy {
    /// Group-commit: every acknowledged write is on disk (fdatasync) first.
    Always,
    /// Ack immediately; fdatasync at most every `interval`. Crash loses <= interval.
    Interval(Duration),
    /// Never fsync (tests / benchmarks only).
    Never,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub addr: String,
    pub data_dir: PathBuf,
    pub shards: usize,
    /// Bounded queue per shard, in *messages* (batches), not points.
    pub queue_cap: usize,
    pub fsync: FsyncPolicy,
    pub max_series: usize,
    pub chunk_points: u32,
    pub retain_chunks: usize,
    pub wal_max_bytes: u64,
    pub max_future_skew_ms: i64,
    pub max_body_bytes: usize,
    pub max_points_per_request: usize,
    pub max_inflight_requests: usize,
    pub wal_allow_truncate: bool,
    pub alert_ring: usize,
    pub self_monitor: bool,
    pub detector: DetectorConfig,
}

impl Default for Config {
    fn default() -> Self {
        let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
        Config {
            addr: "0.0.0.0:8080".into(),
            data_dir: PathBuf::from("./data"),
            shards: cores.max(1),
            queue_cap: 1024,
            fsync: FsyncPolicy::Interval(Duration::from_millis(100)),
            max_series: 100_000,
            chunk_points: 240,
            retain_chunks: 60, // 60 * 240 = 14_400 points / series
            wal_max_bytes: 256 * 1024 * 1024,
            max_future_skew_ms: 3_600_000,
            max_body_bytes: 4 * 1024 * 1024,
            max_points_per_request: 50_000,
            max_inflight_requests: 1024,
            wal_allow_truncate: false,
            alert_ring: 2048,
            self_monitor: true,
            detector: DetectorConfig::default(),
        }
    }
}

fn env<T: std::str::FromStr>(key: &str) -> Result<Option<T>, String> {
    match std::env::var(key) {
        Ok(v) => v.parse::<T>().map(Some).map_err(|_| format!("invalid value for {key}: {v:?}")),
        Err(_) => Ok(None),
    }
}

impl Config {
    pub fn from_env() -> Result<Config, String> {
        let mut c = Config::default();
        if let Some(port) = env::<u16>("PORT")? {
            c.addr = format!("0.0.0.0:{port}");
        }
        if let Some(v) = env::<String>("VIGIL_ADDR")? {
            c.addr = v;
        }
        if let Some(v) = env::<String>("VIGIL_DATA_DIR")? {
            c.data_dir = v.into();
        }
        if let Some(v) = env::<usize>("VIGIL_SHARDS")? {
            c.shards = v;
        }
        if let Some(v) = env::<usize>("VIGIL_QUEUE_CAP")? {
            c.queue_cap = v;
        }
        if let Some(v) = env::<String>("VIGIL_FSYNC")? {
            c.fsync = parse_fsync(&v)?;
        }
        if let Some(v) = env::<usize>("VIGIL_MAX_SERIES")? {
            c.max_series = v;
        }
        if let Some(v) = env::<u32>("VIGIL_CHUNK_POINTS")? {
            c.chunk_points = v;
        }
        if let Some(v) = env::<usize>("VIGIL_RETAIN_CHUNKS")? {
            c.retain_chunks = v;
        }
        if let Some(v) = env::<u64>("VIGIL_WAL_MAX_MB")? {
            c.wal_max_bytes = v * 1024 * 1024;
        }
        if let Some(v) = env::<i64>("VIGIL_MAX_SKEW_SEC")? {
            c.max_future_skew_ms = v * 1000;
        }
        if let Some(v) = env::<usize>("VIGIL_MAX_INFLIGHT")? {
            c.max_inflight_requests = v;
        }
        if let Some(v) = env::<String>("VIGIL_WAL_RECOVERY")? {
            c.wal_allow_truncate = match v.as_str() {
                "strict" => false,
                "truncate" => true,
                _ => return Err(format!("VIGIL_WAL_RECOVERY must be strict|truncate, got {v:?}")),
            };
        }
        if let Some(v) = env::<bool>("VIGIL_SELF_MONITOR")? {
            c.self_monitor = v;
        }
        c.validate()?;
        Ok(c)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.shards == 0 || self.shards > 256 {
            return Err("shards must be in 1..=256".into());
        }
        if self.queue_cap == 0 {
            return Err("queue_cap must be > 0".into());
        }
        if self.chunk_points < 8 || self.chunk_points > 65_535 {
            return Err("chunk_points must be in 8..=65535".into());
        }
        if self.retain_chunks == 0 {
            return Err("retain_chunks must be > 0".into());
        }
        if self.max_series == 0 {
            return Err("max_series must be > 0".into());
        }
        if self.max_points_per_request == 0 || self.max_body_bytes == 0 {
            return Err("request limits must be > 0".into());
        }
        Ok(())
    }
}

pub fn parse_fsync(s: &str) -> Result<FsyncPolicy, String> {
    match s {
        "always" => Ok(FsyncPolicy::Always),
        "never" => Ok(FsyncPolicy::Never),
        _ => {
            if let Some(ms) = s.strip_prefix("interval:") {
                let ms: u64 = ms.parse().map_err(|_| format!("bad fsync interval {s:?}"))?;
                if ms == 0 {
                    return Err("fsync interval must be > 0 ms (use 'always')".into());
                }
                Ok(FsyncPolicy::Interval(Duration::from_millis(ms)))
            } else {
                Err(format!("VIGIL_FSYNC must be always|never|interval:<ms>, got {s:?}"))
            }
        }
    }
}
