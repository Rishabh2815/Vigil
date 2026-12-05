#![allow(dead_code, clippy::field_reassign_with_default)]
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use vigil::config::FsyncPolicy;
use vigil::engine::now_ms;
use vigil::{Config, Point};

static N: AtomicU64 = AtomicU64::new(0);

pub fn tmpdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "vigil-it-{}-{}-{}",
        name,
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

pub fn cfg(dir: &Path) -> Config {
    let mut c = Config::default();
    c.data_dir = dir.into();
    c.shards = 2;
    c.fsync = FsyncPolicy::Always;
    c.self_monitor = false;
    c.alert_ring = 256;
    c
}

pub fn pt(s: &str, ts: i64, v: f64) -> Point {
    Point { series: s.to_string(), ts, val: v }
}

/// A timestamp base safely in the past so points pass the future-skew check.
pub fn base_ts() -> i64 {
    now_ms() - 10_000_000
}

pub fn copy_wal_state(from: &Path, to: &Path) {
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let n = e.file_name().to_string_lossy().to_string();
        if n.ends_with(".wal") || n == "meta.json" {
            std::fs::copy(e.path(), to.join(&n)).unwrap();
        }
    }
}
