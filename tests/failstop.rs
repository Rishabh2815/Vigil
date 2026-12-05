//! Single-test binary: uses the process-global WAL fault-injection hook.
mod common;
use common::*;
use std::sync::atomic::Ordering;
use vigil::wal::{FAULT_APPEND, FAULT_INJECT, FAULT_SYNC};
use vigil::{Engine, EngineError};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wal_errors_fail_closed_and_recovery_keeps_only_durable_prefix() {
    for (fault, name) in [(FAULT_APPEND, "append"), (FAULT_SYNC, "fsync")] {
        let dir = tmpdir(&format!("failstop-{name}"));
        let mut c = cfg(&dir);
        c.shards = 1;
        let t0 = base_ts();
        let eng = Engine::open(c.clone()).unwrap();
        let o = eng.write((0..50).map(|i| pt("s", t0 + i * 1000, i as f64)).collect()).await.unwrap();
        assert_eq!(o.accepted, 50);

        FAULT_INJECT.store(fault, Ordering::SeqCst);
        let r = eng.write((50..60).map(|i| pt("s", t0 + i * 1000, i as f64)).collect()).await;
        assert_eq!(r.unwrap_err(), EngineError::ShardFailed, "{name}: failing WAL op must not be acked");
        FAULT_INJECT.store(0, Ordering::SeqCst);

        // fail-stop: even with the fault cleared the shard must NOT resume
        // (after a failed fsync the kernel may have dropped dirty pages)
        assert!(!eng.ready(), "{name}: /readyz must go red");
        let r = eng.write(vec![pt("s", t0 + 100_000, 1.0)]).await;
        assert_eq!(r.unwrap_err(), EngineError::ShardFailed, "{name}: shard must stay fail-stopped");
        assert!(eng.metrics.wal_errors.get() >= 1);
        // reads still work (serving stale-but-consistent data beats an outage)
        assert!(eng.query("s", 0, i64::MAX, 1000).await.unwrap().len() >= 50);
        drop(eng);

        // restart: durable prefix (>= the 50 acked points) is intact and the shard is healthy again
        let e2 = Engine::open(c).unwrap();
        assert!(e2.ready());
        let got = e2.query("s", 0, i64::MAX, 1000).await.unwrap();
        assert!(got.len() >= 50, "{name}: lost acked points ({})", got.len());
        for (i, (t, v)) in got.iter().take(50).enumerate() {
            assert_eq!((*t, *v), (t0 + i as i64 * 1000, i as f64));
        }
        let o = e2.write(vec![pt("s", t0 + 200_000, 1.0)]).await.unwrap();
        assert_eq!(o.accepted, 1);
    }
}
