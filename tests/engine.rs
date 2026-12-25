mod common;
use common::*;
use std::sync::Arc;
use vigil::engine::{ForecastSample, FORECAST_HISTORY_CAPACITY};
use vigil::{Engine, EngineError};

fn series_name(i: usize) -> String {
    format!("svc{}.cpu", i)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_then_query_roundtrip() {
    let dir = tmpdir("rt");
    let eng = Engine::open(cfg(&dir)).unwrap();
    let t0 = base_ts();
    let mut pts = vec![];
    for i in 0..1000i64 {
        for s in 0..5 {
            pts.push(pt(&series_name(s), t0 + i * 1000, (i as f64 * 0.1).sin() + s as f64));
        }
    }
    let o = eng.write(pts).await.unwrap();
    assert_eq!(o.accepted, 5000);
    for s in 0..5 {
        let got = eng.query(&series_name(s), 0, i64::MAX, 100_000).await.unwrap();
        assert_eq!(got.len(), 1000);
        for (i, (t, v)) in got.iter().enumerate() {
            assert_eq!(*t, t0 + i as i64 * 1000);
            assert_eq!(v.to_bits(), ((i as f64 * 0.1).sin() + s as f64).to_bits());
        }
    }
    // range + limit
    let got = eng.query(&series_name(0), t0 + 10_000, t0 + 19_000, 100).await.unwrap();
    assert_eq!(got.len(), 10);
    let got = eng.query(&series_name(0), 0, i64::MAX, 7).await.unwrap();
    assert_eq!(got.len(), 7);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forecast_history_is_bounded_and_aligned_with_query_points() {
    let dir = tmpdir("forecast");
    let mut config = cfg(&dir);
    config.shards = 1;
    let engine = Engine::open(config).unwrap();
    let t0 = base_ts();
    for start in (0..600i64).step_by(40) {
        let batch: Vec<_> = (start..(start + 40).min(600))
            .map(|i| pt("host.api.cpu", t0 + i * 1000, 30.0 + (i as f64 / 7.0).sin()))
            .collect();
        engine.write(batch).await.unwrap();
    }
    assert_eq!(engine.metrics.forecast_history_samples.get(), FORECAST_HISTORY_CAPACITY as i64);
    assert_eq!(
        engine.metrics.forecast_history_payload_bytes.get(),
        (FORECAST_HISTORY_CAPACITY * std::mem::size_of::<ForecastSample>()) as i64
    );
    let rows = engine.query_with_forecast("host.api.cpu", 0, i64::MAX, 1000).await.unwrap();
    assert_eq!(rows.len(), 600);
    assert!(rows[..600 - FORECAST_HISTORY_CAPACITY].iter().all(|row| row.forecast.is_none()));
    assert!(rows[600 - FORECAST_HISTORY_CAPACITY..].iter().all(|row| row.forecast.is_some()));
    for row in rows.iter().rev().take(FORECAST_HISTORY_CAPACITY) {
        let forecast = row.forecast.unwrap();
        assert_eq!(forecast.ts, row.ts);
        assert!(forecast.expected.is_finite());
        assert!(forecast.sigma.is_finite() && forecast.sigma > 0.0);
    }
    engine.shutdown();
    let mut restart_config = cfg(&dir);
    restart_config.shards = 1;
    let restarted = Engine::open(restart_config).unwrap();
    assert_eq!(restarted.metrics.forecast_history_samples.get(), FORECAST_HISTORY_CAPACITY as i64);
    let replayed = restarted.query_with_forecast("host.api.cpu", 0, i64::MAX, 1000).await.unwrap();
    assert!(replayed.iter().rev().take(FORECAST_HISTORY_CAPACITY).all(|row| row.forecast.is_some()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retries_are_idempotent() {
    let dir = tmpdir("idem");
    let eng = Engine::open(cfg(&dir)).unwrap();
    let t0 = base_ts();
    let batch: Vec<_> = (0..100).map(|i| pt("a.b", t0 + i * 1000, i as f64)).collect();
    let o1 = eng.write(batch.clone()).await.unwrap();
    let o2 = eng.write(batch).await.unwrap();
    assert_eq!((o1.accepted, o1.out_of_order), (100, 0));
    assert_eq!((o2.accepted, o2.out_of_order), (0, 100));
    assert_eq!(eng.query("a.b", 0, i64::MAX, 1000).await.unwrap().len(), 100);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn out_of_order_within_batch_and_across() {
    let dir = tmpdir("ooo");
    let eng = Engine::open(cfg(&dir)).unwrap();
    let t0 = base_ts();
    let o = eng
        .write(vec![pt("s", t0 + 3000, 1.0), pt("s", t0 + 1000, 2.0), pt("s", t0 + 3000, 3.0), pt("s", t0 + 4000, 4.0)])
        .await
        .unwrap();
    assert_eq!((o.accepted, o.out_of_order), (2, 2));
    let got = eng.query("s", 0, i64::MAX, 10).await.unwrap();
    assert_eq!(got, vec![(t0 + 3000, 1.0), (t0 + 4000, 4.0)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clean_restart_preserves_everything_and_does_not_replay_alerts() {
    let dir = tmpdir("restart");
    let t0 = base_ts();
    let mut expected = vec![];
    {
        let eng = Engine::open(cfg(&dir)).unwrap();
        let mut rng = vigil::rng::Rng::new(5);
        let mut pts = vec![];
        for i in 0..600i64 {
            let mut v = 10.0 + rng.normal();
            if i == 500 {
                v += 40.0;
            }
            expected.push((t0 + i * 1000, v));
            pts.push(pt("m.x", t0 + i * 1000, v));
        }
        eng.write(pts).await.unwrap();
        assert!(!eng.alerts.snapshot(10, None).is_empty(), "spike should alert");
        eng.shutdown();
    }
    let eng = Engine::open(cfg(&dir)).unwrap();
    assert_eq!(eng.metrics.replayed_points.get(), 600);
    assert!(eng.alerts.snapshot(10, None).is_empty(), "replay must not re-emit historical alerts");
    let got = eng.query("m.x", 0, i64::MAX, 10_000).await.unwrap();
    assert_eq!(got.len(), 600);
    for (g, e) in got.iter().zip(&expected) {
        assert_eq!(g.0, e.0);
        assert_eq!(g.1.to_bits(), e.1.to_bits());
    }
    // appends continue after recovery
    let o = eng.write(vec![pt("m.x", t0 + 600_000, 1.0)]).await.unwrap();
    assert_eq!(o.accepted, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_at_arbitrary_byte_recovers_a_consistent_prefix() {
    let dir = tmpdir("crash");
    let t0 = base_ts();
    let eng = Engine::open(cfg(&dir)).unwrap();
    let mut orig: std::collections::HashMap<String, Vec<(i64, f64)>> = Default::default();
    let mut rng = vigil::rng::Rng::new(77);
    for round in 0..30i64 {
        let mut pts = vec![];
        for s in 0..10 {
            for k in 0..10i64 {
                let ts = t0 + (round * 10 + k) * 1000;
                let v = rng.normal();
                pts.push(pt(&series_name(s), ts, v));
                orig.entry(series_name(s)).or_default().push((ts, v));
            }
        }
        eng.write(pts).await.unwrap(); // acked with fsync=always => durable
    }
    // simulate kill -9: snapshot the files while the engine is live
    let snap = tmpdir("crash-snap");
    copy_wal_state(&dir, &snap);
    drop(eng);

    // 1. intact snapshot: every acked point is there
    {
        let e = Engine::open(cfg(&snap)).unwrap();
        for (s, v) in &orig {
            assert_eq!(&e.query(s, 0, i64::MAX, 100_000).await.unwrap(), v, "{s}");
        }
    }
    // 2. torn tails at many positions in each shard WAL
    for shard in 0..2 {
        let full = std::fs::read(snap.join(format!("shard-{shard}.wal"))).unwrap();
        for cut in [8, 9, 20, full.len() / 3, full.len() / 2, full.len() - 17, full.len() - 1] {
            let d = tmpdir("crash-cut");
            copy_wal_state(&snap, &d);
            std::fs::write(d.join(format!("shard-{shard}.wal")), &full[..cut]).unwrap();
            let e = Engine::open(cfg(&d)).unwrap_or_else(|er| panic!("shard {shard} cut {cut}: {er}"));
            for (s, v) in &orig {
                let got = e.query(s, 0, i64::MAX, 100_000).await.unwrap();
                assert!(got.len() <= v.len());
                assert_eq!(&got[..], &v[..got.len()], "{s} not a prefix after cut {cut}");
            }
            // and the engine must be fully writable afterwards
            let o = e.write(vec![pt(&series_name(0), t0 + 10_000_000, 1.0)]).await.unwrap();
            assert_eq!(o.accepted, 1);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shard_count_change_is_refused() {
    let dir = tmpdir("reshard");
    {
        let eng = Engine::open(cfg(&dir)).unwrap();
        eng.shutdown();
    }
    let mut c = cfg(&dir);
    c.shards = 3;
    let e = Engine::open(c).err().expect("must refuse");
    assert!(e.to_string().contains("resharding"), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn data_dir_lock_blocks_a_second_live_process_but_not_a_stale_one() {
    let dir = tmpdir("lock");
    let mut child = std::process::Command::new("sleep").arg("30").spawn().unwrap();
    std::fs::write(dir.join("LOCK"), child.id().to_string()).unwrap();
    let e = Engine::open(cfg(&dir)).err().expect("live holder must block");
    assert_eq!(e.kind(), std::io::ErrorKind::AddrInUse);
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(Engine::open(cfg(&dir)).is_ok(), "stale lock must not block restart");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cardinality_cap_bounds_memory() {
    let dir = tmpdir("card");
    let mut c = cfg(&dir);
    c.max_series = 10;
    let eng = Engine::open(c).unwrap();
    let t0 = base_ts();
    let pts: Vec<_> = (0..50).map(|i| pt(&format!("bomb.{i}"), t0, 1.0)).collect();
    let o = eng.write(pts).await.unwrap();
    // global cap 10 over 2 shards => 5 per shard
    assert_eq!(o.accepted, 10, "{o:?}");
    assert_eq!(o.accepted + o.cardinality, 50);
    assert_eq!(eng.metrics.series.get(), 10);
    // existing series keep working at the cap
    let o2 = eng.write(vec![pt("bomb.0", t0 + 1000, 2.0), pt("bomb.1", t0 + 1000, 2.0)]).await.unwrap();
    assert!(o2.accepted <= 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_bounds_memory_per_series() {
    let dir = tmpdir("retain");
    let mut c = cfg(&dir);
    c.chunk_points = 16;
    c.retain_chunks = 2;
    let eng = Engine::open(c).unwrap();
    let t0 = base_ts();
    for r in 0..20 {
        let pts: Vec<_> = (0..100).map(|i| pt("r", t0 + (r * 100 + i) * 1000, 1.0)).collect();
        eng.write(pts).await.unwrap();
    }
    let got = eng.query("r", 0, i64::MAX, 100_000).await.unwrap();
    assert!(got.len() <= 2 * 16 + 16, "{}", got.len());
    assert_eq!(got.last().unwrap().0, t0 + 1999 * 1000, "newest data must be retained");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wal_compaction_bounds_disk_and_survives_restart() {
    let dir = tmpdir("compact");
    let mut c = cfg(&dir);
    c.shards = 1;
    c.chunk_points = 32;
    c.retain_chunks = 4;
    c.wal_max_bytes = 64 * 1024;
    c.fsync = vigil::config::FsyncPolicy::Never;
    let eng = Engine::open(c.clone()).unwrap();
    let t0 = base_ts();
    for r in 0..200i64 {
        let pts: Vec<_> = (0..50).map(|i| pt("c.s", t0 + (r * 50 + i) * 1000, (r * 50 + i) as f64)).collect();
        eng.write(pts).await.unwrap();
    }
    assert!(eng.metrics.wal_compactions.get() > 0, "compaction never ran");
    let before = eng.query("c.s", 0, i64::MAX, 100_000).await.unwrap();
    eng.shutdown();
    let sz = std::fs::metadata(dir.join("shard-0.wal")).unwrap().len();
    assert!(sz < 4 * 64 * 1024, "wal {sz} bytes: unbounded growth");
    let e2 = Engine::open(c).unwrap();
    let after = e2.query("c.s", 0, i64::MAX, 100_000).await.unwrap();
    assert_eq!(before, after);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backpressure_sheds_load_instead_of_growing() {
    let dir = tmpdir("bp");
    let mut c = cfg(&dir);
    c.shards = 1;
    c.queue_cap = 1;
    c.fsync = vigil::config::FsyncPolicy::Always;
    let eng = Arc::new(Engine::open(c).unwrap());
    let t0 = base_ts();
    let mut total_bp = 0u64;
    for round in 0..5 {
        let mut hs = vec![];
        for w in 0..200 {
            let e = eng.clone();
            hs.push(tokio::spawn(async move {
                let pts: Vec<_> = (0..200).map(|i| pt(&format!("w{w}.r{round}"), t0 + i * 1000, i as f64)).collect();
                e.write(pts).await.unwrap()
            }));
        }
        for h in hs {
            let o = h.await.unwrap();
            total_bp += o.backpressured as u64;
            assert_eq!(o.accepted + o.backpressured, 200);
        }
        if total_bp > 0 {
            break;
        }
    }
    assert!(total_bp > 0, "queue_cap=1 under 200 concurrent writers must shed");
    assert_eq!(eng.metrics.rej_backpressure.get(), total_bp);
    assert!(eng.metrics.total_queue_depth() <= 1 + 1, "queue depth must be bounded by cap");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_readers_no_loss_no_dup_in_order() {
    let dir = tmpdir("chaos");
    let mut c = cfg(&dir);
    c.queue_cap = 4; // tiny, to force constant 429-style retries
    c.fsync = vigil::config::FsyncPolicy::Never;
    let eng = Arc::new(Engine::open(c).unwrap());
    let t0 = base_ts();
    const WRITERS: usize = 8;
    const PER: i64 = 3000;
    let mut hs = vec![];
    for w in 0..WRITERS {
        let e = eng.clone();
        hs.push(tokio::spawn(async move {
            // each writer owns 3 series and writes in batches, retrying the
            // WHOLE batch on backpressure exactly like a real client would
            let mut sent = 0i64;
            while sent < PER {
                let n = 100.min(PER - sent);
                let batch: Vec<_> = (0..3)
                    .flat_map(|s| {
                        (0..n).map(move |i| pt(&format!("w{w}.s{s}"), t0 + (sent + i) * 1000, (sent + i) as f64))
                    })
                    .collect();
                loop {
                    let o = e.write(batch.clone()).await.unwrap();
                    if o.backpressured == 0 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                sent += n;
            }
        }));
    }
    // concurrent readers hammering queries while writes are in flight
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut readers = vec![];
    for _ in 0..3 {
        let (e, st) = (eng.clone(), stop.clone());
        readers.push(tokio::spawn(async move {
            while !st.load(std::sync::atomic::Ordering::Relaxed) {
                for w in 0..WRITERS {
                    if let Ok(v) = e.query(&format!("w{w}.s0"), 0, i64::MAX, 100_000).await {
                        assert!(v.windows(2).all(|p| p[0].0 < p[1].0), "query returned out-of-order data");
                    }
                }
                tokio::task::yield_now().await;
            }
        }));
    }
    for h in hs {
        h.await.unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for r in readers {
        r.await.unwrap();
    }
    // exactly-once, in-order
    for w in 0..WRITERS {
        for s in 0..3 {
            let got = eng.query(&format!("w{w}.s{s}"), 0, i64::MAX, 100_000).await.unwrap();
            assert_eq!(got.len() as i64, PER.min(60 * 240), "w{w}.s{s}");
            for (i, (t, v)) in got.iter().enumerate() {
                let k = PER - got.len() as i64 + i as i64;
                assert_eq!(*t, t0 + k * 1000);
                assert_eq!(*v, k as f64);
            }
        }
    }
    assert_eq!(eng.metrics.points_accepted.get(), (WRITERS as i64 * 3 * PER) as u64);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spike_raises_one_incident_alert_with_context() {
    let dir = tmpdir("alert");
    let eng = Engine::open(cfg(&dir)).unwrap();
    let t0 = base_ts();
    let mut rng = vigil::rng::Rng::new(3);
    let mut pts = vec![];
    for i in 0..1000i64 {
        let mut v = 100.0 + 2.0 * rng.normal();
        if (700..703).contains(&i) {
            v += 60.0; // 3-point incident
        }
        pts.push(pt("api.latency", t0 + i * 1000, v));
    }
    eng.write(pts).await.unwrap();
    let a = eng.alerts.snapshot(50, Some("api.latency"));
    let near: Vec<_> = a.iter().filter(|x| x.ts >= t0 + 700_000 && x.ts <= t0 + 703_000).collect();
    assert_eq!(near.len(), 1, "one incident => one alert, got {near:?}");
    assert!(near[0].z > 10.0 && (near[0].expected - 100.0).abs() < 5.0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_after_shutdown_are_rejected() {
    let dir = tmpdir("down");
    let eng = Engine::open(cfg(&dir)).unwrap();
    eng.shutdown();
    assert_eq!(eng.write(vec![pt("a", base_ts(), 1.0)]).await.unwrap_err(), EngineError::ShuttingDown);
    assert!(!eng.ready());
}
