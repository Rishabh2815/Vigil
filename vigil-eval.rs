#![allow(clippy::field_reassign_with_default)]
//! Reproducible evaluation harness. Every number in docs/ comes from running
//! this binary (see docs/BENCHMARKS.md for the exact commands and hardware).
//!
//!   vigil-eval quality   held-out detection quality vs baselines + ablation
//!   vigil-eval sweep     threshold grid on the *tuning* seeds
//!   vigil-eval bench     detector cost, compression ratio, in-process ingest rate

use std::time::Instant;
use vigil::config::FsyncPolicy;
use vigil::detect::{Detector, DetectorConfig, DetectorCtx};
use vigil::rng::Rng;
use vigil::{Config, Engine, Point};

const TUNE_SEEDS: std::ops::Range<u64> = 1..41;
const HELD_OUT_SEEDS: std::ops::Range<u64> = 1001..1101;
const LEN: usize = 20_000;
const TOL: usize = 15;
const COOLDOWN: usize = 20;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum K {
    Spike,
    Shift,
    Burst,
    Subtle,
}

struct Seg {
    start: usize,
    end: usize,
    kind: K,
}

fn gen(seed: u64, len: usize) -> (Vec<f64>, Vec<Seg>) {
    let mut r = Rng::new(seed);
    let seasonal = r.f64() < 0.5;
    let base = 50.0 + r.f64() * 150.0;
    let sigma = 0.5 + r.f64() * 4.0;
    let amp = if seasonal { sigma * (5.0 + r.f64() * 10.0) } else { 0.0 };
    let period = (200 + r.below(400)) as f64;
    let mut x: Vec<f64> =
        (0..len).map(|i| base + amp * (2.0 * std::f64::consts::PI * i as f64 / period).sin()).collect();
    let mut scale = vec![1.0f64; len];
    let mut segs = Vec::new();
    let mut pos = 400 + r.below(300) as usize;
    while pos + 300 < len {
        let sign = if r.f64() < 0.5 { 1.0 } else { -1.0 };
        let roll = r.f64();
        if roll < 0.40 {
            x[pos] += sign * (6.0 + r.f64() * 6.0) * sigma;
            segs.push(Seg { start: pos, end: pos, kind: K::Spike });
            pos += 300 + r.below(600) as usize;
        } else if roll < 0.60 {
            let dur = 60 + r.below(140) as usize;
            let mag = sign * (4.0 + r.f64() * 3.0) * sigma;
            for v in &mut x[pos..pos + dur] {
                *v += mag;
            }
            segs.push(Seg { start: pos, end: pos + dur - 1, kind: K::Shift });
            pos += dur + 300 + r.below(600) as usize;
        } else if roll < 0.80 {
            let dur = 30 + r.below(50) as usize;
            let k = 3.0 + r.f64() * 2.0;
            for s in &mut scale[pos..pos + dur] {
                *s = k;
            }
            segs.push(Seg { start: pos, end: pos + dur - 1, kind: K::Burst });
            pos += dur + 300 + r.below(600) as usize;
        } else {
            // subtle: noise x2..x2.5 for 80..150 points; most single points stay under 4.5 sigma
            let dur = 80 + r.below(70) as usize;
            let k = 2.0 + r.f64() * 0.5;
            for s in &mut scale[pos..pos + dur] {
                *s = k;
            }
            segs.push(Seg { start: pos, end: pos + dur - 1, kind: K::Subtle });
            pos += dur + 300 + r.below(600) as usize;
        }
    }
    for i in 0..len {
        x[i] += sigma * scale[i] * r.normal();
    }
    (x, segs)
}

fn run_vigil(ctx: &DetectorCtx, x: &[f64]) -> Vec<usize> {
    let mut d = Detector::new(ctx);
    x.iter().enumerate().filter_map(|(i, &v)| d.observe(ctx, v).alert.then_some(i)).collect()
}

/// Classic rolling-window k-sigma rule with the same debounce.
fn run_rolling(x: &[f64], w: usize, k: f64) -> Vec<usize> {
    let mut out = Vec::new();
    let mut quiet = COOLDOWN;
    for i in w..x.len() {
        let win = &x[i - w..i];
        let m = win.iter().sum::<f64>() / w as f64;
        let sd = (win.iter().map(|v| (v - m) * (v - m)).sum::<f64>() / w as f64).sqrt().max(1e-9);
        if (x[i] - m).abs() > k * sd {
            if quiet >= COOLDOWN {
                out.push(i);
            }
            quiet = 0;
        } else {
            quiet += 1;
        }
    }
    out
}

#[derive(Default, Clone)]
struct Score {
    total: [usize; 4],
    hit: [usize; 4],
    fp: usize,
    dup: usize,
    alerts: usize,
    points: usize,
    delays: Vec<usize>,
}

fn kidx(k: K) -> usize {
    match k {
        K::Spike => 0,
        K::Shift => 1,
        K::Burst => 2,
        K::Subtle => 3,
    }
}

fn score(s: &mut Score, segs: &[Seg], alerts: &[usize], len: usize) {
    s.points += len;
    s.alerts += alerts.len();
    let mut seg_hit = vec![false; segs.len()];
    for &a in alerts {
        let m = segs.iter().position(|g| a >= g.start && a <= g.end + TOL);
        match m {
            Some(j) => {
                if seg_hit[j] {
                    s.dup += 1;
                } else {
                    seg_hit[j] = true;
                    s.delays.push(a.saturating_sub(segs[j].start));
                }
            }
            None => s.fp += 1,
        }
    }
    for (j, g) in segs.iter().enumerate() {
        s.total[kidx(g.kind)] += 1;
        if seg_hit[j] {
            s.hit[kidx(g.kind)] += 1;
        }
    }
}

impl Score {
    fn hits(&self) -> usize {
        self.hit.iter().sum()
    }
    fn total_segs(&self) -> usize {
        self.total.iter().sum()
    }
    fn precision(&self) -> f64 {
        let h = self.hits() as f64;
        if h + self.fp as f64 == 0.0 {
            0.0
        } else {
            h / (h + self.fp as f64)
        }
    }
    fn recall(&self) -> f64 {
        self.hits() as f64 / self.total_segs().max(1) as f64
    }
    fn f1(&self) -> f64 {
        let (p, r) = (self.precision(), self.recall());
        if p + r == 0.0 {
            0.0
        } else {
            2.0 * p * r / (p + r)
        }
    }
    fn rec_k(&self, k: usize) -> f64 {
        self.hit[k] as f64 / self.total[k].max(1) as f64
    }
    fn fp_per_100k(&self) -> f64 {
        self.fp as f64 / self.points as f64 * 1e5
    }
    fn median_delay(&self) -> usize {
        let mut d = self.delays.clone();
        d.sort();
        d.get(d.len() / 2).copied().unwrap_or(0)
    }
    fn row(&self, name: &str) -> String {
        format!(
            "| {:<34} | {:>5.1}% | {:>5.1}% | {:>5.3} | {:>5.1}% | {:>5.1}% | {:>5.1}% | {:>5.1}% | {:>7.1} | {:>4} |",
            name,
            self.precision() * 100.0,
            self.recall() * 100.0,
            self.f1(),
            self.rec_k(0) * 100.0,
            self.rec_k(1) * 100.0,
            self.rec_k(2) * 100.0,
            self.rec_k(3) * 100.0,
            self.fp_per_100k(),
            self.median_delay()
        )
    }
}

fn header() {
    println!(
        "| {:<34} | {:>6} | {:>6} | {:>5} | {:>6} | {:>6} | {:>6} | {:>6} | {:>7} | {:>4} |",
        "detector", "prec", "recall", "F1", "spike", "shift", "burst", "subtle", "FP/100k", "lag"
    );
    println!(
        "|{:-<36}|{:-<8}|{:-<8}|{:-<7}|{:-<8}|{:-<8}|{:-<8}|{:-<8}|{:-<9}|{:-<6}|",
        "", "", "", "", "", "", "", "", "", ""
    );
}

fn eval_vigil(cfg: &DetectorConfig, seeds: std::ops::Range<u64>) -> Score {
    let ctx = DetectorCtx::new(cfg.clone());
    let mut s = Score::default();
    for seed in seeds {
        let (x, segs) = gen(seed, LEN);
        score(&mut s, &segs, &run_vigil(&ctx, &x), LEN);
    }
    s
}

fn quality() {
    let n_series = HELD_OUT_SEEDS.end - HELD_OUT_SEEDS.start;
    let mut total_segs = 0;
    for seed in HELD_OUT_SEEDS {
        total_segs += gen(seed, LEN).1.len();
    }
    println!(
        "Held-out set: {n_series} series x {LEN} points = {} points, {total_segs} labelled anomaly segments",
        n_series as usize * LEN
    );
    println!(
        "(seeds {}..{}; defaults chosen on tuning seeds {}..{}, never on these)\n",
        HELD_OUT_SEEDS.start, HELD_OUT_SEEDS.end, TUNE_SEEDS.start, TUNE_SEEDS.end
    );
    header();

    let full = DetectorConfig::default();
    let mut zonly = DetectorConfig::default();
    zonly.vol_ratio = 1e9; // volatility rule can never fire
    let mut with_hst = DetectorConfig::default();
    with_hst.hst_enabled = true;

    let full_s = eval_vigil(&full, HELD_OUT_SEEDS);
    println!("{}", full_s.row("Vigil (Holt + volatility, default)"));
    println!("{}", eval_vigil(&zonly, HELD_OUT_SEEDS).row("  ablation: Holt z-score only"));
    println!("{}", eval_vigil(&with_hst, HELD_OUT_SEEDS).row("  + experimental HST (isolation forest)"));

    for (name, w, k) in [
        ("rolling 3-sigma (w=100)", 100, 3.0),
        ("rolling 4.5-sigma (w=100)", 100, 4.5),
        ("rolling 3-sigma (w=500)", 500, 3.0),
    ] {
        let mut s = Score::default();
        for seed in HELD_OUT_SEEDS {
            let (x, segs) = gen(seed, LEN);
            score(&mut s, &segs, &run_rolling(&x, w, k), LEN);
        }
        println!("{}", s.row(name));
    }
    println!(
        "\nVigil: {} alerts total, {} false positives, {} extra in-incident alerts, {}/{} segments hit",
        full_s.alerts,
        full_s.fp,
        full_s.dup,
        full_s.hits(),
        full_s.total_segs()
    );
    println!("Scoring: alert matches a segment if it lands in [start, end+{TOL}]; one TP per segment; alerts outside any segment are FPs; 'lag' = median points from segment start to first alert.");
}

fn sweep() {
    println!("Tuning seeds {}..{} ({} series)\n", TUNE_SEEDS.start, TUNE_SEEDS.end, TUNE_SEEDS.end - TUNE_SEEDS.start);
    println!("| z_thr | vol_ratio | vol_hits/10 | prec | recall | burst | subtle | F1 | FP/100k |");
    println!("|---|---|---|---|---|---|---|---|---|");
    let mut best = (0.0, 0.0, 0.0, 0u32);
    for z in [4.0, 4.5, 5.0] {
        let mut grid: Vec<(f64, u32)> = vec![(99.0, 7)];
        for r in [1.5, 1.7, 1.9, 2.1] {
            for m in [5u32, 7, 9] {
                grid.push((r, m));
            }
        }
        for (r, m) in grid {
            let mut c = DetectorConfig::default();
            c.z_threshold = z;
            c.vol_ratio = r;
            c.vol_hits = m;
            let s = eval_vigil(&c, TUNE_SEEDS);
            println!(
                "| {z} | {r} | {m} | {:.3} | {:.3} | {:.3} | {:.3} | {:.3} | {:.1} |",
                s.precision(),
                s.recall(),
                s.rec_k(2),
                s.rec_k(3),
                s.f1(),
                s.fp_per_100k()
            );
            if s.f1() > best.0 {
                best = (s.f1(), z, r, m);
            }
        }
    }
    println!("\nbest on tuning seeds: F1={:.3} z_thr={} vol_ratio={} vol_hits={}", best.0, best.1, best.2, best.3);
}

fn gorilla_bytes(name: &str, pts: &[(i64, f64)]) {
    let mut total = 0usize;
    for c in pts.chunks(240) {
        let mut e = vigil::gorilla::Encoder::new();
        for &(t, v) in c {
            e.push(t, v);
        }
        total += e.finish().len();
    }
    println!(
        "| {:<44} | {:>6.2} | {:>5.1}x |",
        name,
        total as f64 / pts.len() as f64,
        16.0 * pts.len() as f64 / total as f64
    );
}

fn bench() {
    println!("cores available: {}", std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1));
    let ctx = DetectorCtx::new(DetectorConfig::default());
    let (x, _) = gen(7, 2_000_000);
    let mut d = Detector::new(&ctx);
    let t = Instant::now();
    let mut alerts = 0u64;
    for &v in &x {
        alerts += d.observe(&ctx, v).alert as u64;
    }
    let el = t.elapsed();
    println!(
        "\n## Detector\n{} points in {:.3}s = {:.0} ns/point = {:.2} M points/s/core ({} alerts)",
        x.len(),
        el.as_secs_f64(),
        el.as_nanos() as f64 / x.len() as f64,
        x.len() as f64 / el.as_secs_f64() / 1e6,
        alerts
    );
    println!("state per series: {} bytes", d.mem_bytes());

    println!("\n## Gorilla compression (chunks of 240 points; raw = 16 B/point)\n");
    println!("| dataset | B/point | ratio |\n|---|---|---|");
    let t0 = 1_700_000_000_000i64;
    let (g, _) = gen(11, 100_000);
    let regular: Vec<_> = g.iter().enumerate().map(|(i, &v)| (t0 + i as i64 * 1000, v)).collect();
    gorilla_bytes("noisy float gauge, 1 s cadence", &regular);
    let mut r = Rng::new(3);
    let jitter: Vec<_> =
        g.iter().enumerate().map(|(i, &v)| (t0 + i as i64 * 1000 + (r.below(41) as i64 - 20), v)).collect();
    gorilla_bytes("noisy float gauge, +-20 ms timestamp jitter", &jitter);
    let rounded: Vec<_> =
        g.iter().enumerate().map(|(i, &v)| (t0 + i as i64 * 1000, (v * 100.0).round() / 100.0)).collect();
    gorilla_bytes("gauge rounded to 2 decimals", &rounded);
    let mut c = 0.0;
    let counter: Vec<_> = (0..100_000)
        .map(|i| {
            c += r.below(5) as f64;
            (t0 + i as i64 * 1000, c)
        })
        .collect();
    gorilla_bytes("integer counter (monotone, small steps)", &counter);
    let flat: Vec<_> = (0..100_000).map(|i| (t0 + i as i64 * 1000, 42.0)).collect();
    gorilla_bytes("constant value", &flat);

    println!("\n## In-process engine ingest (no HTTP)\n");
    println!("| fsync policy | shards | points/s | p50 batch ms | p99 batch ms |\n|---|---|---|---|---|");
    for (i, (name, pol)) in [
        ("never", FsyncPolicy::Never),
        ("interval:100ms", FsyncPolicy::Interval(std::time::Duration::from_millis(100))),
        ("always (group commit)", FsyncPolicy::Always),
    ]
    .into_iter()
    .enumerate()
    {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let dir = std::env::temp_dir().join(format!("vigil-bench-{}-{}", std::process::id(), i));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = Config::default();
        cfg.data_dir = dir.clone();
        cfg.fsync = pol;
        cfg.self_monitor = false;
        cfg.max_series = 1_000_000;
        let eng = Engine::open(cfg).unwrap();
        let shards = eng.shard_count();
        let (pps, p50, p99) = rt.block_on(async {
            let base = vigil::engine::now_ms() - 10_000_000;
            let dur = std::time::Duration::from_secs(4);
            let start = Instant::now();
            let mut hs = vec![];
            for w in 0..4u64 {
                let e = eng.clone();
                hs.push(tokio::spawn(async move {
                    let mut lat = Vec::new();
                    let mut sent = 0u64;
                    let mut step = 0i64;
                    while start.elapsed() < dur {
                        let mut pts = Vec::with_capacity(1000);
                        for s in 0..250 {
                            for k in 0..4 {
                                pts.push(Point {
                                    series: format!("bench.w{w}.s{s}"),
                                    ts: base + step + k,
                                    val: (step + k) as f64 * 0.01,
                                });
                            }
                        }
                        let t = Instant::now();
                        match e.write(pts).await {
                            Ok(o) if o.backpressured == 0 => {
                                step += 4;
                                sent += o.accepted as u64;
                                lat.push(t.elapsed().as_secs_f64() * 1e3);
                            }
                            _ => {
                                // retry the same timestamps (idempotent by design)
                                tokio::task::yield_now().await;
                            }
                        }
                    }
                    (sent, lat)
                }));
            }
            let mut total = 0u64;
            let mut lat = Vec::new();
            for h in hs {
                let (s, l) = h.await.unwrap();
                total += s;
                lat.extend(l);
            }
            lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let q = |p: f64| {
                lat.get(((lat.len() as f64 * p) as usize).min(lat.len().saturating_sub(1))).copied().unwrap_or(0.0)
            };
            (total as f64 / start.elapsed().as_secs_f64(), q(0.5), q(0.99))
        });
        println!("| {name} | {shards} | {:.0} | {:.2} | {:.2} |", pps, p50, p99);
        eng.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

fn diag() {
    let ctx = DetectorCtx::new(DetectorConfig::default());
    let mut normal = Vec::new();
    let mut burst = Vec::new();
    let mut zburst = Vec::new();
    let mut znormal = Vec::new();
    for seed in TUNE_SEEDS {
        let (x, segs) = gen(seed, LEN);
        let mut d = Detector::new(&ctx);
        for (i, &v) in x.iter().enumerate() {
            let vd = d.observe(&ctx, v);
            if i < 200 {
                continue;
            }
            let in_burst = segs.iter().any(|g| g.kind == K::Burst && i >= g.start && i <= g.end);
            let near_any = segs.iter().any(|g| i + 40 >= g.start && i <= g.end + 60);
            if in_burst {
                burst.push(vd.hst);
                zburst.push(vd.z.abs());
            } else if !near_any {
                normal.push(vd.hst);
                znormal.push(vd.z.abs());
            }
        }
    }
    let q = |v: &mut Vec<f64>, p: f64| {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v[((v.len() as f64 * p) as usize).min(v.len() - 1)]
    };
    for (n, v) in [
        ("hst normal", &mut normal),
        ("hst burst", &mut burst),
        ("|z| normal", &mut znormal),
        ("|z| burst", &mut zburst),
    ] {
        println!(
            "{n:<12} n={:>7} p50={:.3} p90={:.3} p99={:.3} p99.9={:.3}",
            v.len(),
            q(v, 0.5),
            q(v, 0.9),
            q(v, 0.99),
            q(v, 0.999)
        );
    }
}

fn sweep_shape() {
    println!("| trees | depth | window | hst_thr | hits | prec | recall | subtle | F1 | FP/100k | state B/series |");
    println!("|---|---|---|---|---|---|---|---|---|---|---|");
    for (t, d, w) in [(8usize, 5usize, 64u16), (16, 7, 128), (25, 8, 256)] {
        for h in [0.3, 0.5, 0.7] {
            for m in [3u32, 5] {
                let mut c = DetectorConfig::default();
                c.z_threshold = 4.0;
                c.hst_enabled = true;
                c.hst_trees = t;
                c.hst_depth = d;
                c.hst_window = w;
                c.hst_threshold = h;
                c.hst_min_hits = m;
                let ctx = DetectorCtx::new(c.clone());
                let mem = Detector::new(&ctx).mem_bytes();
                let s = eval_vigil(&c, TUNE_SEEDS);
                println!(
                    "| {t} | {d} | {w} | {h} | {m} | {:.3} | {:.3} | {:.3} | {:.3} | {:.1} | {mem} |",
                    s.precision(),
                    s.recall(),
                    s.rec_k(3),
                    s.f1(),
                    s.fp_per_100k()
                );
            }
        }
    }
}

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("sweep-shape") => sweep_shape(),
        Some("diag") => diag(),
        Some("quality") => quality(),
        Some("sweep") => sweep(),
        Some("bench") => bench(),
        _ => {
            eprintln!("usage: vigil-eval <quality|sweep|bench>");
            std::process::exit(2);
        }
    }
}
