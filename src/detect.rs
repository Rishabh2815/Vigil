//! Online anomaly detection, O(1) per point, no training phase, no Python.
//!
//! Two complementary models run per series and are fused:
//!
//! 1. **Robust Holt forecaster** (double exponential smoothing). One-step
//!    residual `e = x - (level + trend)` is standardised by an EWMA variance
//!    that is *winsorised* (residuals clipped at `clip_sigma`) so a spike
//!    cannot inflate its own yardstick. Catches spikes and, via a run-length
//!    rule, level shifts (after which the model re-bases instead of alerting
//!    forever).
//! 2. **Half-Space Trees** (Tan, Ting & Liu, IJCAI 2011), a streaming
//!    isolation-forest variant, over features
//!    `[z, z_prev, volatility]`. Catches *joint* patterns that no single
//!    z-score sees, notably variance bursts. The tree **structure is shared
//!    by every series** (splits are data-independent in the HST design);
//!    each series keeps only two u16 mass counters per node. That is what
//!    makes ~2 KB/series possible instead of ~20 KB.
//!
//! Alerts are debounced into incidents (`cooldown`) so a burst raises one
//! alert, not hundreds.

use crate::rng::Rng;

const DIM: usize = 3;

#[derive(Clone, Debug)]
pub struct DetectorConfig {
    pub alpha: f64,
    pub beta: f64,
    pub gamma: f64,
    pub warmup: u32,
    pub clip_sigma: f64,
    pub z_threshold: f64,
    pub z_soft: f64,
    pub shift_len: u32,
    pub cooldown: u32,
    pub hst_trees: usize,
    pub hst_depth: usize,
    pub hst_window: u16,
    pub hst_threshold: f64,
    /// Experimental isolation-forest detector. Off by default: see docs/ML.md
    /// (it did not beat the volatility-ratio rule on any benchmark).
    pub hst_enabled: bool,
    /// Volatility-regime rule: alert when short-term mean |residual| exceeds
    /// `vol_ratio` x the slow calm baseline in >= `vol_hits` of the last 10 points.
    pub vol_ratio: f64,
    pub vol_hits: u32,
    /// Alert on HST only if >= this many of the last 8 points scored above `hst_threshold`.
    pub hst_min_hits: u32,
    /// Slow variance smoothing: the 'calm baseline' the volatility feature compares against.
    pub gamma_slow: f64,
    pub rel_sigma_floor: f64,
    pub abs_sigma_floor: f64,
    pub seed: u64,
}

impl Default for DetectorConfig {
    fn default() -> Self {
        DetectorConfig {
            alpha: 0.15,
            beta: 0.02,
            gamma: 0.02,
            warmup: 64,
            clip_sigma: 3.0,
            z_threshold: 4.5,
            z_soft: 3.0,
            shift_len: 6,
            cooldown: 20,
            hst_trees: 8,
            hst_depth: 5,
            hst_window: 64,
            hst_threshold: 0.5,
            hst_enabled: false,
            vol_ratio: 1.7,
            vol_hits: 5,
            hst_min_hits: 3,
            gamma_slow: 0.003,
            rel_sigma_floor: 1e-4,
            abs_sigma_floor: 1e-9,
            seed: 0x5EED_0001,
        }
    }
}

impl DetectorConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !(0.0 < self.alpha
            && self.alpha < 1.0
            && 0.0 <= self.beta
            && self.beta < 1.0
            && 0.0 < self.gamma
            && self.gamma < 1.0)
        {
            return Err("alpha/beta/gamma out of range".into());
        }
        if self.hst_window < 8 || self.hst_window > 60_000 {
            return Err("hst_window must be in 8..=60000".into());
        }
        if self.hst_trees == 0 || self.hst_depth == 0 || self.hst_depth > 12 {
            return Err("hst_trees >= 1 and 1 <= hst_depth <= 12".into());
        }
        Ok(())
    }
}

/// Shared, immutable Half-Space-Tree structure.
pub struct HstShape {
    trees: usize,
    depth: usize,
    nodes: usize, // per tree
    inner: usize, // internal nodes per tree
    dims: Vec<u8>,
    vals: Vec<f32>,
}

impl HstShape {
    pub fn new(trees: usize, depth: usize, seed: u64) -> HstShape {
        let nodes = (1usize << (depth + 1)) - 1;
        let inner = (1usize << depth) - 1;
        let mut s =
            HstShape { trees, depth, nodes, inner, dims: vec![0; trees * inner], vals: vec![0.0; trees * inner] };
        let mut rng = Rng::new(seed);
        for t in 0..trees {
            let mut lo = [0f32; DIM];
            let mut hi = [0f32; DIM];
            for q in 0..DIM {
                let sv = rng.f64();
                let m = sv.max(1.0 - sv);
                lo[q] = (sv - 2.0 * m) as f32;
                hi[q] = (sv + 2.0 * m) as f32;
            }
            s.build(&mut rng, t, 0, 0, lo, hi);
        }
        s
    }

    fn build(&mut self, rng: &mut Rng, tree: usize, idx: usize, level: usize, lo: [f32; DIM], hi: [f32; DIM]) {
        if level == self.depth {
            return;
        }
        let q = rng.below(DIM as u64) as usize;
        let p = (lo[q] + hi[q]) * 0.5;
        let si = tree * self.inner + idx;
        self.dims[si] = q as u8;
        self.vals[si] = p;
        let mut hl = hi;
        hl[q] = p;
        let mut lr = lo;
        lr[q] = p;
        self.build(rng, tree, 2 * idx + 1, level + 1, lo, hl);
        self.build(rng, tree, 2 * idx + 2, level + 1, lr, hi);
    }

    pub fn state_len(&self) -> usize {
        self.trees * self.nodes
    }
}

/// Per-series mutable HST mass profile.
struct HstState {
    r: Vec<u16>, // reference-window mass
    l: Vec<u16>, // latest-window mass
    seen: u16,
    ready: bool,
}

impl HstState {
    fn new(shape: &HstShape) -> Self {
        HstState { r: vec![0; shape.state_len()], l: vec![0; shape.state_len()], seen: 0, ready: false }
    }

    /// Returns the anomaly score in [0,1] (1 = most anomalous); 0 until the
    /// first reference window is complete.
    fn score_and_update(&mut self, shape: &HstShape, window: u16, f: &[f32; DIM]) -> f64 {
        let size_limit = ((window as f64 * 0.1) as u16).max(1);
        let mut raw = 0.0f64;
        for t in 0..shape.trees {
            let base = t * shape.nodes;
            let ibase = t * shape.inner;
            let mut idx = 0usize;
            let mut level = 0usize;
            let mut stopped = !self.ready;
            loop {
                let g = base + idx;
                self.l[g] = self.l[g].saturating_add(1);
                if !stopped && (self.r[g] <= size_limit || level == shape.depth) {
                    raw += self.r[g] as f64 * (1u64 << level) as f64;
                    stopped = true;
                }
                if level == shape.depth {
                    break;
                }
                let si = ibase + idx;
                idx = if f[shape.dims[si] as usize] < shape.vals[si] { 2 * idx + 1 } else { 2 * idx + 2 };
                level += 1;
            }
        }
        let was_ready = self.ready;
        self.seen += 1;
        if self.seen >= window {
            self.r.copy_from_slice(&self.l);
            self.l.fill(0);
            self.seen = 0;
            self.ready = true;
        }
        if !was_ready {
            return 0.0;
        }
        let norm = raw / (shape.trees as f64 * window as f64);
        1.0 / (1.0 + norm)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Spike,
    Burst,
    LevelShift,
}

impl Kind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Kind::Spike => "spike",
            Kind::Burst => "burst",
            Kind::LevelShift => "level_shift",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Verdict {
    pub z: f64,
    pub hst: f64,
    pub expected: f64,
    pub sigma: f64,
    /// Set when this point is anomalous (may be many consecutive points).
    pub kind: Option<Kind>,
    /// Set on the first point of an incident (debounced): the thing to page on.
    pub alert: bool,
}

pub struct DetectorCtx {
    pub cfg: DetectorConfig,
    pub shape: HstShape,
}

impl DetectorCtx {
    pub fn new(cfg: DetectorConfig) -> DetectorCtx {
        let shape = HstShape::new(cfg.hst_trees, cfg.hst_depth, cfg.seed);
        DetectorCtx { cfg, shape }
    }
}

pub struct Detector {
    n: u64,
    level: f64,
    trend: f64,
    var: f64,
    prev_z: f64,
    var_slow: f64,
    abs_fast: f64,
    hits: u8,
    vhits: u16,
    run_len: u32,
    run_sign: i8,
    quiet: u32,
    hst: Option<HstState>,
}

#[inline]
fn squash(x: f64) -> f32 {
    (0.5 + 0.5 * (x / 3.0).tanh()) as f32
}

impl Detector {
    pub fn new(ctx: &DetectorCtx) -> Detector {
        Detector {
            n: 0,
            level: 0.0,
            trend: 0.0,
            var: 0.0,
            prev_z: 0.0,
            var_slow: 0.0,
            abs_fast: 0.0,
            hits: 0,
            vhits: 0,
            run_len: 0,
            run_sign: 0,
            quiet: ctx.cfg.cooldown,
            hst: if ctx.cfg.hst_enabled { Some(HstState::new(&ctx.shape)) } else { None },
        }
    }

    pub fn mem_bytes(&self) -> usize {
        std::mem::size_of::<Detector>() + self.hst.as_ref().map_or(0, |h| (h.r.len() + h.l.len()) * 2)
    }

    pub fn observe(&mut self, ctx: &DetectorCtx, x: f64) -> Verdict {
        let c = &ctx.cfg;
        let neutral = |expected: f64| Verdict { z: 0.0, hst: 0.0, expected, sigma: 0.0, kind: None, alert: false };
        if !x.is_finite() {
            return neutral(self.level + self.trend);
        }
        self.n += 1;
        if self.n == 1 {
            self.level = x;
            return neutral(x);
        }

        let forecast = self.level + self.trend;
        let e = x - forecast;
        let floor = c.abs_sigma_floor + c.rel_sigma_floor * self.level.abs();
        let sigma = self.var.sqrt().max(floor);
        let z = e / sigma;
        let warm = self.n > c.warmup as u64;

        let mut kind = None;
        let mut hst_score = 0.0;
        let mut shift = false;

        if warm {
            // Volatility regime: short-term mean |residual| relative to a SLOW calm
            // baseline. (Relative to the fast sigma it would hide bursts, because
            // that sigma adapts to the burst within ~15 points.)
            let sigma_slow = self.var_slow.sqrt().max(floor);
            let ratio = (self.abs_fast / (0.798 * sigma_slow)).max(1e-3);
            self.vhits = ((self.vhits << 1) | (ratio >= c.vol_ratio) as u16) & 0x3FF;
            let vol_burst = self.vhits.count_ones() >= c.vol_hits;

            let mut hst_burst = false;
            if let Some(h) = self.hst.as_mut() {
                let f = [squash(z), squash(self.prev_z), squash(4.0 * ratio.ln())];
                hst_score = h.score_and_update(&ctx.shape, c.hst_window, &f);
                self.hits = (self.hits << 1) | (hst_score >= c.hst_threshold) as u8;
                hst_burst = self.hits.count_ones() >= c.hst_min_hits;
            }

            let spike = z.abs() >= c.z_threshold;
            let burst = !spike && (vol_burst || hst_burst);

            // level-shift run-length rule
            if z.abs() >= c.z_soft {
                let s = if z > 0.0 { 1 } else { -1 };
                if s == self.run_sign {
                    self.run_len += 1;
                } else {
                    self.run_sign = s;
                    self.run_len = 1;
                }
            } else {
                self.run_len = 0;
                self.run_sign = 0;
            }
            if self.run_len >= c.shift_len {
                shift = true;
                self.run_len = 0;
                self.run_sign = 0;
            }
            kind = if shift {
                Some(Kind::LevelShift)
            } else if spike {
                Some(Kind::Spike)
            } else if burst {
                Some(Kind::Burst)
            } else {
                None
            };
        } else {
            // feed the HST reference window with calm, neutral features during warmup
            // (do nothing: the profile starts learning once z is meaningful)
        }

        // --- model update (winsorised so anomalies don't poison the baseline)
        let clip = c.clip_sigma * sigma;
        let ec = if warm { e.clamp(-clip, clip) } else { e };
        let ge = c.gamma.max(1.0 / (self.n as f64 - 1.0).max(1.0));
        self.var = (1.0 - ge) * self.var + ge * ec * ec;
        let gs = c.gamma_slow.max(1.0 / (self.n as f64 - 1.0).max(1.0));
        self.var_slow = (1.0 - gs) * self.var_slow + gs * ec * ec;
        let fa = if self.n == 2 { 1.0 } else { 0.15 };
        self.abs_fast = (1.0 - fa) * self.abs_fast + fa * e.abs().min(6.0 * sigma);
        let xc = forecast + ec;
        let new_level = c.alpha * xc + (1.0 - c.alpha) * forecast;
        self.trend = c.beta * (new_level - self.level) + (1.0 - c.beta) * self.trend;
        self.level = new_level;
        if shift {
            // regime change: re-base on the new level instead of alerting forever
            self.level = x;
            self.trend = 0.0;
        }
        self.prev_z = if warm { z.clamp(-10.0, 10.0) } else { 0.0 };

        // --- incident debouncing
        let anomalous = kind.is_some();
        let alert = (anomalous && self.quiet >= c.cooldown) || shift;
        if anomalous {
            self.quiet = 0;
        } else {
            self.quiet = self.quiet.saturating_add(1);
        }

        Verdict { z, hst: hst_score, expected: forecast, sigma, kind, alert }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx() -> DetectorCtx {
        DetectorCtx::new(DetectorConfig::default())
    }

    #[test]
    fn shape_is_well_formed() {
        let s = HstShape::new(8, 5, 1);
        assert_eq!(s.nodes, 63);
        assert_eq!(s.inner, 31);
        assert!(s.dims.iter().all(|&d| (d as usize) < DIM));
        assert!(s.vals.iter().all(|v| v.is_finite()));
    }

    #[test]
    fn constant_series_is_quiet() {
        let c = ctx();
        let mut d = Detector::new(&c);
        let mut alerts = 0;
        for _ in 0..5000 {
            if d.observe(&c, 100.0).alert {
                alerts += 1;
            }
        }
        assert_eq!(alerts, 0);
    }

    #[test]
    fn gaussian_noise_has_low_false_alarm_rate() {
        let c = ctx();
        let mut d = Detector::new(&c);
        let mut r = Rng::new(42);
        let mut alerts = 0;
        let n = 50_000;
        for _ in 0..n {
            if d.observe(&c, 50.0 + 2.0 * r.normal()).alert {
                alerts += 1;
            }
        }
        let rate = alerts as f64 / n as f64;
        assert!(rate < 0.003, "false alert rate {rate} ({alerts} alerts / {n})");
    }

    #[test]
    fn detects_spike_and_recovers() {
        let c = ctx();
        let mut d = Detector::new(&c);
        let mut r = Rng::new(1);
        for _ in 0..500 {
            d.observe(&c, 10.0 + r.normal());
        }
        let v = d.observe(&c, 10.0 + 12.0);
        assert!(v.alert && v.kind == Some(Kind::Spike), "{v:?}");
        // baseline must not be poisoned: normal points right after are fine
        let mut false_alerts = 0;
        for _ in 0..200 {
            if d.observe(&c, 10.0 + r.normal()).alert {
                false_alerts += 1;
            }
        }
        assert!(false_alerts <= 1, "{false_alerts}");
    }

    #[test]
    fn detects_level_shift_then_rebases() {
        let c = ctx();
        let mut d = Detector::new(&c);
        let mut r = Rng::new(2);
        for _ in 0..500 {
            d.observe(&c, 10.0 + r.normal());
        }
        let mut got_shift = false;
        for _ in 0..100 {
            let v = d.observe(&c, 10.0 + 8.0 + r.normal());
            if v.kind == Some(Kind::LevelShift) {
                got_shift = true;
            }
        }
        assert!(got_shift);
        // after re-basing, the new level is the normal
        let mut a = 0;
        for _ in 0..300 {
            if d.observe(&c, 18.0 + r.normal()).alert {
                a += 1;
            }
        }
        assert!(a <= 2, "{a}");
    }

    #[test]
    fn detects_subtle_variance_burst_that_point_zscores_miss() {
        let c = ctx();
        let mut d = Detector::new(&c);
        let mut r = Rng::new(21);
        for _ in 0..1500 {
            d.observe(&c, 10.0 + r.normal());
        }
        let mut burst_alert = false;
        for _ in 0..120 {
            // noise x2.2: individual points rarely exceed the 4.5-sigma spike threshold
            let v = d.observe(&c, 10.0 + 2.2 * r.normal());
            burst_alert |= v.alert && v.kind == Some(Kind::Burst);
        }
        assert!(burst_alert, "volatility-regime rule should flag a sustained 2.2x noise increase");
    }

    #[test]
    fn deterministic_given_seed_and_input() {
        let c = ctx();
        let run = || {
            let mut d = Detector::new(&c);
            let mut r = Rng::new(9);
            (0..2000).map(|i| d.observe(&c, (i as f64 * 0.05).sin() * 5.0 + r.normal()).z.to_bits()).collect::<Vec<_>>()
        };
        assert_eq!(run(), run());
    }

    #[test]
    fn non_finite_input_never_panics_or_poisons() {
        let c = ctx();
        let mut d = Detector::new(&c);
        for i in 0..200 {
            d.observe(&c, i as f64);
        }
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let v = d.observe(&c, bad);
            assert!(!v.alert);
        }
        let v = d.observe(&c, 200.0);
        assert!(v.z.is_finite());
    }

    #[test]
    fn per_series_memory_is_small() {
        let c = ctx();
        let d = Detector::new(&c);
        assert!(d.mem_bytes() < 300, "{}", d.mem_bytes());
        let cfg = DetectorConfig { hst_enabled: true, ..Default::default() };
        let c2 = DetectorCtx::new(cfg);
        assert!(Detector::new(&c2).mem_bytes() < 3000);
    }
}
