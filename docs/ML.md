# ML: online anomaly detection

## What runs per series (O(1) per point, ~20 ns, 128 B of state)
1. **Robust Holt forecaster.** Level/trend by double exponential smoothing; one-step residual `e = x - (level+trend)`;
   standardised by an EWMA variance `sigma`. The variance and level updates use a **winsorised** residual
   (clipped at 3σ) so an outlier cannot inflate its own yardstick or drag the baseline. `|z| >= 4.5` ⇒ **spike**.
2. **Level-shift rule.** `>= 6` consecutive same-sign `|z| >= 3` ⇒ **level_shift**, after which the model *re-bases* on the
   new level instead of alerting forever.
3. **Volatility-regime rule.** `abs_fast` = EWMA(|e|, α=0.15) compared with a **slow calm baseline** `sigma_slow`
   (γ=0.003). Ratio ≥ 1.7 in ≥ 5 of the last 10 points ⇒ **burst**. The baseline must be slow: relative to the
   fast `sigma`, a burst hides itself because that sigma adapts within ~15 points.
4. **Incident debouncing.** A cooldown of 20 quiet points collapses a burst into one alert.

Non-finite input is ignored (and rejected earlier at the API). Detectors are deterministic given input order, which is
what lets WAL replay rebuild their state exactly (tested).

## Evaluation protocol (all reproducible: `vigil-eval sweep|quality|sweep-shape`)
* **Data:** synthetic series, 20,000 points each, half with a seasonal sinusoid, random level/noise, with injected labelled anomalies:
  spikes (6–12σ), level shifts (4–7σ, 60–200 pts), variance bursts (3–5× noise, 30–80 pts), **subtle** bursts (2–2.5× noise, 80–150 pts).
* **Tuning vs held-out:** thresholds were chosen on seeds 1–40 only; results below are on seeds 1001–1100 (100 series, 2 M points,
  2,967 labelled anomalies) that were never used for tuning.
* **Scoring:** an alert hits a segment if it lands in `[start, end+15]`; one true positive per segment; alerts outside any segment are false
  positives; extra alerts inside an incident are counted separately, not as TPs. `lag` = median points from segment start to first alert.
* **Baselines:** classic rolling-window k-σ with the *same* 20-point debounce.

## Results (held-out)
Held-out set: 100 series x 20000 points = 2000000 points, 2967 labelled anomaly segments

| detector                           |   prec | recall |    F1 |  spike |  shift |  burst | subtle | FP/100k |  lag |
|------------------------------------|--------|--------|-------|--------|--------|--------|--------|---------|------|
| Vigil (Holt + volatility, default) |  98.9% |  98.0% | 0.985 |  96.6% |  97.9% | 100.0% |  98.7% |     1.6 |    0 |
|   ablation: Holt z-score only      |  99.6% |  78.2% | 0.876 |  96.6% |  79.2% |  88.1% |  31.6% |     0.5 |    0 |
|   + experimental HST (isolation forest) |  93.9% |  97.9% | 0.959 |  96.4% |  98.1% | 100.0% |  98.7% |     9.5 |    0 |
| rolling 3-sigma (w=100)            |  26.9% |  81.5% | 0.404 |  72.5% |  84.1% |  87.5% |  90.4% |   329.4 |    0 |
| rolling 4.5-sigma (w=100)          |  98.5% |  59.6% | 0.743 |  67.0% |  62.5% |  71.1% |  31.1% |     1.3 |    0 |
| rolling 3-sigma (w=500)            |  62.3% |  54.5% | 0.582 |  55.1% |  50.2% |  60.7% |  51.4% |    49.0 |    0 |


Vigil: 3773 alerts total, 31 false positives, 835 extra in-incident alerts, 2907/2967 segments hit
Scoring: alert matches a segment if it lands in [start, end+15]; one TP per segment; alerts outside any segment are FPs; 'lag' = median points from segment start to first alert.

How to read it: at a matched ~1–2 false positives per 100k points, Vigil's F1 is **0.985 vs 0.743** for the best rolling-σ baseline.
Lowering the baseline's threshold to 3σ recovers recall but at **329 false positives per 100k points** (precision 27%).
The ablation shows where the gains come from: the volatility rule lifts **subtle-burst recall from 31.6% to 98.7%**, and the Holt model's re-basing lifts level-shift recall.

## A negative result we kept (and why the generator changed)
The first design used **Half-Space Trees** (a streaming isolation forest; Tan, Ting & Liu 2011) with a tree *structure shared across all
series* (so only two `u16` counters per node per series are stored). It is implemented (`hst_enabled`, off by default) and was benchmarked honestly:

1. On the original benchmark the HST threshold sweep was flat: varying it changed F1 by < 0.004, and disabling it entirely was equal or slightly better.
   Diagnosis: the 3–5× variance bursts were already ~90% caught by the z-score, so there was nothing for HST to add; and its volatility feature was
   normalised by the *fast* sigma, which hides bursts.
2. **The benchmark was then revised** (added the "subtle burst" class that point-wise z-scores can't see) and the feature was fixed (slow baseline,
   persistence). *This revision was made after seeing result 1; it is disclosed here because it is a researcher degree of freedom.* The revised benchmark was
   tuned on tuning seeds and evaluated on untouched held-out seeds.
3. A direct volatility-ratio rule beat HST on the revised benchmark (held-out F1 0.985 vs 0.959 with HST added; 9.5 vs 1.6 FP/100k).
4. Capacity was ruled out: HST on top of the volatility rule, at z=4.0 (the z used in this sweep; the no-HST configuration scores F1 **0.971** there):

| trees | depth | window | hst_thr | hits | prec | recall | subtle | F1 | FP/100k | state B/series |
|---|---|---|---|---|---|---|---|---|---|---|
| 8 | 5 | 64 | 0.3 | 3 | 0.707 | 0.978 | 0.991 | 0.820 | 59.5 | 2144 |
| 8 | 5 | 64 | 0.3 | 5 | 0.815 | 0.980 | 0.987 | 0.890 | 32.5 | 2144 |
| 8 | 5 | 64 | 0.5 | 3 | 0.911 | 0.982 | 0.987 | 0.945 | 14.1 | 2144 |
| 8 | 5 | 64 | 0.5 | 5 | 0.937 | 0.984 | 0.987 | 0.960 | 9.8 | 2144 |
| 8 | 5 | 64 | 0.7 | 3 | 0.949 | 0.984 | 0.987 | 0.966 | 7.8 | 2144 |
| 8 | 5 | 64 | 0.7 | 5 | 0.953 | 0.984 | 0.987 | 0.968 | 7.1 | 2144 |
| 16 | 7 | 128 | 0.3 | 3 | 0.923 | 0.985 | 0.991 | 0.953 | 12.0 | 16448 |
| 16 | 7 | 128 | 0.3 | 5 | 0.951 | 0.984 | 0.987 | 0.967 | 7.5 | 16448 |
| 16 | 7 | 128 | 0.5 | 3 | 0.958 | 0.984 | 0.987 | 0.971 | 6.4 | 16448 |
| 16 | 7 | 128 | 0.5 | 5 | 0.958 | 0.984 | 0.987 | 0.971 | 6.2 | 16448 |
| 16 | 7 | 128 | 0.7 | 3 | 0.958 | 0.984 | 0.987 | 0.971 | 6.2 | 16448 |
| 16 | 7 | 128 | 0.7 | 5 | 0.958 | 0.984 | 0.987 | 0.971 | 6.2 | 16448 |
| 25 | 8 | 256 | 0.3 | 3 | 0.958 | 0.984 | 0.987 | 0.971 | 6.4 | 51228 |
| 25 | 8 | 256 | 0.3 | 5 | 0.958 | 0.984 | 0.987 | 0.971 | 6.2 | 51228 |
| 25 | 8 | 256 | 0.5 | 3 | 0.958 | 0.984 | 0.987 | 0.971 | 6.2 | 51228 |
| 25 | 8 | 256 | 0.5 | 5 | 0.958 | 0.984 | 0.987 | 0.971 | 6.2 | 51228 |
| 25 | 8 | 256 | 0.7 | 3 | 0.958 | 0.984 | 0.987 | 0.971 | 6.2 | 51228 |
| 25 | 8 | 256 | 0.7 | 5 | 0.958 | 0.984 | 0.987 | 0.971 | 6.2 | 51228 |

   No forest size, up to 25 trees × depth 8 × window 256 (51 KB/series), exceeds 0.971.

**Conclusion:** on this data, interpretable statistics beat a general-purpose isolation forest, at about 1/17th of the memory (128 B vs 2,144 B per series). HST remains as an
experiment, off by default.

## Limitations (read before trusting the numbers)
* **Synthetic Gaussian-noise data.** Real metrics have heavy tails, autocorrelated noise, multi-period seasonality and gaps; expect lower precision and tune `z_threshold`/`vol_ratio`.
  The Holt model handles slow seasonality only implicitly (it tracks, it does not learn the period); sharp seasonal edges will cost false positives.
* Univariate: no cross-series correlation or multivariate anomalies.
* The evaluation harness's generator and the detector were co-developed by the same author. The held-out split protects against threshold overfitting,
  but not against the generator resembling the detector's assumptions.
* Thresholds are global defaults; per-series auto-calibration is not implemented.
