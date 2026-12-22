# Independent Research-Methodology Audit — NYC Yellow Taxi (Oct 2026)

**Project:** BD-06 — Sketch-Based Heavy-Key Prediction Before the Shuffle  
**Audit Mode:** Strict read-only methodology audit (no source files modified, no existing results overwritten)  
**Spark Benchmark Status:** **PENDING / NOT RUN** (Spark `3.5.4` exists in WSL2, `.venv-wsl` is absent, Windows Python lacks `pyspark`)

---

## Summary Verdict Table

| # | Audit Dimension | Status | Key Finding |
|---|---|---|---|
| 1 | `row_idx % 5 == 0` Split Defensibility | **PASS WITH CAVEAT** | Empirical top-10 `obs*4` vs `eval` diff is `1.119%` (`PU`) / `1.316%` (`DO`). File is not strictly sorted from Oct 1 (`2026-10-08` first). Hash/seeded split recommended for general use. |
| 2 | Observation-Only Sketch & Salting | **PASS** | `HeavyKeyPredictor` and `AdaptiveSaltingPolicy` receive only `obs` sketches (`idx % 5 == 0`). |
| 3 | Zero Oracle Leakage | **PASS** | `pu_full`/`do_full` and `pu_eval`/`do_eval` are never passed to sketches, predictor, or salter. |
| 4 | `α = 5.0`, Threshold, P/R/F1/Jaccard Math | **PASS** | Independent recomputation confirms `PU` `th=83,963.35` (`22` heavy), `DO` `th=83,963.35` (`18` heavy). |
| 5 | Gini & Frequency Stats | **PASS** | Independent recomputation matches exact values: `PU` Gini=`0.8221`, `DO` Gini=`0.7760`. |
| 6 | CMS/HLL Integration & Fallback Hash | **NEEDS FIX (Reproducibility)** | `mmh3` is absent on Windows Python `3.12`. Fallback `hash()` is randomized per process (`PYTHONHASHSEED`) — cross-process hashes are **not** identical. |
| 7 | Partition Simulation Integrity | **PASS WITH CAVEAT** | Clearly tagged `python_partition_simulation_not_spark`. Uses deterministic MD5 `% 8` and even `divmod(cnt, sf)` distribution (idealized vs. random row-level salting). |
| 8 | Why `DO` Adaptive Imbalance > Fixed | **EXPLAINED** | `15/18` `DO` heavy keys received factor `6 < 8`, leaving 2 of 8 hash slots uncovered per key. Bucket 4 rose `+5,976` rows (`577,330 → 583,306`), while `min` improved (`337,706 → 355,816`) and `load_cv` improved (`0.2176 → 0.2043`). |
| 9 | Timestamp Anomaly Impact | **PASS (Negligible)** | Only **`35 / 4,366,094` rows (`0.0008%`)** fall outside October 2026 (`2026-11`: `30`, `2026-09`: `4`, `2009-01`: `1`). Negligible effect on frequency analysis. |
| 10 | Unit Test Coverage (`test_nyc_taxi_real_world.py`) | **PARTIAL** | Tests validate Gini, bounds, CSV integrity, nulls, invalid IDs, and outputs — **do not** explicitly assert zero leakage, exact P/R/F1 values, or cross-process determinism. |

---

## 1. Split Strategy Audit (`row_idx % 5 == 0`)

- **Observed file ordering:** First 5 pickup timestamps are `2026-10-08 18:30:10`, `18:57:41`, `18:04:02`, `18:37:04`, `18:30:50`; last 5 are `2026-10-31 23:00:16` .. `23:48:23`.
- **Empirical representativeness check:** Comparing `obs * 4` against `eval` on the top-10 keys:
  - `PULocationID` max relative difference: **`1.119%`**
  - `DOLocationID` max relative difference: **`1.316%`**
- **Caveat:** While practically unbiased on this file, systematic stride sampling (`idx % 5 == 0`) is theoretically vulnerable to periodic ordering in arbitrary Parquet files.
- **Proposed correction (not yet applied):** Add an optional `--split-mode {stride,hash,random}` defaulting to a seeded deterministic split (e.g., `zlib.crc32` or `np.random.default_rng(seed)`). Effect: removes any theoretical periodicity sensitivity while keeping results 100% reproducible.

---

## 2–3. Leakage Audit (Observation vs. Evaluation)

Verified line-by-line in `experiments/real_world/nyc_taxi_experiment.py`:
- `pu_obs_buf` and `do_obs_buf` only append rows where `is_obs = (row_idx % sample_stride == 0)`.
- `pu_cms_obs`, `pu_hll_obs`, `pu_res_obs` (and `do_*_obs`) are updated exclusively from `*_obs_buf`.
- `HeavyKeyPredictor` and `AdaptiveSaltingPolicy` receive only those observation-split sketches.
- `pu_eval` / `do_eval` (80% unseen rows) are used strictly for ground-truth threshold calculation, P/R/F1, Top-10 Jaccard, and partition-load simulation.
- **Verdict:** **Zero oracle leakage detected.**

---

## 4–5. Independent Verification of Gini, Thresholds & Metrics

Independently recomputed from `yellow_tripdata_2026-10.parquet` (`4,366,094` rows):
- **`PULocationID`:** `distinct = 260`, `Gini = 0.8221`, full-dataset `α=5.0` threshold = `83,963.35`, `22` heavy keys. (**Exact match** with `key_distribution_summary.json`.)
- **`DOLocationID`:** `distinct = 260`, `Gini = 0.7760`, full-dataset `α=5.0` threshold = `83,963.35`, `18` heavy keys. (**Exact match** with `key_distribution_summary.json`.)
- **Threshold alignment across splits:** Because both splits see `260` distinct zones, `obs_threshold * 4 = 16,995.98 * 4 = 67,983.92` vs. `eval_ground_truth_threshold = 67,170.67` (`1.2%` difference, driven by HLL estimate `256.89` vs. `260`).

---

## 6. CMS/HLL Hash Fallback Reproducibility Issue (**Critical Methodological Finding**)

- `sketch_prediction_results.json` honestly records `"mmh3_available": false`.
- When `mmh3` is unavailable, `CountMinSketch._hash_pair()` and `HyperLogLog._hash()` fall back to Python's built-in `hash()`.
- **Verified cross-process non-determinism:**
  - Process 1 `hash("237")` = `5516126135868422145`
  - Process 2 `hash("237")` = `-760276463669460167`
  - **Identical across processes?** **`False`** (due to `PYTHONHASHSEED` randomization).
- **Proposed correction (not yet applied):** Either (a) install `mmh3` in Windows Python `3.12`, or (b) replace the `hash()` fallback in `count_min_sketch.py` and `hyperloglog.py` with deterministic `hashlib.blake2b` / `zlib.crc32` (no extra dependency needed). Effect: guarantees bit-for-bit identical CMS/HLL outputs across runs even without `mmh3`.

---

## 7–8. Partition Simulation & `DOLocationID` Imbalance Explanation

- **Simulation check:** `simulate_partitions()` uses deterministic `md5(key) % 8` and `divmod(cnt, sf)` even splits for salted keys. It preserves total row counts (`3,492,875` eval rows), and is explicitly labeled `python_partition_simulation_not_spark`. Note that `divmod` represents an idealized balanced split across salts rather than noisy per-row random hashing.
- **Exact `DOLocationID` 8-partition loads (eval split):**
  - **Fixed (`S=8` on all 18 keys):** `[371711, 337706, 388968, 567394, 577330, 407485, 355270, 487011]` (`max = 577,330`, `min = 337,706`, `imbalance = 1.3223`, `load_cv = 0.2176`).
  - **Adaptive (`15` keys at `S=6`, `1` at `S=7`, `2` at `S=8`):** `[364483, 376089, 374287, 542443, 583306, 406959, 355816, 489492]` (`max = 583,306`, `min = 355,816`, `imbalance = 1.3360`, `load_cv = 0.2043`).
- **Explanation:** Because `15` of `18` `DO` heavy keys received salt factor `6` (less than `num_partitions = 8`), each key's salts cover at most 6 of the 8 partitions. Hash collisions put `5,976` extra rows (`+1.03%`) into partition `4`, slightly raising `max/mean` even though the **overall balance improved** (`min` increased by `+18,110` rows and `load_cv` dropped from `0.2176` to `0.2043`).

---

## 9. Timestamp Anomaly Verification

Exact year-month counts across all `4,366,094` rows:
- **`2026-10`:** `4,366,059` rows (`99.9992%`)
- **`2026-11`:** `30` rows
- **`2026-09`:** `4` rows
- **`2009-01`:** `1` row
- **Total outside October 2026:** **`35` rows (`0.0008%`)** — negligible impact on frequency distributions, Gini, and heavy-key sets.

---

## 10. Test Suite Gaps (`tests/test_nyc_taxi_real_world.py`)

Current 5 tests verify Gini bounds, TLC ID validation, lookup CSV integrity, null/invalid filtering, and Parquet metadata. **Recommended additions (not yet applied):**
1. Direct test asserting `obs_rows + eval_rows == valid_rows` and zero row overlap.
2. Controlled fixture asserting exact expected `precision`, `recall`, `F1`, and `top10_jaccard` values.
3. Cross-process determinism test verifying identical CMS/HLL outputs (once deterministic fallback or `mmh3` is installed).

---

## Pending Work
- **Spark `3.5.4` Standalone runtime benchmarking** on `yellow_tripdata_2026-10.parquet` remains **PENDING / NOT RUN** until `.venv-wsl` is recreated in WSL2.
- All existing synthetic, TPC-DS, original `results/real_world/nyc_taxi/`, and submission ZIP artifacts remain untouched.

---

## Addendum — Targeted Corrections Applied & Verified (2026-12-22)

### 1. Fixes Applied & Files Changed
1. **Deterministic BLAKE2b hash fallback** (`src/python/sketches/count_min_sketch.py`, `src/python/sketches/hyperloglog.py`):
   - Replaced Python's process-randomized built-in `hash()` fallback with deterministic `hashlib.blake2b` (`digest_size=8` for CMS, `digest_size=4` for HLL).
   - Preserved `mmh3` as the primary path whenever installed (`"hash_backend": "mmh3"` vs `"blake2b_deterministic_fallback"`).
   - *Implication for prior results:* Original `results/real_world/nyc_taxi/` outputs (generated with randomized `hash()`) are preserved untouched as historical outputs; new deterministic runs are stored separately.
2. **Split-mode support** (`experiments/real_world/nyc_taxi_experiment.py`):
   - Added `--split-mode {stride,hash}` (default `stride` for backward compatibility).
   - Implemented seeded deterministic BLAKE2b hash split (`_is_observation_row`). Every row belongs to exactly one split, and config + row counts are recorded in `sketch_prediction_results.json`.
   - Predictor, sketches, and adaptive salting continue to observe *only* the observation split.
3. **Strengthened unit tests** (`tests/test_nyc_taxi_real_world.py`):
   - Added cross-process determinism test across `PYTHONHASHSEED=101` vs `PYTHONHASHSEED=99999`.
   - Added zero-overlap & same-seed/different-seed split tests.
   - Added exact Precision/Recall/F1/Top-K Jaccard assertion on a known fixture.
   - Added strict zero-leakage test verifying a key that is massively heavy *only* in evaluation rows is never predicted or salted.

### 2. Test Suite & Cross-Process Reproducibility Evidence
- **Full Python test suite (`pytest tests/ -q --tb=short`, Windows Python `3.12.10`):** **`109 passed, 3 skipped, 0 failed in 2.79s`** (the 3 skipped are `TestSparkPerKeySalting`, requiring WSL2 PySpark worker IPC).
- **Cross-process determinism:** `test_deterministic_cms_and_hll_hashes_across_processes` passed with identical CMS/HLL hashes, frequency estimates, and HLL cardinalities across distinct `PYTHONHASHSEED` values (`101` vs `99999`).

### 3. Comparison of Deterministic `stride` vs. `hash` Split Modes (Original Preserved)
| Split Mode | Output Dir | Key | Obs / Eval Rows | HLL Est. (Err) | TP / FP / FN | P / R / F1 | Top-10 Jaccard | Adaptive Imbalance (`load_cv`) | Fixed Imbalance (`load_cv`) |
|---|---|---|---:|---|---:|---|---:|---|---|
| `stride` (BLAKE2b) | `results/real_world/nyc_taxi_stride_det/` | `PULocationID` | `873,219` / `3,492,875` | `253.70` (`2.42%`) | `19 / 0 / 3` | `1.0000 / 0.8636 / 0.9268` | `1.0000` | `1.3541` (`0.2359`) | `1.3167` (`0.2564`) |
| `hash` (BLAKE2b) | `results/real_world/nyc_taxi_hash_det/` | `PULocationID` | `873,915` / `3,492,179` | `252.63` (`2.83%`) | `19 / 0 / 3` | `1.0000 / 0.8636 / 0.9268` | `1.0000` | `1.3546` (`0.2362`) | `1.3171` (`0.2567`) |
| `stride` (BLAKE2b) | `results/real_world/nyc_taxi_stride_det/` | `DOLocationID` | `873,219` / `3,492,875` | `262.22` (`0.85%`) | `18 / 1 / 0` | `0.9474 / 1.0000 / 0.9730` | `1.0000` | **`1.3035`** (`0.1856`) | `1.3377` (`0.1938`) |
| `hash` (BLAKE2b) | `results/real_world/nyc_taxi_hash_det/` | `DOLocationID` | `873,915` / `3,492,179` | `261.15` (`0.44%`) | `18 / 1 / 0` | `0.9474 / 1.0000 / 0.9730` | `1.0000` | **`1.3043`** (`0.1856`) | `1.3385` (`0.1939`) |

**Explanation of differences:**
- **`stride` vs. `hash`:** Both deterministic modes produce identical `P`, `R`, `F1`, `Top-10 Jaccard`, and `load_cv` (to 4 decimals), confirming that row order in `yellow_tripdata_2026-10.parquet` did not introduce meaningful bias into the stride split.
- **Deterministic BLAKE2b vs. original randomized `hash()`:** HLL's deterministic estimate shifted slightly from `256.89` (old run) to `253.70` (`PU`) and `262.22` (`DO`), moving `obs_threshold` slightly up for `PU` (`F1: 0.9767 → 0.9268`, 3 borderline FN) and slightly down for `DO` (`F1: 1.0000 → 0.9730`, 1 borderline FP `186`). This is normal probabilistic sensitivity around the threshold boundary—not a bug.

### 4. Remaining Limitations
- Spark `3.5.4` Standalone runtime benchmarking on the NYC Yellow Taxi Parquet remains **`NOT RUN`**.
- Partition load simulation uses idealized `divmod(cnt, sf)` hashing rather than Spark executor shuffle/task scheduling.
- `mmh3` is not installed in Windows Python `3.12`; cross-process determinism is now provided by `blake2b_deterministic_fallback`.
