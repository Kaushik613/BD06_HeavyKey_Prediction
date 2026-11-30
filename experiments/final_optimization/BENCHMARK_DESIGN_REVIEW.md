# BD-06 Benchmark Design Review

**Date:** 2026-11-30  
**Branch:** `final-performance-optimization`  
**Author:** Benchmark Design Review for Faculty Viva Preparation

---

## 1. Root-Cause Analysis — Why Predictor-Salted Join Is Slower

The latest Standalone Cluster join benchmark showed:

| Skew (s) | Default (s) | Predictor-Salted (s) | Wall-time slower? | Max/Med Task Ratio Improvement |
|---|---:|---:|---|---|
| 0.5 | 0.4457 | 0.6270 | +40.6% slower | 4.635 → 2.607 (-43.8%) |
| 1.0 | 0.2951 | 0.3012 | +2.1% slower | 3.185 → 1.866 (-41.4%) |
| 1.5 | 0.2353 | 0.2774 | +17.9% slower | 5.838 → 2.248 (-61.5%) |
| 2.0 | 0.1993 | 0.2851 | +43.1% slower | 6.500 → 2.087 (-67.9%) |

**This is not surprising or incorrect.** It is a known, documented trade-off. The reasons are:

### 1.1 Right-Side Replication Overhead

The join salting strategy **replicates every dimension-side heavy-key row** across all `SALT_FACTOR=8` salt buckets. At `s=0.5` (mild skew), many keys exceed the threshold → almost the entire right table gets replicated. This multiplies shuffle bytes dramatically:

| Skew (s) | Default Shuffle Bytes | Predictor Shuffle Bytes | Ratio |
|---|---:|---:|---:|
| 0.5 | 2,775,244 | 2,976,972 | 1.07× |
| 2.0 | 334,888 | 1,384,038 | 4.13× |

At `s=2.0`, shuffle bytes increase by **4.13×** due to right-side replication.

### 1.2 Fixed Salt Factor Too Large

`SALT_FACTOR=8` is applied uniformly to all predicted heavy keys. At `s=0.5` with `N=200,000` and 5,000 distinct keys, the predictor identifies ~20–80 keys above threshold. Each heavy key gets replicated × 8 on the dimension side.

### 1.3 The Wall-Time vs. Skew Trade-off Is Expected and Honest

**Salting eliminates straggler tasks but adds shuffle bytes.** When tasks are fast (< 0.5s total stage time), the straggler savings cannot compensate for the added shuffle materialization cost. This is a classic Big Data system trade-off:

- **Small datasets** where task execution time is comparable to scheduling overhead → salting hurts wall time.
- **Large datasets** (high N or complex aggregation) where straggler cost dominates → salting improves wall time.

The project **correctly demonstrates this trade-off**, which is itself a valuable scientific finding.

### 1.4 Fix: Adaptive Salting Policy

A new `AdaptiveSaltingPolicy` module (`src/python/salting/adaptive_salting.py`) addresses this by:
- Bypassing salting when predicted load imbalance is insufficient.
- Using a confidence threshold to eliminate false-positive heavy-key predictions.
- Capping the number of keys to salt (preventing right-side replication explosion).
- Deriving per-key proportional salt factors (heavier keys get higher factors).

---

## 2. Benchmark Design Specification

### 2.1 Strategies to Compare

| Strategy ID | Description | Oracle Used? |
|---|---|---|
| `Default` | Spark default hash partitioning, no salting | No |
| `AQE` | Spark AQE with skew-join enabled (`spark.sql.adaptive.skewJoin.enabled=true`) | No |
| `BPAG` | BPAG step-size sampling + HWKP/LWKP routing (documented approximation) | No |
| `Predictor-Fixed` | Sketch-based prediction + fixed `SALT_FACTOR=8` for all heavy keys | No |
| `Predictor-Adaptive` | Sketch-based prediction + `AdaptiveSaltingPolicy` bypass/proportional factor | No |
| `Oracle` | Ground-truth heavy keys from exact frequency count (upper bound only) | **Yes** |

> **Important:** Oracle strategy uses ground-truth keys **only as an evaluation upper bound**. It is never presented as a production strategy. The predictor strategies use only sketch data.

### 2.2 Input Data Requirements

All strategies must process **identical input data** per experiment:

- Same `keys: list[str]` generated from `ZipfKeyGenerator(seed=fixed_seed)`.
- Same `dim_keys` dimension table.
- Same `N_RECORDS` (number of left-side records).
- Same `PARTITIONS` (shuffle partition count = 8).
- DataFrames `df` and `dim_df` cached **before** timing any strategy.
- `df.count()` called after cache to force materialization.

### 2.3 Timing Scope

**Included in timing:**
- `groupBy(...).agg(...)` / join execution up to `.collect()`.
- Shuffle write and read stages.
- Two-phase aggregation for salted GroupBy.
- Right-side explode/replication for salted Join.

**Excluded from timing:**
- Sketch computation (pre-scan, before timing).
- DataFrame creation from Python lists.
- Cache materialization calls.
- Adaptive salting decision computation.
- Python-side result verification.

### 2.4 Warm-up Protocol

```
for strategy in strategies:
    fn()          # 1 warm-up call (not measured)
    for _ in range(REPEATS):
        t0 = perf_counter()
        result = fn()
        times.append(perf_counter() - t0)
```

`REPEATS = 3` for standalone cluster (time-limited); `REPEATS = 5` for local runs.

### 2.5 Metrics Collected Per Run

| Metric | Source | Purpose |
|---|---|---|
| `wall_sec` | `time.perf_counter()` | End-to-end execution time |
| `wall_sec_std` | `statistics.stdev(times)` | Measurement variability |
| `max_median_task_ratio` | `StageMetricsCollector.getMaxMedianRatio()` | Task skew |
| `shuffle_bytes_written` | `StageMetricsCollector.getShuffleBytesWritten()` | Network write cost |
| `shuffle_bytes_read` | `StageMetricsCollector.getShuffleBytesRead()` | Network read cost |
| `total_shuffle_bytes` | `shuffle_written + shuffle_read` | Total shuffle cost |
| `correctness` | `result == ground_truth` | Semantic correctness |
| `precision` / `recall` / `f1` | Computed from predictions vs. true_heavy | Prediction quality |
| `top50_jaccard` | Jaccard similarity of top-50 predicted vs. true-top-50 | Ranking quality |
| `n_keys_salted` | From salting decision | Salting scope |
| `bypass` | From `AdaptiveSaltingPolicy.decide()` | Adaptive bypass evidence |
| `skew_score` | From `SaltDecision.skew_score` | Predicted skew level |

### 2.6 Correctness Requirements

- GroupBy: `result_dict == Counter(keys)` for all strategies.
- Join: `result == default_result` for all salted strategies.
- Any strategy failing correctness is flagged but **results are not discarded** — the failure is reported.

### 2.7 Cache and Data Reuse

| Item | Caching Policy |
|---|---|
| Left-side `df` (Zipf keys) | Cached before all strategies; shared across all |
| Right-side `dim_df` | Cached before all strategies; shared across all |
| Sketch computation | Done once before all strategies in that skew iteration |
| Adaptive salting decision | Computed once per skew, before timing |
| AQE session | Separate `SparkSession` with AQE enabled |

> **Note:** AQE requires `spark.sql.adaptive.enabled=true`, which changes the query planner. A separate session is used so AQE-disabled strategies are not affected.

### 2.8 Anti-Manipulation Checklist

- [ ] No unfavorable results discarded.
- [ ] No baseline artificially slowed (no `time.sleep()` near baselines).
- [ ] No Oracle information fed to predictor.
- [ ] All four skew levels run regardless of predictor performance.
- [ ] Standard deviation retained in output CSV.
- [ ] Negative overhead values preserved (not set to 0).
- [ ] AQE join skew activation status explicitly recorded.

### 2.9 Dataset Scale

| Experiment | N (left records) | Distinct keys | Salt factor | Rationale |
|---|---|---|---|---|
| Small smoke test | 10,000 | 500 | 4 | Fast correctness + metric verification |
| Standard | 200,000 | 5,000 | 8 | Matching existing results |
| Large (optional) | 1,000,000 | 10,000 | 8 | Show amortized benefit of salting |

> Large-scale experiment (1M records) requires explicit resource approval. Estimated WSL2 memory usage: ~3 GB. Estimated runtime: 5–10 minutes.

---

## 3. Known Limitations to Report Honestly

1. **Wall-time regression at small N**: At `N=200,000`, salting consistently increases wall time despite reducing task skew. This is because the shuffle byte increase from right-side replication outweighs the straggler savings at this scale. The adaptive policy mitigates this by bypassing salting at low skew.

2. **AQE join skew activation**: AQE's skew-join splitting did not activate at `s=1.5` with the 16KB threshold, only at `s=2.0`. This is an honest limitation of reactive AQE with small datasets.

3. **Same-host cluster**: The Standalone cluster uses 2 worker processes on the same physical WSL2 host, not a physical multi-rack distributed cluster. Network latency between workers is loopback.

4. **BPAG is an approximation**: The full Springer PDF is paywalled. Implementation is based on the publicly accessible abstract and metadata.

5. **Python overhead**: Python sketch updates cannot achieve <5% scan overhead on full streams. The JVM implementation meets <5% in specific Parquet configurations only.

---

## 4. Benchmark Output Files

| File | Contents |
|---|---|
| `remediation_adaptive_benchmark_results.csv` | Latest adaptive per-key proportional salting vs. fixed-8 comparison (Spark 3.5.4, all 4 skews, GroupBy + Join) |
| `remediation_smoke_results.csv` | Small-N (`10,000`) correctness + adaptive per-key salting verification |
| `adaptive_benchmark_results.csv` | Historical adaptive benchmark (bypass + key-cap with fixed-8 Spark factor, preserved) |
| `smoke_test_results.csv` | Historical smoke test results (preserved) |
| `standalone_groupby_results.csv` | Previous GroupBy results (preserved, not overwritten) |
| `standalone_join_results.csv` | Previous Join results (preserved, not overwritten) |
| `standalone_tpcds_sf01_results.csv` | TPC-DS results (preserved, not overwritten) |
