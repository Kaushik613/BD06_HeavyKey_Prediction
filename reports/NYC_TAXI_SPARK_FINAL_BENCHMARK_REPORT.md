# Final Apache Spark 3.5.4 Standalone Benchmark Report — NYC Yellow Taxi (October 2026)

**Project:** BD-06 — Sketch-Based Heavy-Key Prediction Before the Shuffle  
**Date:** 2026-12-22  
**Application ID:** `app-20261222103028-0000`  
**Supersedes (without overwriting):** [`reports/NYC_TAXI_SPARK_BENCHMARK_REPORT.md`](file:///D:/BD06_HeavyKey_Prediction/reports/NYC_TAXI_SPARK_BENCHMARK_REPORT.md) (`results/real_world/nyc_taxi_spark/`, 3-repeat `spark.cores.max=4` baseline)  
**Audit Addressed:** [`reports/NYC_TAXI_SPARK_FINAL_AUDIT.md`](file:///D:/BD06_HeavyKey_Prediction/reports/NYC_TAXI_SPARK_FINAL_AUDIT.md)  
**Primary Result Artifacts:** [`results/real_world/nyc_taxi_spark_final/`](file:///D:/BD06_HeavyKey_Prediction/results/real_world/nyc_taxi_spark_final/)

---

## Executive Summary

This report presents the corrected, **7-repeat**, **8-core** Apache Spark `3.5.4` Standalone benchmark on the full **4,366,094-row** NYC Yellow Taxi October 2026 Parquet dataset (`data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet`), addressing every issue identified in `reports/NYC_TAXI_SPARK_FINAL_AUDIT.md`:

1. **Per-stage metrics collector fixed & verified:** `StageMetricsCollector.scala` now tracks task durations, shuffle read/write bytes, and executor task distributions **independently per `stageId`** (preserving backward compatibility for global pooled getters). All **8/8 ScalaTest tests** pass (including 3 new `StageMetricsCollectorSpec` tests), and all **280/280 recorded stages** matched `declaredNumTasks` with **0 mismatches** against global totals.
2. **Cross-stage pooling artifact resolved:** In two-phase salted `GroupBy`, the legacy pooled `max/median` ratio reported **11.82×–18.13×** solely because Stage-0 map tasks (`158–201 ms`) were divided by Stage-1/2 aggregation tasks (`5–17 ms`). Measured properly inside the primary shuffle-reduction stage (`ord=1`), salted `GroupBy` task skew is actually **1.098×–1.331×** — **lower** than Default `GroupBy`'s **1.368×–1.428×** (`-6.84%` to `-22.07%` mean ratio).
3. **Prior `DO Join` ambiguity resolved:** In the earlier 3-repeat run, `Fixed_Salting` appeared faster than `Default` on mean (`1.6989s` vs `1.8595s`) only because of one `2.7106s` Default outlier while Default's median (`1.5534s`) beat Fixed (`1.6911s`). With **7 repeats and 8 active cores**, `Default` is clearly faster on **both mean and median** across all four `(key, workload)` combinations (including `DO Join`: Default median **`0.8424s`** vs Fixed **`1.0186s`**, `+20.92%`, and Adaptive **`1.0425s`**, `+23.75%`).
4. **Exact shuffle-byte attribution verified from Spark `TaskMetrics`:** Across all 42 `Join` repetitions, **99.98%** of the `+10.17–11.36 MB` extra one-way shuffle write volume comes from appending `_salt_i` to **48.70%–54.68%** of the 4.36M fact-side rows — **not** from replicating the 265-row `taxi_zone_lookup.csv` dimension table (**`+1.98–2.38 KB`**, or **`0.02%`** of the increase).
5. **No universal speedup claimed:** On this moderate-skew real-world dataset (`max/mean` partition imbalance `1.7627`–`1.8214`) running on a single-host WSL2 Standalone cluster, **salting improves reducer-stage task balance (`-20.42%` to `-39.86%` on Join; `-6.84%` to `-22.07%` on GroupBy) and partition balance (`-23.44%` to `-34.04%`), at the cost of higher one-way shuffle bytes (`+24.63%` to `+28.33%` on Join; `+119.36%` to `+140.43%` on GroupBy) and slower median wall-clock time (`+19.56%` to `+47.33%` on Join; `+69.76%` to `+104.86%` on GroupBy).** On `PULocationID`, `Adaptive_Salting` outperformed `Fixed_Salting` on median runtime (`-9.84%` GroupBy, `-18.85%` Join) and shuffle bytes (`-6.56%` GroupBy, `-1.52%` Join); on `DOLocationID`, `Adaptive` and `Fixed` had nearly identical median wall-clock times (`+0.07%` GroupBy, `+2.34%` Join) while `Adaptive` reduced shuffle bytes (`-7.14%` GroupBy, `-1.22%` Join) and slightly improved partition imbalance (`1.2014` vs `1.2093`, `-0.66%`).
6. **100% correctness & zero leakage:** All **12/12** strategy cells passed exact logical equivalence (`GroupBy` dict equality; `Join` exact **`4,366,094` rows** and **`$139,525,934.07`**). Predicted heavy keys and per-key adaptive salt factors exactly match the observation-only deterministic hash split in `results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json`.

---

## 1. Environment & Verified Cluster Configuration

All metrics below are taken directly from [`spark_cluster_evidence.txt`](file:///D:/BD06_HeavyKey_Prediction/results/real_world/nyc_taxi_spark_final/spark_cluster_evidence.txt), [`spark_final_summary.json`](file:///D:/BD06_HeavyKey_Prediction/results/real_world/nyc_taxi_spark_final/spark_final_summary.json), and the Spark event log (`app-20261222103028-0000`).

| Parameter | Verified Value |
|---|---|
| Host environment | Single-host WSL2 Ubuntu (`16` vCPUs, `7.4 GiB` RAM / `6.1 GiB` available, `2.0 GiB` swap) |
| Apache Spark / Java / Python | Spark `3.5.4` · OpenJDK `17.0.21.1` · Python `3.12.3` (`.venv-wsl`) |
| Standalone master URL | `spark://127.0.0.1:7077` (status: `ALIVE`, timestamp `2026-12-22T10:30:20Z`) |
| Application ID | `app-20261222103028-0000` (`BD06-NYCTaxi-Spark354-FinalBenchmark`) |
| Workers (Master REST JSON) | `2` alive workers (`worker-…-40303`, `worker-…-39119`), `4` cores & `1,536 MiB` each (`8` cores / `3,072 MiB` total) |
| Requested / granted resources | `spark.cores.max=8`, `spark.executor.cores=4`, `spark.executor.memory=1g`, `spark.driver.memory=2g` |
| **Live allocated utilization** | **`coresused = 8 / 8`**, **`memoryused = 2,048 / 3,072 MiB`**, `defaultParallelism = 8` |
| Live JVM PIDs (`jps -l`) | `Master` (`640`), `Worker` (`795`, `875`), `SparkSubmit` (`1079`), `CoarseGrainedExecutorBackend` (`1221`, `1228`) |
| Event-log executors added | Executor `0` (`127.0.0.1`, `4` cores), Executor `1` (`127.0.0.1`, `4` cores) |
| Executor storage memory | Exec `0`: `455,501,414 B` max (`411.1 MB` free); Exec `1`: `455,501,414 B` max (`411.1 MB` free); Driver: `1,099,746,508 B` max |
| Spark SQL settings | `spark.sql.shuffle.partitions=8`, `spark.sql.adaptive.enabled=false`, `spark.sql.autoBroadcastJoinThreshold=-1` |
| Extension JAR | `src/scala/target/heavy-key-sketch-extension-1.0.0.jar` (`HeavyKeySketchExtension` loaded; `observed_catalyst_operators = 856`) |
| Spark Event Log | `results/real_world/nyc_taxi_spark_final/event_logs/app-20261222103028-0000` (`27,273,898 B`, `6,655` events, `2,571` `TaskEnd`, `380` `StageCompleted`) |

*Topology honesty note:* Both workers and both executors ran as separate JVM processes on the **same physical Windows/WSL2 host** over loopback TCP (`127.0.0.1`). This is a real Spark Standalone deployment (not `local[*]`), but **not** a multi-machine network cluster.

---

## 2. Dataset, Observation-Only Predictions & Benchmark Methodology

### 2.1 Dataset & Workloads
- **Fact table:** `data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet` (`4,366,094` rows, `0` nulls in `PULocationID` and `DOLocationID`, `260` distinct pickup/drop-off zones), cached once in memory across `8` partitions with deterministic `_row_id = monotonically_increasing_id()`.
- **Dimension table:** `data/real_world/nyc_taxi/taxi_zone_lookup.csv` (`265` rows, `0` duplicates/missing `LocationID`), cached once across `8` partitions.
- **Workloads (identical cached inputs across all strategies):**
  - **GroupBy:** `Default` runs `groupBy(key).agg(count("*"))`. Salted strategies run two-phase `groupBy(key, salted_key).agg(count("*")).groupBy(key).agg(sum("cnt"))`.
  - **Join:** `Default` joins `raw_df[key] == dim_df[dim_key]`. Salted strategies join `left[salted_key] == right[salted_key]` with dimension-side replication (`sequence(0, factor - 1)` + `explode`), then aggregate `count(*)` and `round(sum(total_amount), 2)`.
- **Timing & repetitions:** `1` warm-up execution (excluded) + **`7` timed repetitions** per `(key_column, workload, strategy)` = `84` timed runs, `280` recorded stages.

### 2.2 Observation-Only Prediction Inputs (Zero Leakage)
Exact dictionary equality was verified between `spark_final_summary.json` and `results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json` (20% deterministic hash split, `blake2b` fallback, seed `42`, `α = 5.0`; disjoint 80% evaluation split used only for P/R/F1):

| Key Column | Obs P / R / F1 | Top-10 Jaccard | Skew Score | Predicted Heavy Keys | Dim Rows (Def / Fix / Adap) | Fact Rows Salted (`_salt_i`) | Distinct Keys (Def / Fix / Adap) |
|---|---|---:|---:|---:|---|---|---|
| `PULocationID` | `1.0000` / `0.8636` / `0.9268` | `1.0000` | `0.5476` | `19` (`bypass=False`) | `265` / `398` (`+133`) / `365` (`+100`) | `2,387,269` (`54.68%`) | `260` / `393` / `360` |
| `DOLocationID` | `0.9474` / `1.0000` / `0.9730` | `1.0000` | `0.4871` | `19` (`bypass=False`) | `265` / `398` (`+133`) / `364` (`+99`) | `2,126,406` (`48.70%`) | `260` / `393` / `359` |

Per-key adaptive salt factors:
- **`PULocationID`:** `{236:8, 237:8, 161:7, 132:7, 142:7, 162:6, 79:6, 186:6, 230:6, 138:6, 239:6, 68:6, 234:6, 170:6, 163:6, 141:6, 48:6, 249:5, 140:5}` (all `19` keys salted with factor `8` in `Fixed_Salting`).
- **`DOLocationID`:** `{236:8, 237:8, 161:7, 142:6, 239:6, 170:6, 162:6, 230:6, 141:6, 68:6, 79:6, 234:6, 163:6, 238:6, 246:6, 48:6, 263:6, 186:5, 140:6}`.

### 2.3 Per-Stage Task-Skew Selection & Statistical Formulas
Implemented in [`StageMetricsCollector.scala`](file:///D:/BD06_HeavyKey_Prediction/src/scala/src/main/scala/com/bd06/spark/StageMetricsCollector.scala) and verified in [`StageMetricsCollectorSpec.scala`](file:///D:/BD06_HeavyKey_Prediction/src/scala/src/test/scala/com/bd06/spark/StageMetricsCollectorSpec.scala):

- **Task duration clamping:** Each task's `executorRunTime` (ms) is clamped to `math.max(1L, rawMs)` only for ratio calculation to prevent division by zero; unclamped `rawTaskDurationsMs` are preserved in `spark_final_stages.csv`. Failed/killed tasks are excluded.
- **Per-stage skew ratio:** For each stage `s`, `maxMedianRatio(s) = max(D_s) / median(D_s)`, where `median` and quartiles (`Q25`, `Q75`) use standard linear interpolation (`pos = p × (n - 1)`).
- **Primary shuffle-reduction stage (`getPrimaryShuffleStageId`):**
  1. Among stages with `recordedTasks > 0` and `shuffleBytesRead > 0`, select the stage with the **largest `shuffleBytesRead`** (tie-break: largest `totalTaskMs`, then highest `stageId`).
  2. Fallback (if no stage read shuffle bytes): largest `totalTaskMs` (tie-break: highest `stageId`).
  - For **Default GroupBy**: selects Stage `ord=1` (final reduce, `8` tasks).
  - For **Salted GroupBy**: selects Stage `ord=1` (salted-key intermediate reduction, `8` tasks — **not** mixed with Stage-0 map or Stage-2 final agg).
  - For **Join**: selects Stage `ord=2` (`SortMergeJoin` reduce, `8` tasks — **not** mixed with fact/dim map stages or the 1-task final `.agg()` stage).
- **Wall-clock statistics:** Sample standard deviation (`ddof=1`), median, Q25, Q75, `IQR = Q75 - Q25`, and `CV = (std / mean) × 100%`. All percentage deltas are computed from **unrounded** values via `((new - base) / base) × 100%`.
- **Shuffle byte semantics:** `shuffle_bytes_written` and `shuffle_bytes_read` are **one-way** payload bytes (verified equal on all `12/12` cells; no task double-counting). `two_way_shuffle_io_bytes = written + read` is reported separately as combined I/O traffic.

---

## 3. Seven-Repeat Results Summary (`spark.cores.max=8`, `n = 7`)

Source: [`spark_final_results.csv`](file:///D:/BD06_HeavyKey_Prediction/results/real_world/nyc_taxi_spark_final/spark_final_results.csv) and [`spark_final_summary.json`](file:///D:/BD06_HeavyKey_Prediction/results/real_world/nyc_taxi_spark_final/spark_final_summary.json).

| Key | Workload | Strategy | Mean ± Std (s) | Median (s) | IQR (s) | CV | Prim. Stage Ratio (Mean / Med) | Pooled Ratio (Legacy) | One-Way Shuffle Write (B) | Part. Imb. (CV) | OK |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|:---:|
| `PU` | GroupBy | Default | `0.2153 ± 0.0249` | `0.2057` | `0.0354` | `11.6%` | `1.4282` / `1.2889` | `2.1056` | `34,247.00` | `1.7627` (`0.4349`) | ✓ |
| `PU` | GroupBy | Fixed | `0.4092 ± 0.0464` | `0.3872` | `0.0795` | `11.3%` | `1.3306` / `1.3125` | `11.8193` | `82,339.43` | `1.2701` (`0.2103`) | ✓ |
| `PU` | GroupBy | Adaptive | `0.3585 ± 0.0370` | `0.3491` | `0.0363` | `10.3%` | `1.1130` / `1.0833` | `13.9362` | `76,936.86` | `1.3495` (`0.2290`) | ✓ |
| `PU` | Join | Default | `0.9645 ± 0.0939` | `0.9974` | `0.1129` | `9.7%` | `1.7072` / `1.7187` | `3.0825` | `40,091,847.00` | `1.7627` (`0.4349`) | ✓ |
| `PU` | Join | Fixed* | `3.5318 ± 5.6132` | **`1.4695`** | `0.2885` | `158.9%` | `1.2488` / `1.2466` | `5.5749` | `51,450,456.00` | `1.2701` (`0.2103`) | ✓ |
| `PU` | Join | Adaptive | `1.2302 ± 0.1274` | `1.1925` | `0.1132` | `10.4%` | `1.3586` / `1.3826` | `1.4969` | `50,665,878.00` | `1.3495` (`0.2290`) | ✓ |
| `DO` | GroupBy | Default | `0.1500 ± 0.0098` | `0.1488` | `0.0106` | `6.5%` | `1.3676` / `1.2000` | `2.0699` | `35,017.00` | `1.8214` (`0.4406`) | ✓ |
| `DO` | GroupBy | Fixed | `0.3116 ± 0.0294` | `0.3046` | `0.0310` | `9.4%` | `1.1319` / `1.1111` | `17.3247` | `82,716.00` | `1.2093` (`0.1780`) | ✓ |
| `DO` | GroupBy | Adaptive | `0.3117 ± 0.0243` | `0.3049` | `0.0235` | `7.8%` | `1.0980` / `1.1000` | `18.1311` | `76,813.57` | `1.2014` (`0.1810`) | ✓ |
| `DO` | Join | Default | `0.8523 ± 0.0589` | `0.8424` | `0.0788` | `6.9%` | `1.9552` / `1.9848` | `3.0092` | `41,301,315.00` | `1.8214` (`0.4406`) | ✓ |
| `DO` | Join | Fixed | `1.0449 ± 0.1258` | `1.0186` | `0.0721` | `12.0%` | `1.1779` / `1.1838` | `1.2494` | `52,112,055.00` | `1.2093` (`0.1780`) | ✓ |
| `DO` | Join | Adaptive | `1.0751 ± 0.1658` | `1.0425` | `0.0434` | `15.4%` | `1.1758` / `1.1749` | `1.4306` | `51,475,090.00` | `1.2014` (`0.1810`) | ✓ |

*\*`PU Join Fixed_Salting` outlier forensics (retained in all primary statistics):* Repetition 3 took **`16.2571s`**, inflating the mean to `3.5318s` (`CV = 158.9%`) and the pooled ratio to `5.5749` (rep-3 pooled `30.6447`). Inspecting the Spark event log (`app-20261222103028-0000`) pinpoints the exact cause: **Stage `200`, Task `978` (Executor `1`)** had `runMs = 15,353 ms`, `gcMs = 35 ms`, `deserMs = 8 ms`, and **`shuffleWriteTime = 14,918.7 ms` (`97.2%` of task duration)** while writing only `6,428,044 B` — a transient WSL2 virtual-disk/OS shuffle-write I/O stall. Its `SortMergeJoin` reduce stage (`stageId = 202`) was completely unaffected (`max = 723 ms`, `med = 580.0 ms`, `ratio = 1.2466`). **Sensitivity check (excluding rep 3, `n = 6`):** mean = `1.4109 ± 0.1606s`, median = `1.3887s` (`+46.29%` vs Default mean; Adaptive `-12.81%` vs `n=6` Fixed mean).

### 3.1 Raw Repetition Wall-Clock Times (seconds)

| Key | Workload | Strategy | Raw 7 Repetitions (s) |
|---|---|---|---|
| `PU` | GroupBy | Default | `[0.2504, 0.1927, 0.2147, 0.2057, 0.1936, 0.2002, 0.2499]` |
| `PU` | GroupBy | Fixed | `[0.4666, 0.4658, 0.3872, 0.3664, 0.4386, 0.3790, 0.3607]` |
| `PU` | GroupBy | Adaptive | `[0.3774, 0.4296, 0.3644, 0.3491, 0.3324, 0.3193, 0.3369]` |
| `PU` | Join | Default | `[1.0726, 0.8812, 1.0166, 0.8058, 0.9974, 0.9436, 1.0341]` |
| `PU` | Join | Fixed | `[1.4695, 1.2246, 16.2571, 1.6275, 1.5467, 1.2893, 1.3080]` |
| `PU` | Join | Adaptive | `[1.2577, 1.1270, 1.1045, 1.1925, 1.1755, 1.4832, 1.2713]` |
| `DO` | GroupBy | Default | `[0.1505, 0.1488, 0.1422, 0.1399, 0.1567, 0.1439, 0.1680]` |
| `DO` | GroupBy | Fixed | `[0.2999, 0.3111, 0.3610, 0.2761, 0.2887, 0.3395, 0.3046]` |
| `DO` | GroupBy | Adaptive | `[0.3049, 0.2847, 0.3021, 0.3242, 0.3574, 0.2920, 0.3168]` |
| `DO` | Join | Default | `[0.9123, 0.8282, 0.8062, 0.7663, 0.9312, 0.8424, 0.8796]` |
| `DO` | Join | Fixed | `[1.0413, 1.3187, 1.0186, 0.9750, 1.0399, 0.9620, 0.9585]` |
| `DO` | Join | Adaptive | `[1.0043, 1.0027, 0.9415, 1.0449, 1.0425, 1.0488, 1.4413]` |

*(Full 6-decimal precision values are stored in [`spark_final_repetitions.csv`](file:///D:/BD06_HeavyKey_Prediction/results/real_world/nyc_taxi_spark_final/spark_final_repetitions.csv).)*

---

## 4. Exact Unrounded Comparisons (Default vs Fixed vs Adaptive)

All percentages below come directly from `spark_final_summary.json` (computed from unrounded floats):

| Key | Workload | Comparison | Wall Mean % | Wall Median % | Prim. Stage Ratio Mean % | Prim. Stage Ratio Med % | One-Way Shuffle Write % | Part. Imb. % |
|---|---|---|---:|---:|---:|---:|---:|---:|
| `PU` | GroupBy | Fixed vs Default | `+90.04%` | `+88.28%` | `-6.84%` | `+1.83%` | `+140.43%` | `-27.94%` |
| `PU` | GroupBy | Adaptive vs Default | `+66.49%` | `+69.76%` | `-22.07%` | `-15.95%` | `+124.65%` | `-23.44%` |
| `PU` | GroupBy | Adaptive vs Fixed | `-12.40%` | `-9.84%` | `-16.35%` | `-17.46%` | `-6.56%` (`-5,402.57 B`) | `+6.25%` |
| `PU` | Join | Fixed vs Default | `+266.19%`† | `+47.33%` | `-26.85%` | `-27.47%` | `+28.33%` | `-27.94%` |
| `PU` | Join | Adaptive vs Default | `+27.56%` | `+19.56%` | `-20.42%` | `-19.56%` | `+26.37%` | `-23.44%` |
| `PU` | Join | Adaptive vs Fixed | `-65.17%`† | `-18.85%` | `+8.79%` | `+10.91%` | `-1.52%` (`-784,578 B`) | `+6.25%` |
| `DO` | GroupBy | Fixed vs Default | `+107.71%` | `+104.72%` | `-17.23%` | `-7.41%` | `+136.22%` | `-33.61%` |
| `DO` | GroupBy | Adaptive vs Default | `+107.83%` | `+104.86%` | `-19.71%` | `-8.33%` | `+119.36%` | `-34.04%` |
| `DO` | GroupBy | Adaptive vs Fixed | `+0.05%` | `+0.07%` | `-2.99%` | `-1.00%` | `-7.14%` (`-5,902.43 B`) | `-0.66%` |
| `DO` | Join | Fixed vs Default | `+22.59%` | `+20.92%` | `-39.75%` | `-40.36%` | `+26.18%` | `-33.61%` |
| `DO` | Join | Adaptive vs Default | `+26.15%` | `+23.75%` | `-39.86%` | `-40.80%` | `+24.63%` | `-34.04%` |
| `DO` | Join | Adaptive vs Fixed | `+2.90%` | `+2.34%` | `-0.18%` | `-0.75%` | `-1.22%` (`-636,965 B`) | `-0.66%` |

*†Driven by the single rep-3 `14.92s` shuffle-write stall; excluding rep 3 (`n = 6`), Fixed vs Default mean is `+46.29%` and Adaptive vs Fixed mean is `-12.81%`.*

**Key interpretation — separating runtime, shuffle volume, task skew, and partition balance:**
- **Partition balance:** Salting consistently cut `max/mean` partition load from `1.7627–1.8214` down to `1.2014–1.3495` (`-23.44%` to `-34.04%`).
- **Reducer-stage task skew:** Salting consistently cut `SortMergeJoin` reduce-stage `max/median` from `1.7072–1.9552` down to `1.1758–1.3586` (`-20.42%` to `-39.86%`), and intermediate `GroupBy` reduce-stage mean `max/median` from `1.3676–1.4282` down to `1.0980–1.3306` (`-6.84%` to `-22.07%`).
- **Runtime vs balance trade-off:** Because `max` partition size under Default is only `~962K–994K` rows (`< 2×` mean) and each reducer completes in `268–561 ms` on 8 cores, the extra cost of `_salt_i` string construction, `+10.2–11.4 MB` fact-side shuffle writes (Join), and an extra shuffle stage (GroupBy) outweighs the reducer-skew savings on end-to-end wall time.

---

## 5. Per-Stage Breakdown & Root-Cause Evidence

### 5.1 GroupBy — Resolving the Cross-Stage Pooling Artifact & Small Default Shuffle

| Key | Strategy | `ord=0` Map Stage (`8` tasks) | `ord=1` Primary Reduce (`8` tasks) | `ord=2` Final Agg (`8` tasks) | Legacy Pooled Ratio |
|---|---|---|---|---|---:|
| `PU` | Default | `med 69.8 ms`, `max 82.4 ms`, **`r=1.183`**, `sw 34,247 B` | `med 13.1 ms`, `max 18.7 ms`, **`r=1.428`**, `sr 34,247 B` | — | `2.106` |
| `PU` | Fixed | `med 180.7 ms`, `max 201.4 ms`, **`r=1.113`**, `sw 72,800 B` | `med 17.4 ms`, `max 22.9 ms`, **`r=1.331`**, `sr 72,800 B`, `sw 9,539 B` | `med 8.2 ms`, `max 11.7 ms`, `r=1.371`, `sr 9,539 B` | **`11.819`** |
| `PU` | Adaptive | `med 171.6 ms`, `max 189.4 ms`, **`r=1.104`**, `sw 67,629 B` | `med 14.4 ms`, `max 16.1 ms`, **`r=1.113`**, `sr 67,629 B`, `sw 9,308 B` | `med 6.8 ms`, `max 7.6 ms`, `r=1.110`, `sr 9,308 B` | **`13.936`** |
| `DO` | Default | `med 61.9 ms`, `max 67.0 ms`, **`r=1.085`**, `sw 35,017 B` | `med 7.5 ms`, `max 10.4 ms`, **`r=1.368`**, `sr 35,017 B` | — | `2.070` |
| `DO` | Fixed | `med 158.1 ms`, `max 176.3 ms`, **`r=1.116`**, `sw 73,242 B` | `med 9.9 ms`, `max 11.1 ms`, **`r=1.132`**, `sr 73,242 B`, `sw 9,474 B` | `med 5.1 ms`, `max 9.0 ms`, `r=1.832`, `sr 9,474 B` | **`17.325`** |
| `DO` | Adaptive | `med 157.8 ms`, `max 177.0 ms`, **`r=1.123`**, `sw 67,565 B` | `med 8.9 ms`, `max 9.7 ms`, **`r=1.098`**, `sr 67,565 B`, `sw 9,249 B` | `med 6.1 ms`, `max 11.1 ms`, `r=1.971`, `sr 9,249 B` | **`18.131`** |

- **Why Default GroupBy shuffle is only `34.2–35.0 KB`:** Spark's **mapper-side partial hash aggregation** (`HashAggregateExec`) collapses `4,366,094` rows on each of the 8 cached partitions down to at most `8 × 260 = 2,080` partial `(key, count)` pairs before shuffling. Salted GroupBy expands the partial key space (`393` Fixed / `359–360` Adaptive vs `260` Default), adds `_salt_i` strings (`~67.6–73.2 KB` Stage-0 write), **and** introduces a second shuffle stage (`~9.2–9.5 KB` Stage-1 write), yielding `76.8–82.7 KB` one-way total (`2.19×–2.40×` Default).
- **Why pooled `max/median` was misleading:** In Salted GroupBy, `16` of `24` tasks are short `5–17 ms` Stage-1/2 aggregation tasks while `8` are `158–201 ms` Stage-0 scan+concat tasks. Pooling them divides `~180 ms` by `~10–15 ms`, producing `11.8×–18.1×` even though every individual stage is balanced (`1.10×–1.33×` in `ord=0` and `ord=1`).

### 5.2 Join — Exact Dim-Map vs Fact-Map Shuffle Attribution (`n = 7` each)

Measured directly by separating the two `shuffleBytesRead == 0` map stages of each `SortMergeJoin` in `spark_final_stages.csv` (the `ord=2 → ord=3` final `count/sum` shuffle is exactly `520.0 B` across all 42 runs):

| Key | Strategy | Dim-Map Write (Mean B) | Dim % of Maps | Fact-Map Write (Mean B) | Fact % of Maps | Extra vs Default (Dim / Fact) |
|---|---|---:|---:|---:|---:|---|
| `PU` | Default | `6,135.0` | `0.0153%` | `40,085,192.0` | `99.9847%` | baseline |
| `PU` | Fixed | `8,466.0` | `0.0165%` | `51,441,470.0` | `99.9835%` | `+2,331 B` (`0.0205%`) / **`+11,356,278 B` (`99.9795%`)** |
| `PU` | Adaptive | `8,122.0` | `0.0160%` | `50,657,236.0` | `99.9840%` | `+1,987 B` (`0.0188%`) / **`+10,572,044 B` (`99.9812%`)** |
| `DO` | Default | `6,135.0` | `0.0149%` | `41,294,660.0` | `99.9851%` | baseline |
| `DO` | Fixed | `8,514.0` | `0.0163%` | `52,103,021.0` | `99.9837%` | `+2,379 B` (`0.0220%`) / **`+10,808,361 B` (`99.9780%`)** |
| `DO` | Adaptive | `8,118.0` | `0.0158%` | `51,466,452.0` | `99.9842%` | `+1,983 B` (`0.0195%`) / **`+10,171,792 B` (`99.9805%`)** |

- **Dim replication is negligible (`+1.98–2.38 KB`, `~0.02%` of the increase).** **>99.97%** of the extra Join shuffle write bytes come from appending the 7-byte `_salt_i` suffix to `2,387,269` (`PU`, `54.68%`) and `2,126,406` (`DO`, `48.70%`) fact-side rows.
- **Why Adaptive saved `636,965–784,578 B` (`1.22%–1.52%`) vs Fixed on Join:** Both salt the exact same `19` keys (so the exact same number of fact rows carry `_salt_i`), but Adaptive emits fewer distinct `salted_key` values (`360`/`359` vs `393`), improving LZ4 shuffle-block compression (`spark.shuffle.compress=true`).

### 5.3 Executor Task Distribution (Worker Utilization)
Across all 84 timed repetitions, Spark distributed tasks almost evenly (~50/50) across both Standalone executors (`0` and `1`, `4` cores each):
- `GroupBy Default`: `56` vs `56` tasks (`PU`: `2,389` vs `2,323 ms`; `DO`: `1,950` vs `1,938 ms`).
- `GroupBy Fixed / Adaptive`: `84` vs `84` tasks on every run (`PU Fix`: `5,946` vs `5,748 ms`; `PU Adap`: `5,187` vs `5,559 ms`; `DO Fix`: `4,810` vs `4,981 ms`; `DO Adap`: `4,864` vs `4,877 ms`).
- `Join` (all 6 cells): `86–89` vs `86–89` tasks per 175-task batch (e.g., `DO Default`: `13,453` vs `13,792 ms`; `DO Adaptive`: `22,748` vs `23,746 ms`). Only `PU Join Fixed` was skewed (`31,039` vs `42,506 ms`), explained entirely by rep-3 `task=978` (`15,353 ms`) running on Executor `1`.

---

## 6. Comparison Against the Original 3-Repeat Benchmark (`cores_max=4`)

Original results preserved untouched at [`results/real_world/nyc_taxi_spark/spark_benchmark_results.csv`](file:///D:/BD06_HeavyKey_Prediction/results/real_world/nyc_taxi_spark/spark_benchmark_results.csv):

| Key | Workload | Strategy | Old (`cores=4, n=3`) Mean / Med (s) | Final (`cores=8, n=7`) Mean / Med (s) | Old Shuf. Write (B) | Final Shuf. Write (B) | Old Pooled Ratio | Final Prim. Stage Ratio |
|---|---|---|---:|---:|---:|---:|---:|---:|
| `PU` | GroupBy | Default | `0.5880` / `0.5253` | `0.2153` / `0.2057` | `34,161` | `34,247` | `1.624` | `1.428` |
| `PU` | GroupBy | Fixed | `0.7625` / `0.7553` | `0.4092` / `0.3872` | `82,368` | `82,339` | `10.360` | `1.331` |
| `PU` | GroupBy | Adaptive | `0.6251` / `0.6371` | `0.3585` / `0.3491` | `77,820` | `76,937` | `10.048` | `1.113` |
| `PU` | Join | Default | `1.4358` / `1.4339` | `0.9645` / `0.9974` | `40,097,607` | `40,091,847` | `3.087` | `1.707` |
| `PU` | Join | Fixed | `1.9907` / `1.8558` | `3.5318`* / `1.4695` | `51,449,666` | `51,450,456` | `1.814` | `1.249` |
| `PU` | Join | Adaptive | `1.8527` / `1.7781` | `1.2302` / `1.1925` | `50,672,399` | `50,665,878` | `1.703` | `1.359` |
| `DO` | GroupBy | Default | `0.5060` / `0.5055` | `0.1500` / `0.1488` | `35,098` | `35,017` | `2.146` | `1.368` |
| `DO` | GroupBy | Fixed | `1.0545` / `1.0098` | `0.3116` / `0.3046` | `82,206` | `82,716` | `15.267` | `1.132` |
| `DO` | GroupBy | Adaptive | `0.9922` / `0.9833` | `0.3117` / `0.3049` | `76,711` | `76,814` | `18.730` | `1.098` |
| `DO` | Join | Default | `1.8595` / **`1.5534`** | `0.8523` / **`0.8424`** | `41,296,179` | `41,301,315` | `3.006` | `1.955` |
| `DO` | Join | Fixed | `1.6989` / **`1.6911`** | `1.0449` / **`1.0186`** | `52,121,967` | `52,112,055` | `1.264` | `1.178` |
| `DO` | Join | Adaptive | `2.2328` / `2.1060` | `1.0751` / `1.0425` | `51,483,011` | `51,475,090` | `1.631` | `1.176` |

- **Doubling active cores (`4 → 8`)** eliminated the 2-wave scheduling bottleneck (`8` partitions now execute in **1 wave**) and lowered median runtimes by **`21%–71%`** across every cell.
- **Shuffle write bytes replicated within `<0.62%`** on GroupBy and **`<0.02%`** on Join (tiny LZ4 block differences from `monotonically_increasing_id` partitioning).
- **Original 3-repeat unrounded percentage note:** Earlier rounded deltas in `NYC_TAXI_SPARK_BENCHMARK_REPORT.md` differed slightly from exact unrounded CSV values (`PU Join` Adaptive vs Default task skew: **`-44.83%`** vs reported `-45.0%`; `DO Join` Fixed vs Default: **`-57.95%`** vs `-58.1%`; `DO Join` Adaptive vs Default: **`-45.74%`** vs `-45.8%`). Those original files remain preserved unaltered as historical records; all percentages in this final report are computed from unrounded values.

---

## 7. Verification & Test Results

| Verification Check | Command / Evidence | Exact Result |
|---|---|---|
| Scala Maven build & ScalaTest | `mvn -f src/scala/pom.xml test package -B` (WSL2, Maven `3.9.9`) | **`8` run, `8` succeeded, `0` failed, `0` ignored, `0` pending** (`4` suites; JAR rebuilt, `BUILD SUCCESS`) |
| Python regression suite | `python.exe -m pytest tests/ -q --tb=short` (Windows Python `3.12.10`) | **`109 passed, 3 skipped, 0 failed` in `4.06s`** (3 skipped = `TestSparkPerKeySalting`, require PySpark in WSL2) |
| Benchmark output correctness | `spark_final_summary.json` | **`12/12` `True`** (`GroupBy` exact dict equality; `Join` exact `4,366,094` rows & `$139,525,934.07`) |
| Stage-vs-global collector audit | `verify_nyc_spark_final.py` | **`0/84` rep mismatches**, **`0/280` incomplete stages** (`recorded_tasks == declared_num_tasks`) |
| Independent stats re-check | `verify_nyc_spark_final.py` | Mean, std (`ddof=1`), median, IQR match raw `raw_times_sec` within `<1e-3`; `sw == sr` exact |
| Zero-leakage check | `adaptive_decision_used == hash_det` | `PULocationID`: **`True`**, `DOLocationID`: **`True`** |
| Event log check | `app-20261222103028-0000` | `27,273,898 B`, `6,655` events, `2,571` `TaskEnd`, `380` `StageCompleted`, `2` executors × `4` cores |
| Prior results & ZIPs untouched | `submission/ZIP_Archives/`, `results/real_world/nyc_taxi_spark/` | All 4 ZIPs & prior CSV/JSON/report timestamps unchanged |

---

## 8. Limitations & Methodological Notes

1. **Single-host WSL2 topology:** Both workers ran on one machine over loopback TCP; results do **not** capture multi-node network latency, rack locality, or real cluster contention.
2. **Moderate real-world skew:** NYC Taxi Oct 2026 exhibits `max/mean = 1.76–1.82` (far milder than synthetic Zipf `α = 1.5–2.0`). Salting is structurally designed to help when a single reducer straggler dominates wall-clock time, not when reducers finish in `<0.6s`.
3. **Sample size (`n = 7`) & single-host jitter:** Seven repetitions improve substantially over `n = 3` (and median/IQR prevented the `16.26s` stall from distorting `PU Join Fixed`), but we make **no claim of formal statistical significance** or universal speedup.
4. **Transient shuffle-write stall:** Rep 3 of `PU Join Fixed_Salting` experienced a `14.92s` `Shuffle Write Time` spike (`gcMs = 35 ms`) for `6.43 MB` on WSL2 virtual storage. It is retained in all primary tables and documented via sensitivity check.
5. **Py4J `waitUntilEmpty` return wrapper:** In `spark_final_repetitions.csv`, `listener_drained` logged `False` on all 84 rows because Py4J returned `None`/`Unit` or threw on `listenerBus().waitUntilEmpty(5000)`, invoking the `time.sleep(0.1)` fallback. Independently auditing `spark_final_stages.csv` confirmed **`0/280` incomplete stages** and **`0/84` collector mismatches** — zero events were dropped.
6. **AQE disabled & broadcast disabled:** `spark.sql.adaptive.enabled=false` and `autoBroadcastJoinThreshold=-1` isolate pure salting behavior for comparability against the 3-repeat baseline; in production, Spark would normally broadcast the 265-row `taxi_zone_lookup.csv` (`< 10 KB`).
7. **Observer-only Catalyst rule:** `HeavyKeySketchExtension` was loaded and observed `856` operators, but `HeavyKeyOptimizerRule` does not rewrite plans automatically; salting is invoked explicitly in the DataFrame benchmark.
8. **Tiny cross-session `monotonically_increasing_id` drift:** `Adaptive_Salting` partition imbalance shifted from `1.3500 → 1.3495` (`PU`) and `1.2021 → 1.2014` (`DO`) relative to the earlier run because `monotonically_increasing_id()` encodes upstream partition IDs across sessions; within each run, all 3 strategies share the exact same cached `raw_df`.

---

## 9. Exact Reproduction Commands

**1. Compile & test the Scala Spark SQL extension and fixed `StageMetricsCollector` (WSL2):**
```bash
export PATH="$HOME/tools/apache-maven-3.9.9/bin:$PATH"
export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java))))
cd /mnt/d/BD06_HeavyKey_Prediction
mvn -f src/scala/pom.xml test package -B
```

**2. Run the final 7-repeat `spark.cores.max=8` Spark `3.5.4` Standalone benchmark (WSL2):**
```bash
sed -i 's/\r$//' /mnt/d/BD06_HeavyKey_Prediction/experiments/real_world/run_nyc_taxi_spark_final.sh
chmod +x /mnt/d/BD06_HeavyKey_Prediction/experiments/real_world/run_nyc_taxi_spark_final.sh
/mnt/d/BD06_HeavyKey_Prediction/experiments/real_world/run_nyc_taxi_spark_final.sh
```

**3. Run the Python regression test suite (Windows):**
```powershell
python -m pytest tests/ -q --tb=short
```

---

## 10. Artifacts Created / Modified

- **Modified (backward-compatible fix):** [`src/scala/src/main/scala/com/bd06/spark/StageMetricsCollector.scala`](file:///D:/BD06_HeavyKey_Prediction/src/scala/src/main/scala/com/bd06/spark/StageMetricsCollector.scala)
- **Added (ScalaTest):** [`src/scala/src/test/scala/com/bd06/spark/StageMetricsCollectorSpec.scala`](file:///D:/BD06_HeavyKey_Prediction/src/scala/src/test/scala/com/bd06/spark/StageMetricsCollectorSpec.scala)
- **Rebuilt JAR:** `src/scala/target/heavy-key-sketch-extension-1.0.0.jar`
- **Added (benchmark scripts):** [`experiments/real_world/nyc_taxi_spark_final_benchmark.py`](file:///D:/BD06_HeavyKey_Prediction/experiments/real_world/nyc_taxi_spark_final_benchmark.py), [`experiments/real_world/run_nyc_taxi_spark_final.sh`](file:///D:/BD06_HeavyKey_Prediction/experiments/real_world/run_nyc_taxi_spark_final.sh)
- **Added (final results, prior results untouched):** `results/real_world/nyc_taxi_spark_final/` (`spark_final_results.csv`, `spark_final_repetitions.csv`, `spark_final_stages.csv`, `spark_final_summary.json`, `spark_cluster_evidence.txt`, `event_logs/app-20261222103028-0000`)
- **Added (this report):** [`reports/NYC_TAXI_SPARK_FINAL_BENCHMARK_REPORT.md`](file:///D:/BD06_HeavyKey_Prediction/reports/NYC_TAXI_SPARK_FINAL_BENCHMARK_REPORT.md)
