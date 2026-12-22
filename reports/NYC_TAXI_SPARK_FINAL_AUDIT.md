# Final Independent Technical Audit — NYC Yellow Taxi Spark 3.5.4 Benchmark

**Project:** BD-06 — Sketch-Based Heavy-Key Prediction Before the Shuffle  
**Audit Date:** 2026-12-22  
**Audit Mode:** Strict read-only technical audit (no source files, CSVs, JSONs, or submission ZIPs modified)  
**Files Audited:**
- `experiments/real_world/nyc_taxi_spark_benchmark.py`
- `experiments/real_world/run_nyc_taxi_spark.sh`
- `results/real_world/nyc_taxi_spark/spark_benchmark_results.csv`
- `results/real_world/nyc_taxi_spark/spark_benchmark_summary.json`
- `results/real_world/nyc_taxi_spark/spark_cluster_evidence.txt`
- `reports/NYC_TAXI_SPARK_BENCHMARK_REPORT.md`
- `src/scala/src/main/scala/com/bd06/spark/StageMetricsCollector.scala`
- `src/python/salting/adaptive_salting.py`

---

## Executive Verdict Table

| # | Audit Check | Verdict | Key Evidence |
|---|---|---|---|
| 1 | Complete `4,366,094`-row Parquet used | **PASS** | `validation.counted_num_rows == spark.total_rows == 4,366,094`; Join counts = `4,366,094` in all 6 cells. |
| 2 | Equivalent logical workloads & correctness | **PASS** | GroupBy dicts match `Default` identically; all 6 Join cells return exact `(4,366,094, $139,525,934.07)`. |
| 3 | Salting, replication & join semantics | **PASS** | `build_adaptive_salted_df` / `build_adaptive_replicated_dim_df` preserve nulls/non-heavy keys; `monotonically_increasing_id` modulo preserves uniform salt spread. |
| 4 | Observation-only predictions (zero leakage) | **PASS** | Exact dict equality verified against `results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json` (`19` keys each for `PU` and `DO`). |
| 5 | Wall-clock mean & std validation | **PASS** | All `12/12` means and sample stds match `raw_times_sec` to `1e-4`. |
| 6 | Shuffle byte verification & double-counting | **PASS WITH CAVEAT** | `written == read` on all `12/12` rows (no task double-counting). However, `total_shuffle_bytes = written + read` counts each logical byte twice, and `int(mean(sw)) + int(mean(sr))` differs from `int(mean(st))` by `1 B` on 2 rows due to truncation. |
| 7 | GroupBy `68–70 KB` vs `153–165 KB` explanation | **VERIFIED** | Mapper-side partial hash aggregation collapses `4.36M` rows to `260` keys (Default) vs `~400` salted keys (Fixed) / `~360` (Adaptive), plus an extra shuffle stage. |
| 8 | Task-skew & partition-imbalance formulas | **NEEDS CAVEAT** | Partition imbalance/CV formulas are exact (`sum == 4,366,094`). **CRITICAL:** `StageMetricsCollector` pools task durations across *all stages*, causing Salted GroupBy's `10–19×` `max/median` ratio to reflect **Stage-1 map vs. Stage-2/3 final-agg mixing**, NOT reducer skew. |
| 9 | Spark config, workers, memory & warm-up | **PASS WITH CAVEAT** | `1` warm-up + `3` repeats, `AQE=false`, `autoBroadcastJoinThreshold=-1`. **Caveat:** `spark.cores.max=4` left half of the `8` worker cores idle (2 waves of 4 tasks), and `spark_cluster_evidence.txt` lacks executor PIDs / event logs. |
| 10 | Sufficiency of `3` timed repetitions | **INSUFFICIENT FOR CLOSE CLAIMS** | High single-host variance (`CV = 40.2%` on `DO` Join Default, `31.2%` on `PU` GroupBy Default, `22.8%` on `DO` Join Adaptive). |
| 11 | Misleading interpretations / unsupported claims | **4 ISSUES FOUND** | (a) `DO` Join Fixed "faster than Default" ignores a `2.7106s` Default outlier (Default **median** is `1.5534s` < Fixed `1.6911s`!); (b) Join extra shuffle bytes come **>99.9% from fact-side `_salt_i` string expansion**, not the 265-row dim table; (c) GroupBy `10–19×` ratio is cross-stage mixing; (d) `0.06–0.17 pp` rounding diffs in report percentages. |

---

## 1. Complete Dataset Verification
- `results/real_world/nyc_taxi_hash_det/dataset_validation.json`: `metadata_num_rows = 4,366,094`, `counted_num_rows = 4,366,094`, `0` nulls in `PULocationID` and `DOLocationID`.
- `spark_benchmark_summary.json`: `environment.total_rows = 4,366,094`, `environment.dim_rows = 265`.
- Every Join strategy (`Default`, `Fixed_Salting`, `Adaptive_Salting`) on both `PULocationID` and `DOLocationID` produced exact `join_count = 4,366,094` and exact `join_sum_total_amount = 139,525,934.07` (identical to the cent, well inside the `$0.05` tolerance).

---

## 2. Logical Equivalence & Salting Semantics Audit
- `raw_df` caches `(PULocationID, DOLocationID, total_amount, _row_id)` across `8` partitions and is shared identically by all 3 strategies.
- `build_adaptive_salted_df()` uses Spark SQL `create_map` + `pmod(abs(row_id), factor)` for heavy keys (`col.isNotNull() & factor_expr.isNotNull() & factor_expr > 1`), leaving non-heavy and null keys unchanged.
- `build_adaptive_replicated_dim_df()` replicates only predicted heavy keys via `sequence(0, factor - 1)` + `explode`.
- Dimension row expansion:
  - `PULocationID`: `265` (Default) → `398` (`+133`, Fixed `S=8`) → `365` (`+100`, Adaptive).
  - `DOLocationID`: `265` (Default) → `398` (`+133`, Fixed `S=8`) → `364` (`+99`, Adaptive).
- GroupBy: `Default` runs `groupBy(key).agg(count(*))`; Salted runs two-phase `groupBy(key, salted_key).agg(count(*)).groupBy(key).agg(sum("cnt"))`. Every strategy produced an identical `{key: count}` dict (`correctness = True`).
- Join: `Default` joins `raw_df[key_col] == dim_df["dim_key"]`; Salted joins `left["salted_key"] == right["salted_key"]`. Exact match on all 6 cells.

---

## 3. Observation-Only Prediction & Leakage Verification
Direct dictionary equality check between `results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json` and `spark_benchmark_summary.json`:
- `PULocationID`: **Exact match = `True`** (`19` keys, `bypass = False`, `skew_score = 0.5476`).
- `DOLocationID`: **Exact match = `True`** (`19` keys, `bypass = False`, `skew_score = 0.4871`).
- `nyc_taxi_spark_benchmark.py` never imports evaluation counters or exact ground-truth frequencies when building `fixed_dec` or `adaptive_dec`.

---

## 4. Independent Validation of Means, Sample Std Devs & Range Overlap (`n = 3`)

All `12/12` reported `wall_sec_mean` and `wall_sec_std` values match `statistics.mean` and `statistics.stdev` (sample std, `ddof=1`) of `raw_times_sec` to within `1e-4`.

| Key | Workload | Strategy | Raw Times (s) | Mean ± Std (s) | Median (s) | Time CV |
|---|---|---|---|---:|---:|---:|
| `PULocationID` | GroupBy | Default | `[0.5253, 0.4444, 0.7943]` | `0.5880 ± 0.1832` | `0.5253` | `31.2%` |
| `PULocationID` | GroupBy | Fixed | `[0.8477, 0.6845, 0.7553]` | `0.7625 ± 0.0818` | `0.7553` | `10.7%` |
| `PULocationID` | GroupBy | Adaptive | `[0.6371, 0.6743, 0.5637]` | `0.6251 ± 0.0563` | `0.6371` | `9.0%` |
| `PULocationID` | Join | Default | `[1.5995, 1.4339, 1.2740]` | `1.4358 ± 0.1628` | `1.4339` | `11.3%` |
| `PULocationID` | Join | Fixed | `[2.2947, 1.8558, 1.8216]` | `1.9907 ± 0.2638` | `1.8558` | `13.3%` |
| `PULocationID` | Join | Adaptive | `[1.7630, 2.0170, 1.7781]` | `1.8527 ± 0.1425` | `1.7781` | `7.7%` |
| `DOLocationID` | GroupBy | Default | `[0.4208, 0.5055, 0.5916]` | `0.5060 ± 0.0854` | `0.5055` | `16.9%` |
| `DOLocationID` | GroupBy | Fixed | `[1.2293, 1.0098, 0.9244]` | `1.0545 ± 0.1573` | `1.0098` | `14.9%` |
| `DOLocationID` | GroupBy | Adaptive | `[0.9833, 1.0130, 0.9803]` | `0.9922 ± 0.0181` | `0.9833` | `1.8%` |
| `DOLocationID` | Join | Default | `[2.7106, 1.5534, 1.3145]` | `1.8595 ± 0.7467` | **`1.5534`** | **`40.2%`** |
| `DOLocationID` | Join | Fixed | `[1.7268, 1.6911, 1.6788]` | `1.6989 ± 0.0249` | **`1.6911`** | `1.5%` |
| `DOLocationID` | Join | Adaptive | `[2.7933, 2.1060, 1.7992]` | `2.2328 ± 0.5090` | `2.1060` | **`22.8%`** |

### Range-Overlap & Statistical Sufficiency Check (`n = 3`)
- **`PU` Join:** Default `[1.274–1.600]` does **not** overlap Fixed `[1.822–2.295]` or Adaptive `[1.763–2.017]` → Salting slowdown vs. Default is consistent.
- **`DO` GroupBy:** Default `[0.421–0.592]` does **not** overlap Fixed `[0.924–1.229]` or Adaptive `[0.980–1.013]` → Salting slowdown vs. Default is consistent.
- **`DO` Join:** Default `[1.315–2.711]` heavily overlaps both Fixed `[1.679–1.727]` and Adaptive `[1.799–2.793]`. **Crucial finding:** Fixed's lower *mean* (`1.6989s` vs `1.8595s`) is entirely driven by a single `2.7106s` Default outlier; **Default's median (`1.5534s`) is faster than Fixed's median (`1.6911s`)!**
- **Conclusion:** **`3` timed repeats are NOT sufficient** to claim statistically significant wall-time winners on overlapping cells (`PU` GroupBy, `DO` Join, or `Adaptive` vs `Fixed` on `PU` Join / `DO` GroupBy). Recommend `>= 7–10` repeats with median + IQR reporting for follow-up runs.

---

## 5. Shuffle Bytes Audit & Root Cause of Join / GroupBy Shuffle Growth

- **Double-counting check:** `shuffle_bytes_written == shuffle_bytes_read` on all `12/12` rows — Spark `TaskMetrics` does **not** double-count bytes across tasks inside a stage. Note that `total_shuffle_bytes = written + read` reports **two-way I/O volume** (twice the one-way shuffle payload).
- **1-byte truncation discrepancy (benign):** In `PU Join Adaptive` (`50,672,399 × 2 = 101,344,798` vs reported `101,344,799`) and `DO GroupBy Adaptive` (`76,711 × 2 = 153,422` vs reported `153,423`), `int(mean(sw_list)) + int(mean(sr_list))` loses `0.5 + 0.5 = 1` byte relative to `int(mean(st_list))`.
- **Why Default GroupBy shuffle is only `68–70 KB` vs Salted `153–165 KB`:**
  - Spark executes **mapper-side partial hash aggregation** (`HashAggregateExec`) on each of the `8` cached partitions before shuffling.
  - Default emits at most `8 × 260 = 2,080` partial `(key, count)` tuples (`~34–35 KB` written, `~68–70 KB` read+write).
  - Fixed Salting creates `19 × 8 + 241 = 393` distinct `(key, salted_key)` pairs (`+51%` partial keys plus longer `_salt_i` strings) **and adds an extra shuffle stage** (`task_count: 16 → 24`), raising one-way write bytes to `~82 KB` (`~164 KB` total). Adaptive emits `~360` distinct pairs (`~77 KB` written, `~154 KB` total).
- **Major Audit Catch — Why Join Salting Added `+10.8–11.4 MB` Write Bytes (`+24.7%–28.3%` total):**
  - The earlier report did not clearly distinguish fact-side vs. dim-side growth.
  - Expanding `taxi_zone_lookup.csv` from `265` to `398` rows (`+133` rows) accounts for **`< 2 KB` (< 0.02%)**.
  - **>99.9% of the extra Join shuffle bytes come from appending the 7-byte `_salt_i` suffix to `~50–55%` of the `4,366,094` fact-side rows** (`PU`: `+11,352,059` write bytes; `DO`: `+10,825,788` write bytes).
  - **Why Adaptive saved `639–777 KB` write bytes vs. Fixed on Join:** Both salt the same `19` keys with single-digit suffixes `0..7`, but Adaptive uses fewer distinct `salted_key` values (`119` / `118` vs `152`), yielding slightly better LZ4 shuffle-block compression (`spark.shuffle.compress=true`).

---

## 6. Task-Skew & Partition-Imbalance Formulas Audit

- **Partition-imbalance formula:** Independently verified across all `6` `(key, strategy)` entries. Every `partition_loads` array sums to exactly **`4,366,094`**, `mean = 545,761.75`, `imbalance_ratio = max / mean`, and `load_cv = stdev / mean` match to 4 decimal places.
- **Task-skew cross-stage mixing defect (`StageMetricsCollector.scala`):**
  - `StageMetricsCollector.onTaskEnd` appends `math.max(1L, metrics.executorRunTime)` from **every stage** into one flat `taskDurationsMs` buffer.
  - For **Default GroupBy** (`16` tasks = `8` map + `8` reduce), both stages process non-trivial work (`max = 105.67–142.67 ms`, `median = 64.83–66.33 ms`, ratio = `1.62–2.15`).
  - For **Salted GroupBy** (`24` tasks = `8` Stage-1 heavy map tasks + `8` Stage-2 partial-agg tasks + `8` Stage-3 final-agg tasks), **16 of 24 tasks are tiny Stage-2/3 tasks**, pulling the *pooled* median down to `18.0–24.0 ms` while Stage-1 map tasks take `183–351 ms`. Dividing a Stage-1 map task by a Stage-2/3 final-agg task yields **`10.05–18.73×`**, which is a **cross-stage duration mixture artifact, NOT reducer skew**.
  - For **Join** (`25` tasks = `8` fact map + `8` dim map + `8` `SortMergeJoin` reduce + `1` final `.agg()`), the pooled ratio still mixes stages slightly, though the `8` heavy Join reduce tasks dominate the upper tail (`max` dropped from `478.67–617.33 ms` or balanced closer to median `292–363 ms`).
  - *Minor formula note:* `max_median_task_ratio` is the **mean of per-trial ratios**, whereas `max_task_ms_mean / median_task_ms_mean` differs slightly (e.g., `2.862` vs `3.006` on `DO Join Default`).

---

## 7. Spark Configuration, Core Utilization & Evidence Gaps

- **Active configuration:** Spark `3.5.4`, Java `17.0.21.1`, `spark://127.0.0.1:7077`, `2` alive workers (`4` cores / `1,536 MB` each = `8` cores / `3,072 MB` total), `shuffle.partitions=8`, `autoBroadcastJoinThreshold=-1`, `adaptive.enabled=false`, `1` warm-up + `3` timed repeats.
- **Under-utilized worker cores:** `spark.executor.cores=2` + `spark.cores.max=4` gave the app only **`4` cores** (half of the `8` available cluster cores), forcing `8` shuffle partitions to execute in **2 waves of 4**.
- **Cluster evidence gap:** `spark_cluster_evidence.txt` records `jps` (`Master` + 2 `Worker`s) and Master REST JSON (`aliveworkers: 2`), but does **not** record executor JVM PIDs from an active task run or Spark event logs (`spark.eventLog.enabled` was not set).
- **Observer-only extension:** `HeavyKeySketchExtension` was loaded via `--jars` / `--conf`, but `HeavyKeyOptimizerRule` only counts operators and does not rewrite plans.

---

## 8. Discrepancies & Misleading Statements Identified in `NYC_TAXI_SPARK_BENCHMARK_REPORT.md`

1. **`DO` Join Fixed "beat Default" claim is unsupported:** Report wrote `1.699s vs 1.859s (-8.6%)` without flagging that `Default` **median is `1.5534s`** (faster than Fixed's `1.6911s`) and the mean gap stems from one `2.7106s` outlier (`CV = 40.2%`).
2. **Join extra shuffle bytes misattributed:** Should explicitly state that **>99.9% of the `+25–28%` Join shuffle increase comes from fact-side `_salt_i` string expansion**, not replicating the tiny 265-row `taxi_zone_lookup.csv`.
3. **Minor rounding deltas in percentages:** Computed from rounded table entries instead of raw CSV values:
   - `PU Join` task skew Adaptive vs Default: report `-45.0%` vs exact **`-44.83%`** (`+0.17 pp`)
   - `DO Join` task skew Fixed vs Default: report `-58.1%` vs exact **`-57.95%`** (`+0.15 pp`)
   - `DO Join` task skew Adaptive vs Default: report `-45.8%` vs exact **`-45.74%`** (`+0.06 pp`)
4. **Cross-stage `task_skew` caveat needed:** Explain explicitly using `task_count_mean = 24` (`8 + 8 + 8`) why Salted GroupBy's `10–19×` is a Stage-1 vs Stage-2/3 pooling artifact.

---

## 9. Proposed Targeted Corrections (Not Applied Yet — Audit Is Read-Only)

1. **Per-stage `StageMetricsCollector` tracking:** Record `stageId -> ArrayBuffer[Long]` in `StageMetricsCollector.scala` so `max/median` is computed *per shuffle-reducer stage* (never mixing Stage-1 maps with Stage-2/3 aggs).
2. **Increase repeats & report median/IQR:** Use `repeats = 7` (or `10`) and report both `median (IQR)` and `mean ± std` to avoid single-outlier reversals like `DO Join Default`.
3. **Use all 8 cores or document 2-wave execution:** Set `spark.cores.max=8` (or explicitly state `4` active cores / `2` waves of `4` partitions).
4. **Add executor-PID proof & update report text:** Log `spark.eventLog.enabled=true` or executor PIDs, and update the 4 phrasing/rounding items in `reports/NYC_TAXI_SPARK_BENCHMARK_REPORT.md`.

*(All existing source files, raw CSVs, JSONs, synthetic/TPC-DS experiments, and submission ZIPs remain untouched.)*
