# BD-06 Complete Technical Project Audit

**Project ID:** BD-06  
**Official Title:** Sketch-Based Heavy-Key Prediction Before the Shuffle  
**Expanded Research Title:** Sketch-Based Heavy-Key Prediction and Adaptive Salting for Skew Mitigation in Apache Spark: An Empirical Evaluation of Accuracy, Overhead and Runtime Trade-offs  
**Institution:** Amrita Vishwa Vidyapeetham, Chennai — Big Data Analytics  
**Team:** Sumanth Mannam (`CH.SC.U4AIE24044`), Sirasala Kaushik (`CH.SC.U4AIE24070`)  
**Audit Date:** 2026-12-22  
**Audit Mode:** Strict read-only repository audit (no source files modified, deleted, or overwritten)

---

## 1. Executive Summary

This repository contains a **substantial, working Big Data engineering and experimental evaluation project** combining streaming sketches (`CountMinSketch`, `HyperLogLog`, Vitter's Algorithm-L `ReservoirSampler`), a confidence-scored `HeavyKeyPredictor`, fixed and adaptive selective-salting policies, a documented BPAG approximation, a compiled Scala/Spark `3.5.4` SQL extension JAR, DuckDB-generated TPC-DS (`SF=0.01` and `SF=0.1`) experiments, and a same-host WSL2 Spark `3.5.4` Standalone cluster evaluation (`1` master + `2` workers).

**Headline audit verdict:**
- **Core engineering is real and verified in source and raw CSVs:** All Python sketch modules, adaptive per-key Spark salting helpers, BPAG approximation, Scala sketches, compiled extension JAR (`64,648` bytes), and raw benchmark CSVs exist on disk and are internally consistent.
- **Three important caveats every evaluator must know:**
  1. **Datasets are synthetic / generated locally** (no real-world production dataset is used). TPC-DS tables are generated locally via DuckDB `dsdgen` (`SF=0.01` and `SF=0.1`) with synthetic Zipf skew injected on `ss_item_sk`.
  2. **The Scala Spark SQL extension is an observer + placeholder UDF, not an automatic plan rewriter:** `HeavyKeyOptimizerRule` only counts `Aggregate`/`Join` operators and returns the logical plan unchanged; `bd06_salt_key` returns `Murmur3Hash(children, 42)` rather than salting keys.
  3. **Git working tree is currently dirty due to post-commit file reorganization:** Nine root-level report/ZIP files tracked in commit `6734be3` are deleted from root and moved under `reports/` and `submission/ZIP_Archives/`, plus an untracked `research/Source_Packs/Research_Paper_Source_Pack_v2/` duplicate copy exists.

---

## 2. Repository Structure & Git State

### 2.1 Git State (Verified via `git status`, `git branch -v`, `git log --oneline -20`)
- **Active branch:** `final-performance-optimization` at commit **`6734be3`** (`fix: finalize adaptive per-key salting and release consistency`).
- **Protected historical branches (preserved):**
  - `master`: `f9e08a1` (`Finalize heavy-key prediction project and submission`)
  - `rubric-gap-remediation`: `d01b99b` (`Add final independent rubric verification checklist and clarify scan overhead and AQE disclosures`)
- **Remotes:** None configured (`git remote -v` empty).
- **Uncommitted working-tree changes:**
  - Deleted at repo root (moved into subfolders):
    - `Heavy_Key_Prediction_Final_Optimization_Report.{md,docx}` → `reports/Optimization_Reports/`
    - `Heavy_Key_Prediction_Rubric_Remediation_Report.{md,docx}` → `reports/Rubric_Reports/`
    - `Heavy_Key_Prediction_Final_Report.{md,docx}` → `reports/Final_Report/`
    - `Heavy_Key_Prediction_Final_Optimized_Submission.zip` → `submission/ZIP_Archives/` (`4,978,923` bytes)
    - `Heavy_Key_Prediction_Rubric_Complete_Submission.zip` → `submission/ZIP_Archives/` (`2,739,533` bytes)
    - `Heavy_Key_Prediction_Submission.zip` → `submission/ZIP_Archives/` (`1,237,770` bytes)
  - Untracked directories:
    - `reports/` (including `reports/final_submission/01_Report/BD06_Heavy_Key_Prediction_Final_Report_FINAL.{docx,pdf}`, `02_Presentation/Amrita_Heavy_Key_Prediction_Project_Presentation_FINAL.{pptx,pdf}`, `03_Audit/BD06_Final_Cross_Document_Consistency_Audit.md`)
    - `research/Source_Packs/` (contains `Research_Paper_Source_Pack_v2.zip`, `29.3 MB`, and its extracted duplicate repo tree)
    - `submission/ZIP_Archives/`

### 2.2 Top-Level Directories
| Directory | Contents |
|---|---|
| `src/python/` | Sketches (`count_min_sketch.py`, `hyperloglog.py`, `reservoir_sampler.py`), `predictor/heavy_key_predictor.py`, `salting/{salting_strategy.py,adaptive_salting.py}`, `bpag/bpag_partitioner.py`, `data_gen/zipf_generator.py`, `evaluation/metrics.py` |
| `src/scala/` | Maven project (`pom.xml`), Scala sketches & Spark extension (`HeavyKeySketchExtension.scala`, `PureJvmScanBenchmark.scala`, `StageMetricsCollector.scala`), 2 ScalaTest specs, compiled JAR (`target/heavy-key-sketch-extension-1.0.0.jar`, `64,648` B) |
| `tests/` | 11 pytest modules (`test_adaptive_salting.py`, `test_bpag.py`, `test_count_min_sketch.py`, `test_heavy_key_predictor.py`, `test_hyperloglog.py`, `test_metrics.py`, `test_reservoir_sampler.py`, `test_run_experiments.py`, `test_salting_strategy.py`, `test_zipf_generator.py`, `conftest.py`) |
| `experiments/` | `configs/default_config.yaml`, `run_experiments.py`, `scripts/`, `results/`, `rubric_remediation/`, `final_optimization/` (scripts, raw CSVs, logs, plots) |
| `data/` | `.gitkeep` placeholders only + cached DuckDB TPC-DS extension (`data/raw/duckdb_ext/v2.0.1/windows_amd64/tpcds.duckdb_extension`, `48.2 MB`). **No static CSV/Parquet dataset checked in.** |
| `docs/` | 12 Markdown documentation/audit files (`REPORT_INDEX.md`, `RUBRIC_COMPLIANCE_MATRIX.md`, `BPAG_FIDELITY_AUDIT.md`, `BPAG_REPRODUCTION_NOTES.md`, `SYLLABUS_MAPPING.md`, `VIVA_PREPARATION.md`, `FINAL_RUBRIC_VERIFICATION.md`, `base_paper_notes.md`, etc.) |
| `reports/` | Reorganized phase reports + `reports/final_submission/` (FINAL DOCX/PDF report, FINAL PPTX/PDF deck, cross-document consistency audit) |
| `submission/` | Phase 1 snapshot (`FINAL_REPORT.md`, `README.md`, `source/`, `results/`, `figures/`, `tests/`) + `ZIP_Archives/` |
| `diagnostics/` | `spark_diagnostic.log` and `coverage_html/` |

---

## 3. Complete Implementation Inventory

| # | Component | File(s) | Status | Verified Details / Code Findings |
|---|---|---|---|---|
| 1 | **Count-Min Sketch (Python)** | `src/python/sketches/count_min_sketch.py` (173 lines) | **Complete** | Native `list[list[int]]` rows, Kirsch-Mitzenmacher double hashing via single `mmh3.hash64` call (lines 81–87, 103–140), power-of-2 bitmasking (lines 61–62), backward-compatible `table` property. `memory_bytes()` reports nominal `depth * width * 8` (not Python object overhead). |
| 2 | **HyperLogLog (Python)** | `src/python/sketches/hyperloglog.py` (150 lines) | **Complete** | Compact `bytearray` registers (line 51), `int.bit_length()` rank computation (lines 75–90), `add_hash32()` fused-hash helper (lines 92–100), small-range linear counting and large-range 32-bit correction (lines 127–138). |
| 3 | **Reservoir Sampling (Python)** | `src/python/sketches/reservoir_sampler.py` (145 lines) | **Complete** | Implements **Vitter's Algorithm L** (geometric skip gaps, `_init_algo_l` lines 43–48, `add` lines 50–67, `add_batch` lines 69–94). **Docstring bug:** line 1 still says `Algorithm R`. |
| 4 | **Vitter's Algorithm L (Scala)** | `src/scala/src/main/scala/com/bd06/sketches/ReservoirSampler.scala` (80 lines) | **Complete** | Algorithm L with deterministic seed. `mergeInPlace` (lines 51–76) merges two reservoirs sequentially via iterator probabilities weighted by `_count / total`. |
| 5 | **Zipf Data Generator** | `src/python/data_gen/zipf_generator.py` (159 lines) | **Complete** | NumPy `default_rng` inverse-CDF sampling with $P(r) \propto 1/r^s$. Produces keys `"key_0" .. "key_{C-1}"`. |
| 6 | **Heavy-Key Predictor** | `src/python/predictor/heavy_key_predictor.py` (177 lines) | **Complete** | `threshold = alpha * (N / max(1, HLL_estimate))` (lines 85–90). Queries CMS for unique keys in reservoir (lines 92–110). **No Oracle leakage.** |
| 7 | **Confidence Estimation** | `heavy_key_predictor.py` (lines 114–158); `HeavyKeyPredictor.scala` (lines 51–64) | **Complete** | Bounded `[0.0, 1.0]` score: `0.7 * min(1, est_freq / (2*threshold)) + 0.3 * min(1, res_count / expected)`. |
| 8 | **Fixed Salting** | `src/python/salting/salting_strategy.py` (99 lines) | **Complete** | Appends `_salt_<i>` for `i in [0, salt_factor)` on heavy keys only; `get_unsalt_keys()` supports dimension replication. |
| 9 | **Adaptive Salting Policy** | `src/python/salting/adaptive_salting.py` (337 lines) | **Complete** | Prediction-time-only `AdaptiveSaltingPolicy`: `skew_score` bypass gate, `min_confidence` pruning, `max_keys_to_salt` cap, proportional per-key salt factors `max(2, round(base * sqrt(ratio)))`. |
| 10 | **Per-Key Spark Salting Helpers** | `adaptive_salting.py` (lines 240–337) | **Complete** | `build_adaptive_salted_df()` and `build_adaptive_replicated_dim_df()` use Spark SQL `create_map` + `pmod` / `sequence` + `explode`. Non-heavy and `NULL` keys stay untouched/unreplicated. |
| 11 | **BPAG Approximation** | `src/python/bpag/bpag_partitioner.py` (199 lines) | **Partial (Approx.)** | Step-size sampling, HWK/LWK split, HWKP round-robin/least-loaded, LWKP CRC32 routing. Explicitly documented as an approximation (paywalled full text). |
| 12 | **PySpark GroupBy & Join Benchmarks** | `experiments/final_optimization/{standalone_full_benchmark.py,adaptive_benchmark.py}` | **Complete** | Evaluates `Default`, `BPAG`, `AQE`, `Predictor-Fixed`, `Predictor-Adaptive`, and `Oracle` on identical cached DataFrames on `spark://127.0.0.1:7077`. |
| 13 | **Scala Spark SQL Extension** | `src/scala/src/main/scala/com/bd06/spark/HeavyKeySketchExtension.scala` (152 lines) | **Partial (Observer + Placeholder UDF)** | `HeavyKeyOptimizerRule` (lines 44–56) only counts `Aggregate`/`Join` nodes and returns `plan` unmodified. `bd06_salt_key` (lines 67–80) returns `Murmur3Hash(children, 42)` — **not** actual salting! Comment line 76 cites UDF registration in `HeavyKeySketchProfiler`, which does not exist. `HeavyKeySketchProfiler.profileColumn()` (lines 109–150) IS real distributed executor-side sketching with single-hash CMS+HLL fusion (`h ^ 0x9e3779b9`). |
| 14 | **Scala TaskMetrics Listener** | `src/scala/src/main/scala/com/bd06/spark/StageMetricsCollector.scala` (65 lines) | **Complete (with caveat)** | Line 27 clamps `executorRunTime` via `math.max(1L, metrics.executorRunTime)`, creating floor artifacts on sub-ms tasks. |
| 15 | **Pure-JVM Scan Benchmark** | `src/scala/src/main/scala/com/bd06/spark/PureJvmScanBenchmark.scala` (173 lines) | **Complete (with caveat)** | Times baseline vs. fused-hash sketch scan with `System.nanoTime()`. Baseline runs before sketch scan inside each trial (potential cold-vs-warm OS page cache asymmetry on Parquet). |
| 16 | **Visualization & Reporting** | `experiments/final_optimization/*.png`, `build_optimization_docx.py`, `reports/final_submission/` | **Complete** | Charts, DOCX/PDF reports, and PPTX/PDF presentation exist. |

---

## 4. Dataset Inventory & Ground-Truth Audit

**Direct answers:**
1. **Did you use a real-world dataset?** **No.** No real-world production/web-log/transaction trace is used anywhere in the repository.
2. **Did you use synthetic datasets?** **Yes** — Zipf-distributed synthetic key streams and locally generated TPC-DS tables with synthetic Zipf skew injected on `ss_item_sk`.
3. **Were datasets downloaded or generated locally?** **Generated locally at runtime** via `ZipfKeyGenerator` (NumPy) and DuckDB's `tpcds` `dsdgen` extension (cached at `data/raw/duckdb_ext/v2.0.1/windows_amd64/tpcds.duckdb_extension`).

| Dataset Family | Script | Records (`N`) | Distinct (`C`) | Skew (`s`) | Schema / Keys | Ground-Truth Def. |
|---|---|---:|---:|---|---|---|
| **Tuning / Pilot (D2)** | `experiments/run_experiments.py`, `tune_sketches.py` | `100,000` | `10,000` (`C_cfg`) | `0.5, 1.0, 1.5, 2.0` | `key_0..key_9999` | **D2:** `α·N/C_cfg` (fixed configured `C`) |
| **Standalone / Adaptive (D1)** | `standalone_full_benchmark.py`, `adaptive_benchmark.py` | `200,000` (smoke: `10,000`) | `5,000` (smoke: `500`) | `0.5, 1.0, 1.5, 2.0` | Fact: `(_row_id, key, _bpag_part)`; Dim: `(dim_key, dim_val)` | **D1:** `α·N/C_obs` (observed `len(exact)`) |
| **Python Sub-5% Scan** | `python_sub5_benchmark.py` | `1,000,000` | `10,000` | `0.5, 1.0, 1.5, 2.0` | String keys | Exact `Counter` |
| **JVM 2M Parquet Scan** | `jvm_parquet_2m_benchmark.py` | `2,000,000` | `10,000` | `0.5, 1.0, 1.5, 2.0` | Temp Parquet file | Sketch output only |
| **Pareto Sweep** | `pareto_tradeoff.py` | `200,000` | `10,000` | `1.0` | String keys | Exact `Counter` |
| **AQE Skew-Join** | `aqe_skew_experiment.py` | `1,000,000` × `5,000` | `5,000` | `1.5, 2.0` | Fact + Dim DataFrames | Join row count (`1,000,000`) |
| **TPC-DS `SF=0.01`** | `rubric_remediation/tpcds_experiment.py` | `28,810` `store_sales` | `180` (`148` at `s=2.0`) | `0.5, 1.0, 1.5, 2.0` | `ss_item_sk` resampled with Zipf | Exact `Counter` (`C_obs`) |
| **TPC-DS `SF=0.1`** | `tpcds_scaled_experiment.py`, `standalone_full_benchmark.py` | `288,464` `store_sales` | `1,800` items, `10,000` customers | `0.5, 1.0, 1.5, 2.0` | `ss_item_sk` resampled with Zipf | Exact `Counter` (`C_obs`) |

### Critical Distinction: **D1 vs. D2 Ground Truth (Never Combine!)**
- **D2 (`experiments/run_experiments.py` line 41):** `threshold_true = alpha * (N / C_cfg)`. At high skew (`s=2.0`), rare tail keys are sampled infrequently and `C_obs << C_cfg`, so D2 defines many moderately rare keys as "heavy" that never enter the `k=1024` reservoir → **D2 default F1 drops to `0.3360`** (`tuning_test_selected.csv`, rows 11–13: `0.3333, 0.3415, 0.3333`).
- **D1 (`standalone_full_benchmark.py` line 139, `adaptive_benchmark.py`):** `threshold = alpha * (N / C_obs)`, which matches the predictor's own formula (`alpha * N / HLL_estimate`). At `s=2.0`, only `8` keys exceed threshold → **D1 F1 = `1.000`** (`remediation_adaptive_benchmark_results.csv`, rows 38–39, 43–44).

---

## 5. Experiment & Raw CSV Result Audit

1. **D2 Held-Out Test (`experiments/rubric_remediation/tuning_test_selected.csv`, `N=100,000, C_cfg=10,000`, seeds `200–202`, `test_default`):**
   - `s=0.5`: F1 mean = **`0.6546`** (`0.6437, 0.6265, 0.6936`)
   - `s=1.0`: F1 mean = **`0.7799`** (`0.7788, 0.7729, 0.7879`)
   - `s=1.5`: F1 mean = **`0.5519`** (`0.5664, 0.5424, 0.5470`)
   - `s=2.0`: F1 mean = **`0.3360`** (`0.3333, 0.3415, 0.3333`)
2. **D1 Standalone Remediation (`experiments/final_optimization/remediation_adaptive_benchmark_results.csv`, Spark `3.5.4`, `spark://127.0.0.1:7077`, `N=200,000`, `3` repeats, `44/44` `correctness=True`):**
   - `s=0.5` (bypassed, `skew_score=0.0804`): GroupBy Default `0.3658s` vs Adaptive `0.1732s`; Join Default `0.4686s` vs Adaptive `0.2865s`; F1 = `0.8791`. *(Caveat: Adaptive ran the same plan as Default — the `2×` GroupBy difference reflects runtime variance/warmth, not algorithmic speedup.)*
   - `s=1.0` (`20` keys, factors `2–8`): Join Default `0.2535s` (skew `3.05`), Fixed `0.2884s` (skew `1.97`, `3,401,206 B`), Adaptive `0.3270s` (skew `2.49`, `2,691,110 B`, **`-20.9%` shuffle vs Fixed**); F1 = `0.9340`.
   - `s=1.5` (`20` keys, factors `2–8`): Join Default `0.2127s` (skew `4.54`), Fixed `0.2533s` (skew `1.78`, `2,315,126 B`), Adaptive `0.2481s` (skew `2.14`, `2,000,096 B`, **`-13.6%` shuffle vs Fixed**); F1 = `1.0000`.
   - `s=2.0` (`8` keys, factors `2–8`, `key_0:8, key_1:4, key_2:3, key_3:2, key_4:2`): Join Default `0.1972s` (skew `7.19`), Fixed `0.2868s` (skew `2.05`, `1,387,484 B`), Adaptive `0.3109s` (skew `2.70`, `1,283,386 B`, **`-7.5%` shuffle vs Fixed**); F1 = `1.0000`.
   - **Honest verdict:** Neither Fixed nor Adaptive beats Default on **wall-clock runtime** at `N=200,000` for `s >= 1.0`. Sub-second stage times (~`0.11–0.25s`) cannot amortize replication and two-phase shuffle overhead.
3. **Pure-JVM 2M Parquet Scan (`jvm_parquet_2m_results.csv`):** Median overhead `2.33%` (`s=0.5`, stride 1), `15.95%` (`s=1.0`, stride 1), `6.07%` (`s=1.5`, stride 1), `12.83%` (`s=2.0`, stride 1); stride 4: `7.35%` (`s=0.5`), `9.89%` (`s=1.0`), `3.40%` (`s=1.5`), `1.84%` (`s=2.0`). Meets `<= 5%` in **3 of 8 cells**, not universally.
4. **Python 1M Scan (`python_sub5_results.csv`):** Default config stride 1 additive overhead vs parse loop is **`540.82%–671.16%`**; stride 64 is **`10.49%–12.45%`** (balanced config stride 64 reaches **`5.78%–6.72%`** with recall dropping to **`0.2239–0.3398`**).
5. **Pareto Study (`pareto_results.csv`, `N=200,000, s=1.0`):** Row 27 (`w=2048, d=3, p=10, k=1024`) **verifies** `P=0.9208, R=0.8455, F1=0.8815, memory_kb=107.0` (which the external cross-document audit could not check without `pareto_results.csv`).
6. **Invalid / Artifact Results Identified:**
   - `aqe_skew_results.csv` rows 6–7: `AQE-SkewJoin` records `518 B` and `645 B` total shuffle (`0.0278s / 0.0285s`) vs. `Default` `4.05 MB / 1.56 MB` — clearly a stage-reuse/measurement artifact; do NOT cite as a valid `11×` speedup.
   - `tpcds_sf01_results.csv`: `W1_GroupBy` and `W2_TwoWayJoin` share identical `max_load`, `imbalance`, and `load_cv` because `partition_and_measure` only hashes `ss_item_sk` in Python; profiling columns (`baseline_s`, `sketch_s`, `scan_overhead_pct`) are shared per skew level.
   - `remediation_adaptive_benchmark_results.csv` `s=0.5` bypass: `0.1732s` vs `0.3658s` on identical plans reflects runtime noise/cache warmth, not algorithmic improvement.

---

## 6. Testing & Reproducibility Status

- **Current audit shell:** `.venv\Scripts\python.exe` is no longer present at the project root and `py -3` reports `No installed Python found!`, so Python tests could **not** be re-executed inside this sandboxed session.
- **Recorded ScalaTest artifact on disk (`src/scala/target/surefire-reports/BD06-ScalaTest.txt`):** `Total number of tests run: 5`, `succeeded 5, failed 0, canceled 0, ignored 0, pending 0`, `All tests passed.` (`SketchesSpec`: 4 tests; `HeavyKeySparkExtensionSpec`: 1 test).
- **Recorded prior run at commit `6734be3`:** Windows `.venv` Python `100 passed, 3 skipped` (`TestSparkPerKeySalting` skipped due to Windows PySpark worker IPC crash) + WSL2 Spark `3.5.4` `3/3` live Spark DataFrame per-key salting assertions passed.
- **Version alignment:** `requirements.txt` pins `pyspark==3.5.4` matching `src/scala/pom.xml` (`spark.version=3.5.4`, `scala.version=2.12.18`, `maven.compiler.target=17`). Note that WSL `.venv-wsl` was previously found to have `pyspark 4.0.1` installed while `spark-submit` runs Spark `3.5.4`.

---

## 7. Base Paper Alignment (Yang et al., 2023 — BPAG)

- **Paper:** Yang et al. (2023), *A Real-Time Partition Generation Mechanism for Data Skew Mitigation in Spark Computing Environment*, *Journal of Grid Computing*, Vol. 21, Article 62, DOI: `10.1007/s10723-023-09700-y`.
- **Implemented from public abstract/metadata (Approximation):** Step-size sampling, HWK/LWK mean-threshold split, HWKP round-robin/least-loaded dispersal, LWKP CRC32 routing (`src/python/bpag/bpag_partitioner.py`).
- **Not implemented / unavailable (paywall + Spark architecture):** Exact internal constants, adaptive monitoring granularity feedback loop, cluster-resource-aware weighting, and Spark `2.4.8` `ShuffleManager` hooks.
- **Actual research contribution:** Empirical evaluation of **pre-shuffle streaming sketches (CMS + HLL + Algorithm-L Reservoir)** paired with **prediction-time adaptive per-key salting** on Spark `3.5.4`, honestly quantifying the accuracy (`D1` vs `D2`), scan-overhead (Python vs JVM), and small-N replication-vs-straggler runtime trade-offs.

---

## 8. Documentation Inconsistencies & Remaining Work

1. **Broken relative links in `docs/REPORT_INDEX.md`** due to moving root-level reports/ZIPs into `reports/` and `submission/ZIP_Archives/` after commit `6734be3`.
2. **Stale docstring in `src/python/sketches/reservoir_sampler.py` (line 1):** says `(Algorithm R)` instead of `Algorithm L`.
3. **Misleading comment/placeholder in `HeavyKeySketchExtension.scala` (lines 67–80):** `bd06_salt_key` returns `Murmur3Hash(children, 42)` and references a nonexistent UDF registration in `HeavyKeySketchProfiler`.
4. **Unfilled template:** `docs/base_paper_notes.md` is still an empty template.
5. **Unused config file:** `experiments/configs/default_config.yaml` lists `N=10,000,000, C=100,000` and is not loaded by the benchmark scripts.
6. **Duplicate archive copy:** `research/Source_Packs/Research_Paper_Source_Pack_v2/` duplicates the entire repo tree inside the workspace.
7. **Missing `.venv`:** Re-create or document the exact Python virtual environment path before handing off for live demo.

---

## 9. Final Submission Readiness Assessment

- **What is complete and solid:** Complete Python sketch/predictor/BPAG/adaptive-salting codebase, Scala `3.5.4` sketch & extension JAR, `100+` unit tests (recorded), live Spark `3.5.4` Standalone cluster evidence (`2` workers, `4` worker JVMs), TPC-DS `SF=0.1` evaluation, cross-document consistency audit, final DOCX/PDF report, and final PPTX/PDF deck.
- **Honest readiness verdict:** **Ready for academic submission and viva defense** provided the team:
  1. Uses `reports/final_submission/01_Report/BD06_Heavy_Key_Prediction_Final_Report_FINAL.pdf` and `02_Presentation/Amrita_Heavy_Key_Prediction_Project_Presentation_FINAL.pptx` as the final deliverables (and fills any remaining faculty/guide/signature front-matter placeholders).
  2. Never mixes **D1** and **D2** F1 numbers, never claims BPAG is a faithful full reproduction, and clearly explains the **small-N replication vs. straggler trade-off** and the **observer-only Scala Catalyst rule**.
