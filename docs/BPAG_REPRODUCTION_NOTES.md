# BPAG Reproduction Notes & Original Rubric Gap Mapping

## 1. Base Paper Verification

- **Title:** *A Real-Time Partition Generation Mechanism for Data Skew Mitigation in Spark Computing Environment*
- **Authors:** Li Yang, Xiong Xiao, Xuedong Zhang, Zhechang Hu, Zhuo Tang
- **Journal / Venue:** *Journal of Grid Computing*, Springer, October 2023
- **DOI:** `https://doi.org/10.1007/s10723-023-09700-y`
- **Target Platform in Paper:** Apache Spark 2.4.8
- **Access Limitation:** Only the public abstract, bibliographic metadata, and public index summaries (DBLP / ResearchGate / Springer metadata) are accessible without a paid Springer institutional subscription. Exact internal equations, constant thresholds, and full pseudocode from the body of the Springer PDF are **not accessible**.
- **Reproduction Honesty Statement:** Therefore, the BPAG implementation in `src/python/bpag/` is **explicitly labeled as a documented approximation** reconstructed from the verified architectural mechanisms in the public summary (Step-Size Sampling + High-Weight Key Partitioning [HWKP] + Low-Weight Key Partitioning [LWKP] + weighted round-robin / greedy bucket balancing), **not** an exact line-by-line reproduction of the private paper pseudocode.

## 2. Verified Mechanisms from Public Sources

| Mechanism | Verified Purpose from Public Paper Summary | Approximation Implemented in `src/python/bpag/` |
|---|---|---|
| **Step-Size Sampling** | Predict intermediate key distribution before shuffle using bounded-step sampling | Deterministic stride/step-size sampling (`step = max(1, N // sample_budget)`) with exact sample frequency counting |
| **Weight Differentiation** | Separate skewed high-weight keys from uniform low-weight keys | Threshold classification (`sample_freq >= weight_threshold * mean_sample_freq`) into High-Weight Keys (HWK) and Low-Weight Keys (LWK) |
| **HWKP (High-Weight Key Partitioning)** | Disperse high-weight keys across multiple partitions / weighted round-robin to avoid stragglers | Round-robin / least-loaded bucket splitting of HWK records across $P$ partitions |
| **LWKP (Low-Weight Key Partitioning)** | Route low-weight keys efficiently into balanced partitions | Deterministic hash-to-partition assignment (`hash(key) % P`) or least-loaded bin assignment |
| **Adaptive Computational Granularity** | Adjust partition allocation based on sampled key weights | Configurable `num_partitions`, `sample_step`, and `hwk_threshold_ratio` |

---

## 3. Original Rubric Requirement Mapping

| # | Original Requirement | Existing State (on `master` `f9e08a1`) | Missing / Gap | Planned / Implemented Remediation | Evidence Needed | Status |
|---|---|---|---|---|---|---|
| 1 | **Base paper verification & BPAG reproduction** | Only blank `docs/base_paper_notes.md` template | No verified paper notes, no BPAG implementation or baseline | `docs/BPAG_REPRODUCTION_NOTES.md`, `src/python/bpag/bpag_partitioner.py`, unit tests, Spark & Python comparison | Code, unit tests, CSVs, honest approximation disclosure | **Completed (Approx.)** |
| 2 | **Scala Spark SQL extension** | `src/scala/` directory was empty | No Scala code, no Maven/sbt build, no Spark SQL extension | Scala 2.12 + Spark 3.5.4 Maven project in `src/scala/` (`SparkSessionExtensions`, `HeavyKeyOptimizerRule`, `HeavyKeySketchProfiler`, `StageMetricsCollector`) | `pom.xml`, Scala source, `mvn test` pass log (5/5), JAR | **Completed** |
| 3 | **Tune sketch size vs. accuracy** | Fixed defaults (`w=4096, d=5, p=12, k=1024`) | No parameter sweep over CMS width/depth, HLL precision, reservoir size, threshold $\alpha$ | Reproducible sweep script in `experiments/rubric_remediation/tune_sketches.py` across $s \in \{0.5, 1.0, 1.5, 2.0\}$ with held-out validation/test separation | Raw + summary CSVs, accuracy-vs-memory & overhead plots | **Completed** |
| 4 | **TPC-DS dataset with Zipf skew** | Synthetic `ZipfKeyGenerator` only | No TPC-DS schema/data generation or multi-way join workload | DuckDB `dsdgen(sf=0.01)` (`store_sales`, `item`, `customer`) with controlled Zipf skew on `ss_item_sk` | `tpcds_experiment.py`, CSVs, comparison plots | **Completed** |
| 5 | **Spark 3.5 standalone environment** | Spark 4.0.1 in WSL `local[*]` mode | No Spark 3.5.x verification | Installed Apache Spark 3.5.4 in WSL (`~/tools/spark-3.5.4-bin-hadoop3`) and executed benchmarks in `local[*]` mode | Spark 3.5.4 version log & benchmark CSVs (local mode) | **Completed (Local Mode)** |
| 6 | **All 4 Baselines (Default, AQE, BPAG, Predictor + Oracle)** | Baseline, Oracle, Predictor only (AQE disabled, no BPAG) | Missing Spark AQE (`skewJoin`) and BPAG in unified benchmark | Unified Python + Spark 3.5.4 benchmarks comparing Default, AQE, BPAG approximation, Predictor, and Oracle | `baseline_comparison_results.csv`, `spark35_*.csv`, plots | **Completed** |
| 7 | **Required Metrics (Precision/Recall/Top-k, <5% Scan Overhead, Stage Time, Max/Median Task Ratio, Shuffle Bytes)** | Precision/Recall/F1, Python scan overhead, total runtime, partition max load | Missing stage time, max/median task-time ratio, shuffle bytes, JVM scan overhead | `StageMetricsCollector` (`SparkListener`) + `HeavyKeySketchProfiler` JVM scan timing + honest `<5%` evaluation | Listener metrics CSVs, JVM scan overhead CSV | **Completed** |
| 8 | **Group-by & Join Salting Correctness** | Group-by salting in Spark; join `get_unsalt_keys` in Python only | Join salting not tested/benchmarked in Spark; FP/FN & over-salting analysis missing | Group-by & Equi-Join salting in Python and Spark 3.5.4 with right-side replication, exact equality checks, FP/FN impact | `join_salting_correctness.csv`, `fp_fn_impact_analysis.csv` | **Completed** |
| 9 | **Remediation Report & Updated Submission Package** | `Heavy_Key_Prediction_Final_Report.md/.docx` on `master` | Remediation report, updated README, and complete submission ZIP | `Heavy_Key_Prediction_Rubric_Remediation_Report.md/.docx`, updated `README.md`, `Heavy_Key_Prediction_Rubric_Complete_Submission.zip` | Verified files, clean `rubric-gap-remediation` git commits | **Completed** |

