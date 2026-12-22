# BD-06: Sketch-Based Heavy-Key Prediction Before the Shuffle

An Apache Spark 3.5.4 research engineering project that predicts skewed ("heavy") join and `GROUP BY` keys *during the scan stage*—before any shuffle exchange—using sub-megabyte streaming sketches, paired with fixed and adaptive per-key proportional salting. Evaluated across synthetic Zipf streams, DuckDB TPC-DS (`SF=0.01`, `SF=0.1`), and the full **4,366,094-row** NYC Yellow Taxi October 2026 dataset.

- **Course:** 22AIE312 Big Data Analytics — Amrita Vishwa Vidyapeetham, Chennai
- **Team:** Sumanth Mannam (`CH.SC.U4AIE24044`), Sirasala Kaushik (`CH.SC.U4AIE24070`)
- **Base Paper:** Yang et al., *"A Real-Time Partition Generation Mechanism for Data Skew Mitigation in Spark Computing Environment (BPAG),"* *Journal of Grid Computing*, vol. 21, article 62, 2023 ([DOI: 10.1007/s10723-023-09700-y](https://doi.org/10.1007/s10723-023-09700-y)).

---

## Key Reports & Deliverables

- **[Review 1 Final Report (PDF)](submission/BD06_Review_1_Final_Report.pdf)** — Complete 17-page formatted academic report
- **[Review 1 Final Report (DOCX)](submission/BD06_Review_1_Final_Report.docx)** — Editable Word source with live TOC and figures
- **[Final NYC Taxi Spark 3.5.4 Benchmark Report](reports/NYC_TAXI_SPARK_FINAL_BENCHMARK_REPORT.md)** — 7-repeat, 8-core standalone benchmark with per-stage metrics and outlier forensics
- **[GitHub Release & Final Submission Audit](reports/BD06_GITHUB_AND_FINAL_SUBMISSION_AUDIT.md)** — Verified repository state, exclusions, checksums, and test summary
- **[Documentation & Historical Report Index](docs/REPORT_INDEX.md)** · **[100-Question Viva Guide](docs/BD06_VIVA_PREPARATION.md)** · **[BPAG Fidelity Audit](docs/BPAG_FIDELITY_AUDIT.md)** · **[Reproducibility Guide](docs/REPRODUCIBILITY_GUIDE.md)**

---

## Problem Statement & Motivation

In Apache Spark, wide transformations (`groupBy`, `join`) hash-partition records by key across reducers. Under skewed key distributions, a small subset of hot keys concentrates disproportionate volume onto a few partitions, producing straggler tasks that delay the entire stage.

- **Reactive mitigation** (Spark Adaptive Query Execution skew-join) splits skewed partitions only *after* shuffle files are written.
- **BPAG** (Yang et al., 2023) targets Spark 2.4.8 dynamic partition generation via sampled key weights.
- **BD-06** investigates whether compact, mergeable streaming sketches (`~222 KiB` nominal) can identify heavy keys *before the shuffle* with bounded memory, zero ground-truth leakage, and exact query equivalence in Apache Spark `3.5.4`—and quantifies honestly when proactive salting helps versus when shuffle overhead outweighs reducer balance gains.

---

## Key Technical Contributions

1. **Dual Python & Scala/JVM Streaming Sketch Pipeline:** Implemented Count-Min Sketch (CMS), HyperLogLog (HLL), and Vitter's Algorithm-L Reservoir Sampling in both Python (`src/python/`) and a compiled Spark `3.5.4` SQL extension JAR (`src/scala/`).
2. **Deterministic Cross-Process Hashing:** Replaced Python's process-randomized `hash()` fallback with deterministic `hashlib.blake2b` when `mmh3` is unavailable, guaranteeing identical sketch states across separate `PYTHONHASHSEED` processes.
3. **Leakage-Free Heavy-Key Predictor & Confidence Scoring:** Identifies heavy keys solely from scan-time sketch state (`f_hat(k) >= α · (N / C_hat)`) with a bounded confidence score in `[0, 1]`. No ground-truth or Oracle counts enter prediction or salting decisions.
4. **Adaptive Per-Key Proportional Salting:** Compiles prediction-time per-key salt factors (`[2..8]`) into Spark SQL `create_map` expressions with low-skew bypass, confidence pruning, top-20 key capping, exact two-phase `GroupBy`, and replicated-dimension `SortMergeJoin`.
5. **Per-Stage Spark `TaskMetrics` Collector (`v2`):** Fixed `StageMetricsCollector.scala` to track task durations, shuffle read/write bytes, and executor distributions *per `stageId`*, eliminating cross-stage pooling artifacts (`11.82×–18.13×` pooled vs. `1.098×–1.331×` true primary-stage skew).
6. **Real-World + Synthetic + TPC-DS Empirical Evaluation:** Benchmarked across Zipf streams, DuckDB TPC-DS (`SF=0.01`, `SF=0.1`), and the full **4,366,094-row** NYC Yellow Taxi October 2026 dataset with full correctness checks (`12/12` exact equivalence on Spark NYC Taxi) and honest reporting of trade-offs and outliers.

---

## System Architecture

```mermaid
flowchart TD
    A["Input Stream / Cached Spark DataFrame"] --> B["Pre-Shuffle Scan Stage (Observation Split Only)"]
    B --> C["Count-Min Sketch (CMS): w=4096, d=5, 160 KiB"]
    B --> D["HyperLogLog (HLL): p=12, m=4096, 4 KiB"]
    B --> E["Reservoir Sampler (Algo L): k=1024, ~58 KiB"]
    C --> F["HeavyKeyPredictor: f_hat(k) >= alpha * (N / C_hat)"]
    D --> F
    E --> F
    F --> G["Confidence Score: 0.7 * freq_ratio + 0.3 * res_ratio"]
    G --> H{"Salting Strategy"}
    H -->|"Default"| I["Standard Hash Partitioning"]
    H -->|"Fixed Salting"| J["Uniform Salt Factor S = 8 on Predicted Keys"]
    H -->|"Adaptive Salting"| K["Low-Skew Bypass + Top-20 Cap + Per-Key Factors [2..8]"]
    I --> L["Apache Spark 3.5.4 Execution (GroupBy / SortMergeJoin)"]
    J --> L
    K --> L
    L --> M["StageMetricsCollector v2 (Per-Stage TaskMetrics) & Correctness Checks"]
```

*Component status note:* The Python/Scala sketches, predictor, adaptive DataFrame salting helpers, `HeavyKeySketchProfiler`, `PureJvmScanBenchmark`, and `StageMetricsCollector v2` are fully implemented and tested. `HeavyKeyOptimizerRule` is **observer-only** (counts `Aggregate`/`Join` operators without rewriting plans), `bd06_salt_key` is a **placeholder** hash UDF, and `BPAGPartitioner` is a **partial approximation** (see [Limitations](#limitations--future-work)).

---

## Algorithms & Core Modules

| Component | Source Files | Core Mechanism |
|---|---|---|
| **Count-Min Sketch (CMS)** | `src/python/sketches/count_min_sketch.py`, `src/scala/.../CountMinSketch.scala` | `d × w` counter array (default `w=4096, d=5`, `163,840 B` nominal) with Kirsch–Mitzenmacher double hashing (`mmh3` or deterministic `blake2b` fallback in Python; flat `Array[Long]` + SplitMix32 fused with HLL in Scala). Zero underestimation guarantee. |
| **HyperLogLog (HLL)** | `src/python/sketches/hyperloglog.py`, `src/scala/.../HyperLogLog.scala` | `m = 2^p` byte registers (default `p=12`, `m=4,096`, `4,096 B` nominal, theoretical SE `≈ 1.04 / √m ≈ 1.63%`) using `int.bit_length()` rank computation, small-range linear counting, and 32-bit large-range correction. |
| **Reservoir Sampling (Algorithm L)** | `src/python/sketches/reservoir_sampler.py`, `src/scala/.../ReservoirSampler.scala` | Vitter's Algorithm L (`k=1,024` default, `~59,392 B` estimated) using geometric skip gaps to cut RNG calls from `O(N)` to `O(k log(N/k))` while supplying uniform candidate keys for CMS querying. |
| **Heavy-Key Predictor** | `src/python/predictor/heavy_key_predictor.py`, `src/scala/.../HeavyKeyPredictor.scala` | Computes `threshold = α · (CMS.total_count / max(1, HLL.estimate()))` (`α = 5.0`), retains sampled keys with `f_hat(k) >= threshold`, and scores confidence as `round(0.7 · freq_ratio + 0.3 · res_ratio, 4)`. |
| **Fixed & Adaptive Salting** | `src/python/salting/salting_strategy.py`, `src/python/salting/adaptive_salting.py` | Fixed applies `S = 8` to predicted keys. Adaptive bypasses when `skew_score < 0.15`, prunes keys with `confidence < 0.40`, caps at `max_keys_to_salt = 20`, and assigns `factor(k) = max(2, round(8 · √(f_hat(k) / f_max)))` compiled into Spark SQL `create_map` expressions for exact two-phase `GroupBy` and replicated-dimension `Join`. |
| **BPAG Baseline (Approximation)** | `src/python/bpag/bpag_partitioner.py` | Partial approximation of Yang et al. (2023) built from public abstract/metadata (`step-size sampling`, `HWK/LWK` split, round-robin `HWKP`, `crc32` `LWKP`); **not** a faithful full-paper reproduction because the Springer PDF is paywalled. |

Nominal default sketch footprint (`w=4096, d=5, p=12, k=1024`): **`227,328 bytes` (`222.0 KiB`)**.

---

## Datasets

| Dataset | Source / Link | Scale & Keys | Status in Repo |
|---|---|---|---|
| **NYC Yellow Taxi (Oct 2026)** | [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | **4,366,094** trip records (`75,037,842 B` Parquet), `265` taxi zones (`12,331 B` CSV); keys: `PULocationID` (`Gini=0.8221`, top-1 `4.65%`), `DOLocationID` (`Gini=0.7760`, top-1 `4.18%`), `260` valid distinct zones, `0` nulls. | Lookup CSV tracked (`data/real_world/nyc_taxi/taxi_zone_lookup.csv`); Parquet gitignored (`71.56 MiB`) — download manually to re-run Spark benchmarks. |
| **Synthetic Zipf Workloads** | Generated via `src/python/data_gen/zipf_generator.py` | `N = 100K–2M`, `C = 5K–10K`, Zipf skew `s ∈ {0.5, 1.0, 1.5, 2.0}`. | Reproducible deterministically via fixed seeds. |
| **TPC-DS (Small Scale)** | [TPC-DS](https://www.tpc.org/tpcds/) via [DuckDB `dsdgen`](https://duckdb.org/docs/extensions/tpcds) | `SF=0.01` (`28,810` `store_sales` rows) and `SF=0.1` (`288,464` `store_sales` rows) with controlled Zipf skew injected on `ss_item_sk`. | Results CSVs tracked; not a full `SF >= 1` or multi-node TPC-DS suite. |

---

## Leakage-Free Experimental Methodology

- **Strict Observation / Evaluation Split (NYC Taxi):** `experiments/real_world/nyc_taxi_experiment.py --split-mode hash` assigns each row deterministically via seeded `blake2b` hashing (`seed=42`) to either the **observation split** (`~20%`: `873,915` rows) or the **disjoint evaluation split** (`~80%`: `3,492,179` rows). Sketches, heavy-key predictions, and adaptive salt factors consume *only* the observation split; evaluation ground truth is used strictly post-hoc for Precision, Recall, F1, Top-10 Jaccard, and HLL relative error.
- **Exact Logical Equivalence:** All Spark benchmarks run identical cached inputs and verify full output equivalence—exact per-key count dictionaries for `GroupBy`, and exact row counts (`4,366,094`) and revenue sums (`$139,525,934.07`) for `Join`.
- **Execution & Timing Discipline:**
  - Final NYC Taxi Spark benchmark: `spark://127.0.0.1:7077` (WSL2 Standalone, `2` workers, `8` active cores, `1` warm-up + `7` timed repeats, `AQE=false`, `autoBroadcastJoinThreshold=-1`, Spark event log recorded).
  - Pure-JVM `2M`-row Parquet scan benchmark: timed strictly inside the JVM via `System.nanoTime()` (`2` warm-up + `7` trials, zero Py4J inside timed loops).
  - Scan overhead formula: `((prediction_time - baseline_time) / baseline_time) × 100%`. All unrounded deltas, negative values, and outliers are retained.

---

## Verified Numerical Results

### 1. Real-World NYC Yellow Taxi Sketch Prediction (`~20%` Deterministic Hash Split)

Source: [`results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json`](results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json) (`4,366,094` total rows; `blake2b` deterministic fallback; `α = 5.0`; `227,328 B` nominal memory).

| Key Column | Obs / Eval Rows | True / Pred Heavy Keys | Precision | Recall | **F1** | **Top-10 Jaccard** | HLL Est. (True `260`) | **HLL Rel. Error** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `PULocationID` | 873,915 / 3,492,179 | 22 / 19 | `1.0000` | `0.8636` | **`0.9268`** | **`1.0000`** | `252.63` | **`2.83%`** |
| `DOLocationID` | 873,915 / 3,492,179 | 18 / 19 | `0.9474` | `1.0000` | **`0.9730`** | **`1.0000`** | `261.15` | **`0.44%`** |

### 2. Final Apache Spark 3.5.4 Standalone Benchmark — NYC Yellow Taxi (`n = 7`, `8` Cores)

Source: [`results/real_world/nyc_taxi_spark_final/spark_final_results.csv`](results/real_world/nyc_taxi_spark_final/spark_final_results.csv) (`app-20261222103028-0000`, `12/12` exact correctness verified, `0/280` incomplete stages).

| Key | Workload | Strategy | Mean ± Std (s) | Median (s) | Primary-Stage Ratio (Mean) | One-Way Shuffle Write (B) | Partition Imb. (CV) | Exact Match |
|---|---|---|---:|---:|---:|---:|---:|:---:|
| `PU` | GroupBy | Default | `0.2153 ± 0.0249` | **`0.2057`** | `1.4282` | `34,247` | `1.7627` (`0.4349`) | Yes |
| `PU` | GroupBy | Fixed (`S=8`) | `0.4092 ± 0.0464` | `0.3872` | `1.3306` | `82,339` | `1.2701` (`0.2103`) | Yes |
| `PU` | GroupBy | Adaptive (`5–8`) | `0.3585 ± 0.0370` | `0.3491` | `1.1130` | `76,937` | `1.3495` (`0.2290`) | Yes |
| `PU` | Join | Default | `0.9645 ± 0.0939` | **`0.9974`** | `1.7072` | `40,091,847` | `1.7627` (`0.4349`) | Yes |
| `PU` | Join | Fixed (`S=8`)* | `3.5318 ± 5.6132` | `1.4695` | `1.2488` | `51,450,456` | `1.2701` (`0.2103`) | Yes |
| `PU` | Join | Adaptive (`5–8`) | `1.2302 ± 0.1274` | `1.1925` | `1.3586` | `50,665,878` | `1.3495` (`0.2290`) | Yes |
| `DO` | GroupBy | Default | `0.1500 ± 0.0098` | **`0.1488`** | `1.3676` | `35,017` | `1.8214` (`0.4406`) | Yes |
| `DO` | GroupBy | Fixed (`S=8`) | `0.3116 ± 0.0294` | `0.3046` | `1.1319` | `82,716` | `1.2093` (`0.1780`) | Yes |
| `DO` | GroupBy | Adaptive (`5–8`) | `0.3117 ± 0.0243` | `0.3049` | `1.0980` | `76,814` | `1.2014` (`0.1810`) | Yes |
| `DO` | Join | Default | `0.8523 ± 0.0589` | **`0.8424`** | `1.9552` | `41,301,315` | `1.8214` (`0.4406`) | Yes |
| `DO` | Join | Fixed (`S=8`) | `1.0449 ± 0.1258` | `1.0186` | `1.1779` | `52,112,055` | `1.2093` (`0.1780`) | Yes |
| `DO` | Join | Adaptive (`5–8`) | `1.0751 ± 0.1658` | `1.0425` | `1.1758` | `51,475,090` | `1.2014` (`0.1810`) | Yes |

*\*Outlier retained:* `PU Join Fixed_Salting` repetition 3 took **`16.2571 s`** due to a transient WSL2 shuffle-write I/O stall (`Stage 200, Task 978`: `14,918.7 ms` `shuffleWriteTime`, `35 ms` GC). Excluding rep 3 as a sensitivity check (`n=6`) yields `1.4109 ± 0.1606 s` (median `1.3887 s`).

### 3. Scan Overhead: Pure-JVM (`N=2M` Parquet) vs. Python (`N=1M`)

Source: [`experiments/final_optimization/jvm_parquet_2m_results.csv`](experiments/final_optimization/jvm_parquet_2m_results.csv) (`227,328 B` sketch) and [`python_sub5_results.csv`](experiments/final_optimization/python_sub5_results.csv).

| Skew (`s`) | Stride | Baseline Med (ms) | Sketch Med (ms) | JVM Median Overhead | JVM Mean Overhead | `<5%` Target |
|---:|---:|---:|---:|---:|---:|---|
| 0.5 | 1 (Full) | 235.47 | 240.96 | **2.33%** | 3.09% | Met |
| 1.0 | 1 (Full) | 154.62 | 171.79 | 15.95% | 14.42% | Not met |
| 1.5 | 1 (Full) | 134.26 | 143.55 | 6.07% | 5.71% | Not met |
| 2.0 | 1 (Full) | 134.60 | 156.93 | 12.83% | 10.85% | Not met |
| 0.5 | 4 | 159.35 | 171.66 | 7.35% | 7.35% | Not met |
| 1.0 | 4 | 143.84 | 160.78 | 9.89% | 8.78% | Not met |
| 1.5 | 4 | 133.10 | 137.87 | **3.40%** | -0.76% | Met |
| 2.0 | 4 | 130.44 | 135.48 | **1.84%** | 7.57% | Met |

- **Interpreted Python did not meet `<5%`:** Full-stream `balanced` (`78.0 KiB`) incurred `290.36%–370.81%` additive overhead vs. CSV parsing (`591.26%–941.33%` vs. `dict.get()`). At `stride=64`, lowest additive overhead reached `5.78%–6.72%` vs. CSV parsing (`13.71%–18.56%` vs. `dict.get()`), but **Recall dropped to `0.2239–0.3398`** (`F1 = 0.3659–0.5000`).

### 4. Supporting Experiments (Pareto, AQE, TPC-DS `SF=0.1`, Synthetic Adaptive Salting)

- **Pareto Sweep (`60` configs, `N=200K`, `s=1.0`):** Best balanced config `w=2048, d=3, p=10, k=1024` achieved `Precision=0.9208`, `Recall=0.8455`, `F1=0.8815` at `107.0 KiB` (`experiments/final_optimization/pareto_results.csv`).
- **AQE Diagnostic (separate from scan benchmark):** On `N=1M × 5K` joins (`experiments/final_optimization/aqe_skew_results.csv`), Spark `3.5.4` AQE skew splitting **activated at `s=2.0`** (`aqe_skew_active=True`) and **did not activate at `s=1.5`** (`False`). Note rows 6–7 exhibit a stage-reuse artifact (`518–645 B` shuffle).
- **TPC-DS `SF=0.1` (`288,464` rows):** `F1 = 1.000` across `s=0.5–2.0`; at `s=2.0`, W1/W2 partition imbalance dropped from `5.5942` (Default) to `2.2149` (Predictor-Salted) and load CV from `1.9391` to `0.7027` (`tpcds_sf01_results.csv`).
- **Synthetic Adaptive Salting (`N=200K`, Standalone `spark://127.0.0.1:7077`):** At `s=0.5` (`skew_score=0.0804`), low-skew bypass skipped salting (`0.1732 s` GroupBy, `0.2865 s` Join). At `s=1.0–2.0`, proportional per-key factors cut Join shuffle bytes by `7.5%–20.9%` vs. fixed-`8` salting and reduced `s=2.0` Join task skew from `7.19` (Default) / `5.67` (AQE) to `2.70` (`remediation_adaptive_benchmark_results.csv`).

---

## Results & Runtime Trade-offs

Salting **reliably improves balance** on NYC Yellow Taxi—cutting partition imbalance by **`23.44%–34.04%`** and primary reducer-stage skew by **`6.84%–39.86%`**—yet **Default Spark was faster on median wall-clock time across all four NYC Taxi workloads** (`+19.56%` to `+47.33%` slower on Join; `+69.76%` to `+104.86%` slower on GroupBy):

1. **Fact-side string bloat dominates Join shuffle:** Direct `TaskMetrics` attribution proves **`99.98%`** of Join's `+10.17–11.36 MB` extra one-way write bytes (`+24.63%` to `+28.33%`) comes from appending `_salt_i` to `48.70%–54.68%` of the `4.36M` fact rows—not from replicating the `265`-row dimension table (`+1.98–2.38 KB`, `0.02%`).
2. **Mapper-side partial aggregation favors Default GroupBy:** Default collapses GroupBy writes to `34.2–35.0 KB` (`≤ 8 × 260` tuples), whereas salting expands partial keys (`359–393` vs. `260`) and adds a second shuffle stage (`76.8–82.7 KB`, `+119.36%` to `+140.43%`).
3. **Adaptive vs. Fixed salting:** Proportional per-key factors consistently reduced shuffle writes vs. fixed-`8` on every NYC Taxi workload (`-1.22%` to `-1.52%` Join; `-6.56%` to `-7.14%` GroupBy) and improved `PULocationID` median wall time (`-9.84%` GroupBy, `-18.85%` Join).

**Takeaway:** We make **no claim of universal speedup**. Proactive salting pays off only when heavy-key straggler savings outweigh extra shuffle serialization and stage overhead—especially on larger, more severely skewed workloads.

---

## Technology Stack

- **Python:** `3.12` / `3.13` (`numpy`, `pandas`, `pyarrow`, `matplotlib`, `pyyaml`, `pytest`, optional `mmh3`, `pyspark==3.5.4`)
- **JVM / Distributed Engine:** Apache Spark `3.5.4` Standalone, Scala `2.12.18`, OpenJDK `17`, Apache Maven `3.9.9`, ScalaTest
- **Data Generation & Analysis:** DuckDB `dsdgen` TPC-DS extension, NYC TLC Parquet dataset
- **Environment Split:** Windows runs pure-Python tests, sketches, Pareto/TPC-DS experiments, and DOCX/PDF generation; WSL2 Ubuntu (`.venv-wsl` + `spark-submit` `3.5.4`) runs Spark Standalone and Scala/JVM builds.

---

## Installation & Reproducibility

```bash
# 1. Clone the repository (verified release commit fe40a83)
git clone -b final-performance-optimization https://github.com/Kaushik613/BD06_HeavyKey_Prediction.git
cd BD06_HeavyKey_Prediction
git checkout fe40a831084bf5b30b4a849589c5086e7d939f13

# 2. Install Python dependencies (use a virtual environment)
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\python.exe -m pip install -r requirements.txt
# Linux / WSL2:       source .venv/bin/activate && pip install -r requirements.txt
```

### Running Tests

| Suite | Environment | Command | Verified Result |
|---|---|---|---|
| **Python Regression** | Windows Python `3.12.10` | `pytest tests/ -q --tb=short` | **`109 passed, 3 skipped, 0 failed`** (`2.52s`; 3 Spark IPC tests skipped on Windows) |
| **Scala Maven / ScalaTest** | WSL2 Ubuntu, OpenJDK `17`, Spark `3.5.4` | `mvn -f src/scala/pom.xml test package -B` | **`8 run, 8 succeeded, 0 failed`** (`4` suites, `BUILD SUCCESS`) |

### Reproducing NYC Taxi & Spark Benchmarks

1. Download `yellow_tripdata_2026-10.parquet` (`75,037,842 B`) from [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) and place it at `data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet` (`taxi_zone_lookup.csv` is already included).
2. Run the deterministic hash-split sketch experiment:
   ```bash
   python experiments/real_world/nyc_taxi_experiment.py --split-mode hash --seed 42
   ```
3. Run the 7-repeat, 8-core Spark `3.5.4` Standalone benchmark inside WSL2 Ubuntu:
   ```bash
   bash experiments/real_world/run_nyc_taxi_spark_final.sh
   ```
4. For synthetic, Pareto, Pure-JVM `2M` Parquet, and TPC-DS commands, see [docs/REPRODUCIBILITY_GUIDE.md](docs/REPRODUCIBILITY_GUIDE.md).

---

## Repository Structure

```text
BD06_HeavyKey_Prediction/
├── README.md                  # Project landing page
├── .gitignore                 # Excludes large datasets, event logs, venvs, caches
├── requirements.txt           # Pinned Python dependencies (pyspark==3.5.4)
├── src/
│   ├── python/                # Sketches (CMS, HLL, Algo L), predictor, fixed/adaptive salting, BPAG approx.
│   └── scala/                 # Spark 3.5.4 SQL extension, StageMetricsCollector v2, PureJvmScanBenchmark, ScalaTests
├── tests/                     # 13 Python test modules (109 passing, 3 Spark IPC skipped on Windows)
├── data/
│   └── real_world/nyc_taxi/   # Tracked taxi_zone_lookup.csv (Oct 2026 Parquet excluded via .gitignore)
├── docs/                      # Architecture, methodology, BPAG/rubric audits, viva guides, report index
├── experiments/
│   ├── final_optimization/    # Pareto, Python/JVM scan overhead, AQE, TPC-DS SF=0.1, Standalone adaptive runs
│   ├── real_world/            # NYC Taxi sketch & Spark 3.5.4 benchmark scripts
│   ├── rubric_remediation/    # Phase 2 tuning, TPC-DS SF=0.01, join correctness
│   └── scripts/               # Early Phase 1 Spark pilot scripts
├── results/
│   ├── pilot_figures/         # Phase 1 Python pilot PNG plots (consolidated from root outputs/)
│   └── real_world/            # Preserved NYC Taxi stride/hash prediction & Spark 3.5.4 results (CSVs/JSONs/evidence)
├── reports/
│   ├── audits/                # Consolidated pytest audit evidence
│   ├── Final_Report/          # Historical Phase 1 report archive
│   ├── Rubric_Reports/        # Historical Phase 2 report archive
│   ├── Optimization_Reports/  # Optimization phase report archive
│   ├── final_submission/      # Cross-doc audit, deck, and prior final report package
│   └── *.md                   # NYC Taxi validation, methodology, Spark audits & final benchmark report
└── submission/
    ├── BD06_Review_1_Final_Report.pdf   # Current 17-page Review 1 PDF report
    ├── BD06_Review_1_Final_Report.docx  # Current 17-page Review 1 Word report
    └── ZIP_Archives/                    # Preserved historical submission archives
```

---

## Limitations & Future Work

- **Single-host Spark Standalone cluster:** Two worker processes and two executor JVMs ran on one physical WSL2 host over loopback TCP (`127.0.0.1`), not a physical multi-rack cluster.
- **BPAG is an approximation:** `src/python/bpag/bpag_partitioner.py` reflects public abstract/metadata only; the full Yang et al. (2023) PDF is paywalled.
- **Partial / observer-only Scala hooks:** `HeavyKeyOptimizerRule` observes `Aggregate`/`Join` nodes without rewriting plans, and `bd06_salt_key` is a placeholder hash UDF. Actual salting runs via `src/python/salting/adaptive_salting.py`.
- **Scan-overhead target not universally met:** `<5%` median overhead was achieved in **`3/8`** tested pure-JVM `2M` Parquet cells (not across all skews) and was not achieved in interpreted Python without severe Recall loss.
- **Dataset & statistical scope:** NYC Taxi has only `260` distinct zones (moderate skew; `35` timestamp outliers outside Oct 2026 = `0.0008%`); TPC-DS covers `SF=0.01` and `SF=0.1` only; `n = 7` timed trials do not establish formal statistical significance.
- **No universal runtime gain:** Default Spark outperformed salting on median wall time for all four NYC Taxi workloads due to sub-second reducer stages and fact-side `_salt_i` string overhead.
- **Future work:** Replace `_salt_i` string keys with compact integer/packed salt keys; implement automatic Catalyst rewriting in `HeavyKeyOptimizerRule`; evaluate on a multi-node cluster with `TPC-DS SF >= 1`, high-cardinality real-world traces (`C >= 100K`), and `n >= 15` trials.

---

## Citation

If referencing this project or its base paper:

> Yang et al., *"A Real-Time Partition Generation Mechanism for Data Skew Mitigation in Spark Computing Environment,"* *Journal of Grid Computing*, vol. 21, article 62, 2023. DOI: [10.1007/s10723-023-09700-y](https://doi.org/10.1007/s10723-023-09700-y).
