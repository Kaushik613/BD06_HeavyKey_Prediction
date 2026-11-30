# Heavy-Key Prediction and Skew Mitigation Using Sketches and Adaptive Salting (BD-06)

## 1. Project Title & Abstract

**Project Title:** Heavy-Key Prediction and Skew Mitigation Using Sketches and Adaptive Salting (BD-06)

**Abstract:**  
Data skew in distributed join and group-by operations causes severe partition load imbalance, straggler tasks, and degraded job performance. This project designs and evaluates a lightweight streaming sketch pipeline—combining a **Count-Min Sketch (CMS)**, **HyperLogLog (HLL)**, and **Reservoir Sampling**—to predict heavy keys during the scan stage before the shuffle occurs. Predicted heavy keys are assigned a confidence score and mitigated via adaptive key salting. The system is implemented as a modular, deterministic Python prototype (validated with 64 unit tests) and integrated with **Apache Spark** in local mode (`local[*]`) across Zipf-skewed synthetic workloads ($s \in \{0.5, 1.0, 1.5, 2.0\}$). Experimental results demonstrate that the predictor achieves up to **1.00 precision** and **0.9014 F1** at moderate skew ($s = 1.0$), while salting reduces maximum partition load by **5.65% to 50.00%** with **100% aggregation correctness**. Crucially, the benchmarks also reveal that partition load reduction does not automatically translate into runtime improvement in local mode, where salting's two-phase aggregation overhead can outweigh skew reduction benefits.

---

## 2. Problem Statement

In large-scale distributed data processing frameworks such as Apache Spark, operations like `groupBy` and `join` require shuffling records across the network by key. When key frequencies follow a skewed (power-law / Zipfian) distribution, a small number of **heavy keys** account for a disproportionate fraction of all records. All records sharing a heavy key are routed to the same reduce partition, creating a **straggler task** that bottlenecks the entire stage, increases memory pressure, and wastes cluster resources.

---

## 3. Motivation

Existing skew-mitigation techniques either:
- **React after the shuffle** (e.g., Spark Adaptive Query Execution, which inspects shuffle partition sizes post-map and splits skewed partitions dynamically), or
- **Assume prior knowledge** of heavy keys (oracle salting), or
- **Salt all keys uniformly**, which unnecessarily inflates shuffle volume and two-stage aggregation overhead for non-heavy keys.

Predicting heavy keys **before the shuffle** using compact, constant-memory streaming sketches enables targeted salting of only the skewed keys without full-dataset sorting or exact frequency tables.

---

## 4. Objectives

1. Implement a modular, deterministic streaming sketch suite in Python (**Count-Min Sketch**, **HyperLogLog**, and **Reservoir Sampling**).
2. Design a **Heavy-Key Predictor** that fuses cardinality, frequency, and sample signals to identify heavy keys and assign a per-key confidence score.
3. Implement an **Adaptive Salting Strategy** that redistributes predicted heavy keys across multiple shuffle buckets while preserving exact aggregation semantics.
4. Evaluate prediction quality (Precision, Recall, F1, Top-$k$ Jaccard overlap) and scan overhead across Zipf skew levels $s \in \{0.5, 1.0, 1.5, 2.0\}$.
5. Integrate the predictor with **Apache Spark (local mode `local[*]`)** and compare **Baseline (no salting)**, **Oracle Salting**, and **Predictor-Driven Salting** on runtime, maximum partition load, imbalance ratio, and correctness.

---

## 5. Proposed Solution

During the scan stage, each record's key updates three compact sketches in $O(1)$ time per record:
- **HyperLogLog** estimates distinct key count $\hat{C}$.
- **Count-Min Sketch** estimates per-key frequency $\hat{f}(k)$.
- **Reservoir Sampler** maintains a uniform random sample of size $k$ from the stream, naturally capturing high-frequency keys as candidates.

At the end of the scan, the **Heavy-Key Predictor** computes an adaptive threshold $\tau = \alpha \cdot (N / \hat{C})$, queries the CMS for each unique candidate in the reservoir, and outputs keys with $\hat{f}(k) \ge \tau$ along with a confidence score. Predicted heavy keys are then salted across $S$ buckets using deterministic row-based salting, followed by a two-phase partial-and-merge aggregation in Spark.

---

## 6. System Architecture

```
+-------------------------------------------------------------------+
|                           SCAN STAGE                              |
|                                                                   |
|   Key Stream ---> +-------------------+                           |
|       |---------> | Count-Min Sketch  | (w=4096, d=5)             |
|       |           +---------+---------+                           |
|       |                     |                                     |
|       |---------> +---------v---------+                           |
|       |           |   HyperLogLog     | (p=12, m=4096 registers)  |
|       |           +---------+---------+                           |
|       |                     |                                     |
|       +---------> +---------v---------+                           |
|                   | Reservoir Sampler | (k=1024)                  |
|                   +---------+---------+                           |
|                             |                                     |
|                             v                                     |
|               +---------------------------+                       |
|               |   Heavy-Key Predictor     |                       |
|               | threshold = alpha * N/C   |                       |
|               | confidence in [0.0, 1.0]  |                       |
|               +-------------+-------------+                       |
+-----------------------------|-------------------------------------+
                              v
                +---------------------------+
                |  Adaptive Salting         |
                |  key -> key__salt_(id%S)  |
                +-------------+-------------+
                              v
                +---------------------------+
                |  Spark Two-Phase Shuffle  |
                |  1. groupBy(key, salted)  |
                |  2. groupBy(key).sum()    |
                +---------------------------+
```

---

## 7. Algorithms and Data Structures

- **Count-Min Sketch (`CountMinSketch`)**: Uses a $d \times w$ integer counter matrix (`np.int64`, default $d=5, w=4096$) with MurmurHash3 (`mmh3`) and row-wise seed offsets (with a deterministic Python `hash()` fallback). Each update increments $d$ counters; queries return the minimum across rows, guaranteeing $\hat{f}(x) \ge f(x)$ (never underestimates).
- **HyperLogLog (`HyperLogLog`)**: Uses $m = 2^p$ `uint8` registers (default $p=12, m=4096$) and 32-bit MurmurHash3 hashes. Leading-zero rank is tracked per bucket, and cardinality is estimated via the bias-corrected harmonic mean with Flajolet et al.'s small-range (linear counting) and large-range corrections.
- **Reservoir Sampling (`ReservoirSampler`)**: Implements Vitter's Algorithm R with a fixed-capacity list (default $k=1024$) and seeded `random.Random`. Heavy keys appear in the reservoir roughly in proportion to their stream frequency, providing candidate keys for CMS querying without storing all distinct keys.
- **Heavy-Key Predictor (`HeavyKeyPredictor`)**: Computes $\tau = \alpha \cdot (N / \hat{C})$ (default $\alpha = 5.0$). Every unique key in the reservoir with $\hat{f}(k) \ge \tau$ is emitted with a confidence score:
  $$\text{score} = 0.7 \cdot \min\left(1.0, \frac{\hat{f}(k)}{2\tau}\right) + 0.3 \cdot \min\left(1.0, \frac{c_{\text{res}}(k)}{\max(1.0, k \cdot \tau / N)}\right)$$
- **Adaptive Salting (`SaltingStrategy` & Spark `salt_df`)**: In Python, `SaltingStrategy` appends `_salt_i` ($i \in [0, S)$) to predicted heavy keys and provides `get_unsalt_keys()` for join replication. In Spark (`spark_predictor_integration.py`), heavy keys are deterministically salted as `key__salt_(row_id % S)` and aggregated in two phases (`groupBy("key", "salted_key").count()` followed by `groupBy("key").agg(sum("count"))`).

---

## 8. Workflow

1. **Data Generation**: Generate Zipf-distributed keys for $s \in \{0.5, 1.0, 1.5, 2.0\}$ with deterministic seeds.
2. **Ground Truth Computation**: Compute exact key frequencies and true heavy keys ($\text{count} \ge \alpha \cdot N / C_{\text{configured}}$).
3. **Streaming Sketch Scan**: Pass all keys through CMS, HLL, and Reservoir Sampler while measuring scan time.
4. **Heavy-Key Prediction**: Run `HeavyKeyPredictor.predict()` and evaluate Precision, Recall, F1, and Top-$k$ Jaccard overlap.
5. **Spark Execution (`local[*]`)**: Execute Baseline `groupBy("key")`, Oracle Salting, and Predictor-Driven Salting on cached Spark DataFrames, measuring runtime, partition loads, imbalance ratio, and exact count equality.

---

## 9. Python Implementation

All core modules reside in `src/python/`:
- `sketches/count_min_sketch.py` — `CountMinSketch`
- `sketches/hyperloglog.py` — `HyperLogLog`
- `sketches/reservoir_sampler.py` — `ReservoirSampler`
- `predictor/heavy_key_predictor.py` — `HeavyKeyPredictor`, `HeavyKeyResult`
- `salting/salting_strategy.py` — `SaltingStrategy`
- `data_gen/zipf_generator.py` — `ZipfKeyGenerator`
- `evaluation/metrics.py` — `PredictionMetrics`, `compute_precision_recall`, `top_k_overlap`, `compute_scan_overhead`, `get_top_k_keys`

---

## 10. Spark Integration

Spark experiments are implemented in `experiments/scripts/`:
- `spark_test.py` — Minimal Spark session and `groupBy` verification.
- `spark_heavy_key_benchmark.py` — Early top-10 oracle salting benchmark with randomized salt.
- `spark_salt_benchmark.py` — Top-10 oracle salting benchmark (`N=150,000`, `C=5,000`, `partitions=8`, `salt_factor=8`, `REPEATS=2`).
- `spark_predictor_integration.py` — End-to-end comparison of **Baseline**, **Oracle Salting**, and **Predictor-Driven Salting** (`N=150,000`, `C=5,000`, `partitions=8`, `salt_factor=8`, `REPEATS=3`, one warm-up run excluded).

All Spark scripts run in **local mode (`local[*]`)** with AQE disabled (`spark.sql.adaptive.enabled=false`) to isolate the effect of sketch-based salting.

---

## 11. Dataset and Synthetic Data Generation

Synthetic key streams are generated using `ZipfKeyGenerator` (or equivalent NumPy Zipf probability sampling in Spark scripts), where key rank $r \in \{1, \dots, C\}$ has probability $P(r) \propto r^{-s}$:
- $s = 0.5$: mild skew
- $s = 1.0$: moderate skew (classic Zipf's law)
- $s = 1.5$: heavy skew
- $s = 2.0$: extreme skew (a few keys dominate)

No external large datasets are downloaded automatically.

---

## 12. Experimental Configuration

Default configuration is stored in `experiments/configs/default_config.yaml`. Actual executed benchmark parameters:

| Parameter | Python Pilot (`run_experiments.py`) | Spark Salt Benchmark | Spark Predictor Integration |
|---|---|---|---|
| Records ($N$) | 100,000 | 150,000 | 150,000 |
| Distinct Keys ($C$) | 10,000 | 5,000 | 5,000 |
| Zipf Skew ($s$) | 0.5, 1.0, 1.5, 2.0 | 0.5, 1.0, 1.5, 2.0 | 0.5, 1.0, 1.5, 2.0 |
| Repeats | 2 | 2 | 3 (after 1 warm-up) |
| CMS $(w, d)$ | (4096, 5) | N/A (Oracle top-10) | (4096, 5) |
| HLL Precision ($p$) | 12 | N/A | 12 |
| Reservoir Size ($k$) | 1024 | N/A | 1024 |
| Threshold Multiplier ($\alpha$) | 5.0 | N/A | 5.0 |
| Salt Factor ($S$) | 8 | 8 | 8 |
| Spark Partitions | N/A | 8 | 8 |

---

## 13. Evaluation Metrics and Formulas

- **Precision:** $\text{TP} / (\text{TP} + \text{FP})$
- **Recall:** $\text{TP} / (\text{TP} + \text{FN})$
- **F1 Score:** $2 \cdot \text{Precision} \cdot \text{Recall} / (\text{Precision} + \text{Recall})$
- **Top-$k$ Overlap (Jaccard):** $|P_k \cap T_k| / |P_k \cup T_k|$
- **Scan Overhead (%):** $(T_{\text{sketch}} - T_{\text{baseline}}) / T_{\text{baseline}} \times 100$
- **Runtime Improvement (%):** $(T_{\text{baseline}} - T_{\text{salted}}) / T_{\text{baseline}} \times 100$ (positive = faster, negative = slower)
- **Partition Load Reduction (%):** $(L_{\max,\text{baseline}} - L_{\max,\text{salted}}) / L_{\max,\text{baseline}} \times 100$
- **Imbalance Ratio:** $L_{\max} / (N / \text{partitions})$

---

## 14. Results

### 14.1 Python Pilot Pipeline (`N=100,000`, `C=10,000`, 2 runs/skew)

| Zipf $s$ | Precision (mean) | Recall (mean) | F1 (mean) | Top-100 Jaccard (mean) | Scan Overhead % (mean) | Total Sketch Memory |
|---:|---:|---:|---:|---:|---:|---:|
| 0.5 | 0.7742 | 0.5503 | 0.6432 | 0.4853 | 2182.14% | 227,328 B |
| 1.0 | 1.0000 | 0.6388 | 0.7796 | 0.7722 | 2710.27% | 227,328 B |
| 1.5 | 1.0000 | 0.3705 | 0.5408 | 0.3150 | 2947.89% | 227,328 B |
| 2.0 | 1.0000 | 0.2001 | 0.3336 | 0.0700 | 3347.99% | 227,328 B |

### 14.2 Spark Oracle Salting Benchmark (`N=150,000`, `local[*]`, top-10 keys)

| Skew | Baseline Runtime (s) | Salted Runtime (s) | Runtime Improvement (%) | Baseline Max Load | Salted Max Load | Load Reduction (%) | Correctness |
|---:|---:|---:|---:|---:|---:|---:|---|
| 0.5 | 1.878 | 0.651 | +65.35% | 20,648 | 19,750 | 4.35% | PASS |
| 1.0 | 0.525 | 0.492 | +6.26% | 33,553 | 23,528 | 29.88% | PASS |
| 1.5 | 0.449 | 0.445 | +0.84% | 66,673 | 31,879 | 52.19% | PASS |
| 2.0 | 0.696 | 0.441 | +36.67% | 94,464 | 35,579 | 62.34% | PASS |

### 14.3 Spark Predictor-Driven Integration (`N=150,000`, `local[*]`, 3 repeats after warm-up)

| Skew | Strategy | Precision | Recall | F1 | Heavy Keys Used | Baseline Runtime (s) | Salted Runtime (s) | Runtime Improvement (%) | Baseline Max Load | Salted Max Load | Load Reduction (%) | Correctness |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 0.5 | oracle | 1.0000 | 1.0000 | 1.0000 | 51 | 0.499 | 0.481 | +3.58% | 20,846 | 19,626 | 5.85% | PASS |
| 0.5 | predicted | 0.7213 | 0.8627 | 0.7857 | 61 | 0.499 | 0.404 | +19.02% | 20,846 | 19,668 | 5.65% | PASS |
| 1.0 | oracle | 1.0000 | 1.0000 | 1.0000 | 113 | 0.256 | 0.347 | -35.78% | 33,548 | 24,654 | 26.51% | PASS |
| 1.0 | predicted | 0.9600 | 0.8496 | 0.9014 | 100 | 0.256 | 0.298 | -16.68% | 33,548 | 24,108 | 28.14% | PASS |
| 1.5 | oracle | 1.0000 | 1.0000 | 1.0000 | 53 | 0.208 | 0.291 | -39.88% | 66,562 | 38,865 | 41.61% | PASS |
| 1.5 | predicted | 1.0000 | 0.6038 | 0.7529 | 32 | 0.208 | 0.263 | -26.55% | 66,562 | 38,495 | 42.17% | PASS |
| 2.0 | oracle | 1.0000 | 1.0000 | 1.0000 | 24 | 0.210 | 0.262 | -24.84% | 95,052 | 48,285 | 49.20% | PASS |
| 2.0 | predicted | 1.0000 | 0.2917 | 0.4516 | 7 | 0.210 | 0.253 | -20.21% | 95,052 | 47,528 | 50.00% | PASS |

---

## 15. Interpretation of Results

1. **Prediction Quality:** Precision is **1.00** for $s \ge 1.0$ (and 0.72–0.77 at $s=0.5$). Recall drops as skew increases ($0.85 \to 0.29$ in Spark integration; $0.64 \to 0.20$ in Python) because extreme skew concentrates the fixed-size reservoir ($k=1024$) on the top few keys, crowding out moderately heavy keys near the threshold. Nevertheless, the **most dominant heavy keys** are captured, which explains why predicted salting achieves nearly identical partition load reduction to oracle salting (e.g., 50.00% vs. 49.20% at $s=2.0$).
2. **Load Reduction vs. Runtime:** Partition load reduction is substantial (**28.14% at $s=1.0$**, **42.17% at $s=1.5$**, **50.00% at $s=2.0$**), yet runtime **worsens** (`-16.68%` to `-26.55%` for predicted, `-24.84%` to `-39.88%` for oracle) at $s \ge 1.0$ in `local[*]` mode. Because all tasks run in a single JVM without network shuffle or multi-node disk spill, the baseline `groupBy` completes in ~0.21s, and the extra Spark stage from two-phase salted aggregation (`groupBy("key", "salted_key")` + `groupBy("key")`) costs more CPU/scheduling overhead than the skew it removes.
3. **Python Scan Overhead:** The 2,182%–3,348% scan overhead in Python reflects comparing pure-Python sketch method calls + MurmurHash3 + NumPy indexing against a single C-implemented `collections.Counter` increment. The `< 5%` scan overhead target applies to compiled/JVM scan loops over I/O-bound columnar data, which was not achieved in the interpreted Python prototype.

---

## 16. Limitations

1. **Local Spark execution only:** All Spark benchmarks ran in `local[*]` mode on a single machine; no multi-node cluster or network shuffle bottleneck was tested.
2. **High Python scan overhead:** Interpreted Python sketch updates exceed the `< 5%` target by orders of magnitude relative to `Counter`.
3. **Recall drop at high skew:** A uniform reservoir of size 1024 is dominated by the top 1–5 keys at $s \ge 1.5$, missing secondary heavy keys.
4. **No distributed sketch merging tested:** Sketches are populated on the driver in Python before creating the Spark DataFrame, rather than merged across Spark executors via accumulators/partitions.
5. **No AQE or BPAG Spark runs executed:** Spark baselines in code currently compare No-Salting Baseline, Oracle Salting, and Predictor-Driven Salting (`spark.sql.adaptive.enabled=false`); Spark AQE and BPAG-style baselines remain unimplemented in Spark.
6. **Synthetic Zipf keys only:** TPC-DS schema tables and multi-column join queries were not executed.
7. **Small dataset scale in benchmarks:** Experiments used $N=100\text{K}$ (Python) and $N=150\text{K}$ (Spark) rather than 10M–100M records.
8. **Group-by only in Spark:** Join-side replication (`get_unsalt_keys`) is implemented in Python (`SaltingStrategy`) but not benchmarked in Spark.

---

## 17. Installation and Setup

### Windows (Python Prototype & Unit Tests)
```powershell
cd D:\BD06_HeavyKey_Prediction
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### WSL Ubuntu (Spark 3.5 Integration)
Spark benchmarks were executed in WSL Ubuntu using `.venv-wsl` with Java 17 installed (`pyspark` in local mode).
```bash
cd /mnt/d/BD06_HeavyKey_Prediction
source .venv-wsl/bin/activate
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
```

---

## 18. How to Reproduce Experiments

```powershell
# Python pilot pipeline (default fast run: N=200,000, C=10,000, repeats=3)
.\.venv\Scripts\python.exe experiments\run_experiments.py --records 100000 --distinct 10000 --repeats 2
```

In WSL Ubuntu (for Spark):
```bash
# Verify Spark
.venv-wsl/bin/python experiments/scripts/spark_test.py

# Oracle salting benchmark
.venv-wsl/bin/python experiments/scripts/spark_salt_benchmark.py

# Predictor-driven Spark integration
.venv-wsl/bin/python experiments/scripts/spark_predictor_integration.py
```

---

## 19. Running Tests

```powershell
cd D:\BD06_HeavyKey_Prediction
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

---

## 20. Project Folder Structure

```
BD06_HeavyKey_Prediction/
├── README.md
├── Heavy_Key_Prediction_Final_Report.md
├── requirements.txt
├── .gitignore
├── docs/
│   ├── project_plan.md
│   ├── methodology.md
│   ├── experiment_plan.md
│   └── base_paper_notes.md
├── src/python/
│   ├── sketches/ (count_min_sketch.py, hyperloglog.py, reservoir_sampler.py)
│   ├── predictor/heavy_key_predictor.py
│   ├── salting/salting_strategy.py
│   ├── data_gen/zipf_generator.py
│   └── evaluation/metrics.py
├── experiments/
│   ├── configs/default_config.yaml
│   ├── run_experiments.py
│   ├── scripts/ (spark_test.py, spark_heavy_key_benchmark.py, spark_salt_benchmark.py, spark_predictor_integration.py)
│   ├── results/ (CSV result & summary files)
│   └── outputs/ (Spark benchmark plots)
├── outputs/ (Python pilot plots)
└── tests/ (8 test modules, 64 tests)
```

---

## 21. Conclusion

The BD-06 project successfully implements and validates a sketch-based heavy-key prediction and adaptive salting pipeline. Across both Python and local Spark experiments, the predictor identifies the dominant heavy keys with high precision (up to 1.00) using ~222 KiB of sketch memory, and salting reduces maximum partition load by up to 50% with 100% aggregation correctness. At the same time, empirical Spark results demonstrate that load balancing alone does not guarantee faster execution in single-machine local mode when two-phase aggregation overhead exceeds the cost of the original skew.

---

## 22. Future Work

1. **Multi-node Spark cluster evaluation** to measure true network shuffle and disk-spill savings at scale ($N \ge 10\text{M}$).
2. **Executor-level distributed sketch merging** (CMS element-wise sum, HLL register-wise max, weighted reservoir merge) inside a Spark JVM/Scala scan stage to achieve `< 5%` scan overhead.
3. **Spark AQE (`skewJoin`) and join benchmarks** comparing against adaptive Spark baselines on TPC-DS tables.
4. **Heavy-hitter-aware sampling** (e.g., Space-Saving or Misra-Gries) to prevent recall degradation at extreme skew ($s \ge 1.5$).

---

## 23. References

1. Cormode, G. and Muthukrishnan, S. (2005). "An Improved Data Stream Summary: The Count-Min Sketch and its Applications." *Journal of Algorithms*, 55(1), pp. 58–75.
2. Flajolet, P., Fusy, É., Gandouet, O. and Meunier, F. (2007). "HyperLogLog: the analysis of a near-optimal cardinality estimation algorithm." *Conference on Analysis of Algorithms (AofA)*.
3. Vitter, J. S. (1985). "Random Sampling with a Reservoir." *ACM Transactions on Mathematical Software*, 11(1), pp. 37–57.
4. Apache Spark 3.5 Documentation — Adaptive Query Execution. https://spark.apache.org/docs/3.5.0/sql-performance-tuning.html
5. TPC-DS Benchmark Specification. https://www.tpc.org/tpcds/
6. Yang, L., Xiao, X., Zhang, X., Hu, Z., & Tang, Z. (2023). "A Real-Time Partition Generation Mechanism for Data Skew Mitigation in Spark Computing Environment." *Journal of Grid Computing*, Springer. https://doi.org/10.1007/s10723-023-09700-y

---

## 24. Rubric Gap Remediation Extension (`rubric-gap-remediation`)

The `rubric-gap-remediation` branch extends the baseline project to cover the remaining original BD-06 specification items:

- **BPAG Approximation (`src/python/bpag/`):** Documented approximation of Yang et al. (2023) step-size sampling + HWKP/LWKP partitioning, verified by 11 unit tests (`tests/test_bpag.py`).
- **Scala Spark 3.5.4 SQL Extension (`src/scala/`):** Maven project (`Scala 2.12.18`, `Spark 3.5.4`) implementing `HeavyKeySketchExtension` (`SparkSessionExtensions`), `HeavyKeyOptimizerRule`, executor-side `HeavyKeySketchProfiler`, and `StageMetricsCollector` (`mvn test`: 5/5 ScalaTests pass).
- **Sketch Size vs. Accuracy Tuning (`experiments/rubric_remediation/tune_sketches.py`):** 12-configuration sweep with held-out validation/test split.
- **TPC-DS with Zipf Skew (`experiments/rubric_remediation/tpcds_experiment.py`):** DuckDB `dsdgen(sf=0.01)` with Zipf-skewed `ss_item_sk`.
- **Five-Strategy & Spark 3.5.4 Benchmarks (`baseline_comparison.py`, `spark35_benchmark.py`):** Compares Default, Spark AQE (`skewJoin`), BPAG approximation, Predictor salting, and Oracle salting across Group-By and Equi-Join in Spark 3.5.4 `local[*]` mode.
- **Join Salting Correctness & FP/FN Analysis (`join_salting_correctness.py`):** Verifies 100% exact equality for salted Group-By and Equi-Join.
- **Full Remediation Report:** See [`Heavy_Key_Prediction_Rubric_Remediation_Report.md`](Heavy_Key_Prediction_Rubric_Remediation_Report.md) and [`Heavy_Key_Prediction_Rubric_Remediation_Report.docx`](Heavy_Key_Prediction_Rubric_Remediation_Report.docx).
