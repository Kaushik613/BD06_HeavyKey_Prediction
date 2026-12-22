# Heavy-Key Prediction and Skew Mitigation Using Sketches and Adaptive Salting

**Project Code:** BD-06  
**Project Type:** Big Data Research Capstone Project  
**Date:** November 2026  

---

## Abstract

Data skew is a primary bottleneck in distributed data processing engines such as Apache Spark, where power-law key distributions cause a small number of heavy keys to overload individual reduce partitions during shuffle-intensive join and group-by operations. This capstone project investigates **pre-shuffle heavy-key prediction** using a lightweight streaming sketch pipeline combining **Count-Min Sketch (CMS)**, **HyperLogLog (HLL)**, and **Reservoir Sampling**, paired with **adaptive key salting** to rebalance partition loads.

We implement the complete sketch, prediction, salting, synthetic Zipf data generation, and evaluation suite in modular Python (verified by 64 unit tests) and integrate the predictor with Apache Spark running in local mode (`local[*]`). Across Zipf skew levels $s \in \{0.5, 1.0, 1.5, 2.0\}$, the predictor achieves **0.72–1.00 precision** and **0.45–0.90 F1** in Spark integration tests while using approximately **222 KiB** of sketch memory. Applying adaptive salting to predicted heavy keys reduces maximum partition load by **5.65% to 50.00%** and cuts partition imbalance ratios from **5.07 down to 2.53** at extreme skew ($s = 2.0$), with **100% aggregation correctness** across all runs. Crucially, our local-mode Spark benchmarks demonstrate that **partition load reduction does not automatically translate into runtime improvement**: at $s \ge 1.0$, two-phase salted aggregation adds scheduling and CPU overhead that worsens runtime by **16.68% to 26.55%** (and **24.84% to 39.88%** for oracle salting) when network shuffle is absent.

---

## 1. Introduction

Distributed data processing frameworks rely on hash-based shuffling to co-locate records with identical keys for `groupBy` aggregations and `join` operations. Under uniform key distributions, hash partitioning distributes work evenly across tasks. However, real-world analytical workloads—such as e-commerce transactions, clickstreams, and social graphs—frequently exhibit **Zipfian (power-law) skew**, where a handful of "heavy" (hot) keys appear orders of magnitude more often than typical keys.

When heavy keys are shuffled without mitigation, the reduce task assigned to a heavy key becomes a **straggler**, delaying stage completion while other tasks sit idle. Existing mitigation strategies either require expensive full-dataset pre-scans or react *after* the shuffle has already materialized skewed partitions (as in Spark's Adaptive Query Execution).

This project explores whether compact probabilistic sketches maintained during the scan stage can **predict heavy keys before the shuffle** and whether **salting only the predicted heavy keys** improves partition balance and execution time in Spark.

---

## 2. Problem Statement

Given a stream of $N$ records with $C$ distinct keys following a skewed distribution:
1. Identify the set of **heavy keys** $H = \{k : f(k) \ge \alpha \cdot (N / C)\}$ in a single streaming pass using bounded, sub-linear memory.
2. Assign each predicted heavy key a **confidence score** $\in [0.0, 1.0]$.
3. Mitigate shuffle skew by **salting** only predicted heavy keys across $S$ buckets while preserving exact aggregation results.
4. Measure both **prediction quality** (Precision, Recall, F1, Top-$k$ overlap) and **Spark execution impact** (partition load reduction, imbalance ratio, and runtime improvement).

---

## 3. Objectives

- **O1:** Design and implement Count-Min Sketch, HyperLogLog, and Reservoir Sampling in clean, deterministic Python.
- **O2:** Combine the three sketches into a `HeavyKeyPredictor` that computes an adaptive threshold from estimated cardinality and assigns per-key confidence scores.
- **O3:** Implement an adaptive salting mechanism (`SaltingStrategy` and Spark two-phase aggregation) that redistributes heavy keys without altering exact query results.
- **O4:** Evaluate prediction accuracy and scan overhead across four Zipf skew levels ($s = 0.5, 1.0, 1.5, 2.0$).
- **O5:** Integrate the predictor with Apache Spark (`local[*]`) and rigorously compare **Baseline (no salting)**, **Oracle Salting**, and **Predictor-Driven Salting**.

---

## 4. Background and Related Concepts

### 4.1 Count-Min Sketch (CMS)
Introduced by Cormode & Muthukrishnan (2005) [1], a Count-Min Sketch uses a 2D array of $d \times w$ counters and $d$ pairwise-independent hash functions. On each arrival, $d$ counters are incremented. Point queries return $\min_{i=1..d} \text{table}[i, h_i(x)]$, guaranteeing $\hat{f}(x) \ge f(x)$ and $\hat{f}(x) \le f(x) + \varepsilon N$ with probability at least $1 - \delta$, where $\varepsilon = e/w$ and $\delta = e^{-d}$.

### 4.2 HyperLogLog (HLL)
HyperLogLog, proposed by Flajolet et al. (2007) [2], estimates stream cardinality $C$ using $m = 2^p$ byte-sized registers by tracking the maximum number of leading zeros observed in hashed keys mapped to each register. Its standard error is approximately $1.04 / \sqrt{m}$ (about $1.63\%$ for $p = 12, m = 4096$).

### 4.3 Reservoir Sampling
Vitter's Algorithm R (1985) [3] maintains a uniform random sample of $k$ elements from a stream of unknown length $N$ in $O(1)$ time per element. Because each stream occurrence has equal probability $k/N$ of surviving in the reservoir, high-frequency heavy keys naturally appear multiple times in the sample, serving as candidate keys for CMS frequency queries.

### 4.4 Spark Shuffle and Adaptive Query Execution (AQE)
In Apache Spark 3.5 [4], `groupBy` and `join` operations trigger a shuffle exchange. Spark's Adaptive Query Execution (`spark.sql.adaptive.enabled`) can detect skewed partitions *after* the map stage writes shuffle files and split oversized partitions dynamically. By contrast, sketch-based prediction aims to detect heavy keys *during* the scan before shuffle writes occur.

---

## 5. Proposed Architecture

```
+-------------------------------------------------------------------+
|                           SCAN STAGE                              |
|                                                                   |
|   Key Stream ---> +-------------------+                           |
|       |---------> | Count-Min Sketch  | (w=4096, d=5, 160 KiB)    |
|       |           +---------+---------+                           |
|       |                     |                                     |
|       |---------> +---------v---------+                           |
|       |           |   HyperLogLog     | (p=12, m=4096, 4 KiB)     |
|       |           +---------+---------+                           |
|       |                     |                                     |
|       +---------> +---------v---------+                           |
|                   | Reservoir Sampler | (k=1024, ~58 KiB est.)    |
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

## 6. Methodology

### 6.1 Heavy-Key Prediction Algorithm
1. Maintain `CMS(w, d)`, `HLL(p)`, and `ReservoirSampler(k)` over all $N$ scanned keys.
2. Estimate cardinality $\hat{C} = \max(1.0, \text{HLL.estimate\_cardinality}())$.
3. Compute adaptive heavy-key threshold:
   $$\tau = \alpha \cdot \frac{N}{\hat{C}}$$
4. Extract unique candidate keys from the reservoir: $U = \text{Reservoir.get\_unique\_sample}()$.
5. For each $x \in U$, query $\hat{f}(x) = \text{CMS.estimate}(x)$. If $\hat{f}(x) \ge \tau$, compute its confidence score and add $x$ to the predicted heavy-key set.

### 6.2 Confidence Score Formula
The predictor computes a bounded confidence score $\in [0.0, 1.0]$ combining CMS frequency ratio and reservoir corroboration:
$$\text{freq\_ratio} = \min\left(1.0, \frac{\hat{f}(x)}{2\tau}\right)$$
$$\text{expected\_res} = \max\left(1.0, k \cdot \frac{\tau}{N}\right), \quad \text{res\_ratio} = \min\left(1.0, \frac{c_{\text{res}}(x)}{\text{expected\_res}}\right)$$
$$\text{confidence}(x) = \text{round}\big(0.7 \cdot \text{freq\_ratio} + 0.3 \cdot \text{res\_ratio},\ 4\big)$$

### 6.3 Adaptive Salting Strategy
For each predicted heavy key $x$, rows are deterministically salted in Spark using a stable row identifier `_row_id`:
$$\text{salted\_key} = \begin{cases} x\text{\_\_salt\_}(\text{\_row\_id} \bmod S) & \text{if } x \in \hat{H} \\ x & \text{otherwise} \end{cases}$$
Aggregation then runs in two stages:
1. **Partial aggregation:** `df.groupBy("key", "salted_key").count()`
2. **Final merge:** `partial.groupBy("key").agg(sum("count").alias("count"))`

This guarantees exact equivalence to `df.groupBy("key").count()`.

---

## 7. Implementation Details

- **Language & Libraries:** Python 3.13 (Windows `.venv`) / Python 3.12 (WSL `.venv-wsl`), NumPy, `mmh3` (MurmurHash3), Pandas, Matplotlib, PyYAML, Pytest, PySpark.
- **Core Modules (`src/python/`):**
  - `sketches/count_min_sketch.py`: `CountMinSketch` with `mmh3` and deterministic Python hash fallback.
  - `sketches/hyperloglog.py`: `HyperLogLog` with 32-bit hashing and small/large-range bias corrections.
  - `sketches/reservoir_sampler.py`: `ReservoirSampler` implementing Algorithm R.
  - `predictor/heavy_key_predictor.py`: `HeavyKeyPredictor` and `HeavyKeyResult` dataclass.
  - `salting/salting_strategy.py`: `SaltingStrategy` with `salt_key`, `salt_batch`, and `get_unsalt_keys`.
  - `data_gen/zipf_generator.py`: `ZipfKeyGenerator` supporting in-memory and streaming generation plus theoretical heavy-key lookup.
  - `evaluation/metrics.py`: `compute_precision_recall`, `top_k_overlap`, `compute_scan_overhead`, and `get_top_k_keys`.
- **Unit Tests (`tests/`):** 8 test modules containing **64 unit tests** covering edge cases, determinism, error bounds, salting invariants, metrics, and experiment runner integrity.

---

## 8. Experimental Setup

- **Execution Environment:**
  - Python pilot experiments and unit tests: Windows 11, Python 3.13.5.
  - Spark benchmarks: WSL Ubuntu with Java 17 and PySpark running in **local mode (`local[*]`)** (not a distributed multi-node cluster).
  - Adaptive Query Execution explicitly disabled (`spark.sql.adaptive.enabled = false`) to isolate salting behavior.
  - Shuffle partitions fixed at `8`; salt factor $S = 8$.
- **Sketch Parameters:** CMS width $w = 4096$, depth $d = 5$ (163,840 bytes); HLL precision $p = 12$ (4,096 bytes); Reservoir size $k = 1024$ (~59,392 bytes); $\alpha = 5.0$.
- **Workloads:**
  - **Python Pilot (`experiments/run_experiments.py`):** $N = 100,000$ records, $C = 10,000$ distinct keys, 2 repetitions per skew $s \in \{0.5, 1.0, 1.5, 2.0\}$.
  - **Spark Oracle Salting (`experiments/scripts/spark_salt_benchmark.py`):** $N = 150,000$ records, $C = 5,000$ keys, top-10 oracle heavy keys, 2 repeats per skew.
  - **Spark Predictor Integration (`experiments/scripts/spark_predictor_integration.py`):** $N = 150,000$ records, $C = 5,000$ keys, 1 excluded warm-up run + 3 timed repeats per skew, comparing **Baseline**, **Oracle Salting**, and **Predictor-Driven Salting**.

---

## 9. Results and Analysis

### 9.1 Python Pilot: Prediction Quality & Scan Overhead

| Zipf $s$ | Precision (mean) | Recall (mean) | F1 (mean) | Top-100 Jaccard (mean) | Scan Overhead % (mean) | Sketch Memory (bytes) |
|---:|---:|---:|---:|---:|---:|---:|
| 0.5 | 0.7742 | 0.5503 | 0.6432 | 0.4853 | 2182.14% | 227,328 |
| 1.0 | 1.0000 | 0.6388 | 0.7796 | 0.7722 | 2710.27% | 227,328 |
| 1.5 | 1.0000 | 0.3705 | 0.5408 | 0.3150 | 2947.89% | 227,328 |
| 2.0 | 1.0000 | 0.2001 | 0.3336 | 0.0700 | 3347.99% | 227,328 |

*Note on Python Scan Overhead:* The baseline scan in `run_experiments.py` is a single C-optimized `collections.Counter` increment per key (~0.015–0.033s for 100K keys), whereas the sketch scan executes pure-Python method calls, MurmurHash3 calls, and NumPy array indexing (~0.51–0.68s). This 2,182%–3,348% overhead is an artifact of comparing interpreted Python against a C built-in in-memory counter, not representative of I/O-bound JVM scan overhead.

![Precision vs Skew](outputs/precision_vs_skew.png)
![Recall vs Skew](outputs/recall_vs_skew.png)
![Scan Overhead vs Skew](outputs/scan_overhead_vs_skew.png)

### 9.2 Spark Oracle Salting (Top-10 Known Heavy Keys)

| Skew | Baseline Runtime (s) | Salted Runtime (s) | Runtime Improvement (%) | Baseline Max Load | Salted Max Load | Load Reduction (%) | Imbalance (Base → Salt) | Correctness |
|---:|---:|---:|---:|---:|---:|---:|---|---|
| 0.5 | 1.878 | 0.651 | +65.35% | 20,648 | 19,750 | 4.35% | 1.10 → 1.05 | PASS |
| 1.0 | 0.525 | 0.492 | +6.26% | 33,553 | 23,528 | 29.88% | 1.79 → 1.25 | PASS |
| 1.5 | 0.449 | 0.445 | +0.84% | 66,673 | 31,879 | 52.19% | 3.56 → 1.70 | PASS |
| 2.0 | 0.696 | 0.441 | +36.67% | 94,464 | 35,579 | 62.34% | 5.04 → 1.90 | PASS |

### 9.3 Spark Predictor-Driven Integration (Main Results)

| Skew | Strategy | Precision | Recall | F1 | Heavy Keys Used | Baseline Runtime (s) | Salted Runtime (s) | Runtime Improvement (%) | Baseline Max Load | Salted Max Load | Load Reduction (%) | Imbalance (Base → Salt) | Correctness |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| 0.5 | oracle | 1.0000 | 1.0000 | 1.0000 | 51 | 0.499 | 0.481 | +3.58% | 20,846 | 19,626 | 5.85% | 1.11 → 1.05 | PASS |
| 0.5 | predicted | 0.7213 | 0.8627 | 0.7857 | 61 | 0.499 | 0.404 | +19.02% | 20,846 | 19,668 | 5.65% | 1.11 → 1.05 | PASS |
| 1.0 | oracle | 1.0000 | 1.0000 | 1.0000 | 113 | 0.256 | 0.347 | -35.78% | 33,548 | 24,654 | 26.51% | 1.79 → 1.31 | PASS |
| 1.0 | predicted | 0.9600 | 0.8496 | 0.9014 | 100 | 0.256 | 0.298 | -16.68% | 33,548 | 24,108 | 28.14% | 1.79 → 1.29 | PASS |
| 1.5 | oracle | 1.0000 | 1.0000 | 1.0000 | 53 | 0.208 | 0.291 | -39.88% | 66,562 | 38,865 | 41.61% | 3.55 → 2.07 | PASS |
| 1.5 | predicted | 1.0000 | 0.6038 | 0.7529 | 32 | 0.208 | 0.263 | -26.55% | 66,562 | 38,495 | 42.17% | 3.55 → 2.05 | PASS |
| 2.0 | oracle | 1.0000 | 1.0000 | 1.0000 | 24 | 0.210 | 0.262 | -24.84% | 95,052 | 48,285 | 49.20% | 5.07 → 2.58 | PASS |
| 2.0 | predicted | 1.0000 | 0.2917 | 0.4516 | 7 | 0.210 | 0.253 | -20.21% | 95,052 | 47,528 | 50.00% | 5.07 → 2.53 | PASS |

![Predictor Quality vs Skew](experiments/outputs/predictor_quality_vs_skew.png)
![Partition Load Comparison](experiments/outputs/predictor_spark_partition_load.png)
![Runtime Improvement](experiments/outputs/predictor_spark_runtime_improvement.png)

### 9.4 Key Observation: Partition Load Reduction vs. Runtime

Across all skewed workloads ($s \ge 1.0$), predictor-driven salting reduces maximum partition load nearly identically to oracle salting (**28.14% vs. 26.51%** at $s=1.0$; **42.17% vs. 41.61%** at $s=1.5$; **50.00% vs. 49.20%** at $s=2.0$). However, runtime improvement is **negative** for both oracle (`-24.84%` to `-39.88%`) and predicted (`-16.68%` to `-26.55%`) strategies at $s \ge 1.0$ in `local[*]` mode.

---

## 10. Discussion

1. **Why Partition Load Reduction Does Not Guarantee Faster Runtime:**  
   In `local[*]` mode with 150,000 cached records, all Spark partitions execute within a single JVM process with zero cross-network shuffle I/O and no disk spill. Consequently, the baseline single-stage `groupBy("key").count()` completes in **0.208–0.256 seconds** for $s \ge 1.0$. Salting introduces a **two-phase aggregation** (`groupBy("key", "salted_key")` followed by `groupBy("key").sum()`), multiplying the number of intermediate shuffle groups for salted keys by $S = 8$ and adding an extra Spark stage. In a CPU-bound, single-node environment, this extra stage scheduling and serialization overhead (~0.04–0.09s) outweighs the ~0.00–0.02s saved by balancing partition sizes.
2. **Why Oracle Was Slower Than Predicted in Integration Runs:**  
   At $s = 1.0, 1.5, 2.0$, the predictor selected fewer heavy keys than the oracle (e.g., 7 vs. 24 at $s=2.0$; 32 vs. 53 at $s=1.5$), yet achieved *slightly better* load reduction (50.00% vs. 49.20%) and *less* runtime degradation (-20.21% vs. -24.84%). Salting only the most extreme head keys captures almost all skew reduction while avoiding unnecessary group expansion on borderline keys.
3. **Why Recall Drops at Extreme Skew ($s = 2.0$):**  
   With a uniform reservoir of size $k = 1024$, when `key_0` alone accounts for >40% of all records ($s=2.0$), the reservoir fills predominantly with the top 5–10 keys. Secondary heavy keys near $\tau$ have low probability of appearing in the sample, reducing recall to 0.2917 while keeping precision at 1.0000.

---

## 11. Limitations

1. **Local-Mode Spark Only:** All Spark experiments ran in `local[*]`; multi-node network shuffle and disk-spill bottlenecks were not evaluated.
2. **Python Prototype Scan Overhead:** The `< 5%` scan overhead target was not achieved in interpreted Python (measured overhead is 2,182%–3,348% vs. `Counter`).
3. **Unimplemented Spark Baselines:** Spark AQE (`skewJoin`) and BPAG-style baselines listed in the initial project plan were not implemented or benchmarked in Spark.
4. **No Distributed Sketch Merging:** In `spark_predictor_integration.py`, sketches are populated on the driver in Python before creating the Spark DataFrame rather than merged across Spark executors.
5. **Group-By Only in Spark:** Join-key replication (`get_unsalt_keys`) is implemented in Python (`SaltingStrategy`) but not tested in Spark join queries.
6. **Synthetic Zipf Data Only:** Experiments use synthetic `key_xxxxx` strings rather than TPC-DS multi-table schemas.
7. **Moderate Data Scale:** Benchmarks ran at $N = 100,000$ (Python) and $N = 150,000$ (Spark) rather than 10M–100M rows.
8. **Fixed Hyperparameters in Spark Integration:** Sketch dimensions ($w=4096, d=5, p=12, k=1024$) and salt factor ($S=8$) were not swept in Spark.
9. **Timing Variance in Small Local Runs:** Sub-second Spark runs (0.2s–0.5s) are sensitive to JVM GC and OS scheduling jitter, as seen in the difference between `spark_salt_benchmark.py` (no warm-up exclusion) and `spark_predictor_integration.py` (warm-up excluded).

---

## 12. Conclusion

This project delivers a complete, tested streaming heavy-key prediction and adaptive salting framework. The CMS + HLL + Reservoir predictor achieves high precision (up to 1.00) with a compact ~222 KiB memory footprint, and adaptive salting reduces Spark maximum partition load by up to **50.00%** while maintaining **100% aggregation correctness**. Equally important, the empirical findings establish a realistic engineering boundary: in single-node local Spark execution where shuffle I/O is negligible, two-phase salting overhead can exceed skew mitigation gains—demonstrating that salting should be gated by workload scale and true shuffle cost.

---

## 13. Future Work

1. **Multi-Node Spark Cluster Benchmarking:** Run on a standalone or cloud cluster with $N \ge 10\text{M}$ rows where network shuffle and executor disk spill dominate stage runtime.
2. **JVM / Scala Executor-Side Sketching:** Implement CMS + HLL + Reservoir inside Spark's JVM scan path to evaluate whether scan overhead drops below `< 5%`.
3. **Spark AQE & Join Comparison:** Benchmark against `spark.sql.adaptive.enabled=true` and implement salted skew-join benchmarks on TPC-DS tables.
4. **Heavy-Hitter-Aware Candidate Tracking:** Replace or augment uniform Reservoir Sampling with deterministic heavy-hitter trackers (e.g., Space-Saving) to preserve recall at $s \ge 1.5$.

---

## 14. Reproducibility

### Unit Tests (Windows PowerShell)
```powershell
cd D:\BD06_HeavyKey_Prediction
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

### Python Pilot Pipeline
```powershell
.\.venv\Scripts\python.exe experiments\run_experiments.py --records 100000 --distinct 10000 --repeats 2
```

### Spark Integration (WSL Ubuntu with Java 17)
```bash
cd /mnt/d/BD06_HeavyKey_Prediction
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
.venv-wsl/bin/python experiments/scripts/spark_test.py
.venv-wsl/bin/python experiments/scripts/spark_salt_benchmark.py
.venv-wsl/bin/python experiments/scripts/spark_predictor_integration.py
```

---

## 15. References

1. Cormode, G. and Muthukrishnan, S. (2005). "An Improved Data Stream Summary: The Count-Min Sketch and its Applications." *Journal of Algorithms*, 55(1), pp. 58–75.
2. Flajolet, P., Fusy, É., Gandouet, O. and Meunier, F. (2007). "HyperLogLog: the analysis of a near-optimal cardinality estimation algorithm." *Conference on Analysis of Algorithms (AofA)*.
3. Vitter, J. S. (1985). "Random Sampling with a Reservoir." *ACM Transactions on Mathematical Software*, 11(1), pp. 37–57.
4. Apache Spark 3.5 Documentation — Adaptive Query Execution. https://spark.apache.org/docs/3.5.0/sql-performance-tuning.html
5. TPC-DS Benchmark Specification. https://www.tpc.org/tpcds/

