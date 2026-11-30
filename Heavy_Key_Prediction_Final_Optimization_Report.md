# BD-06 Final Performance Optimization & `<5%` Scan-Overhead Investigation Report

**Project:** BD-06: Sketch-Based Heavy-Key Prediction Before the Shuffle  
**Branch:** `final-performance-optimization` (`master` untouched at `f9e08a1`; `rubric-gap-remediation` at `d01b99b`)  
**Environment:** Windows 11 + Python 3.13.5 (`mmh3`, `numpy`, `duckdb`), WSL2 Ubuntu + Spark 3.5.4 + Java 17 + Scala 2.12.18  
**Documentation Index:** See [docs/REPORT_INDEX.md](docs/REPORT_INDEX.md) for how this authoritative report relates to earlier Phase 1 and Phase 2 reports.

---

## 1. Executive Summary & Honest `<5%` Verdict

This phase investigated the Big Data assignment's **<5% scan-overhead target** across both **Python** and **pure Scala/JVM** without benchmark manipulation or accuracy hiding:

1. **Pure-JVM Scan Overhead (`Spark 3.5.4`, `N = 2,000,000` Parquet FileScan):**
   - After optimizing the Scala sketches (flat 1-D `Array[Long]` CMS, power-of-2 bitmasking, Kirsch-Mitzenmacher double hashing fused with HyperLogLog from a **single** `MurmurHash3.stringHash` call, and Vitter's **Algorithm L** Reservoir):
     - **Full-stream (`stride=1`, 100% of 2M rows):** **`2.33%` median** (`3.09%` mean) at $s=0.5$ (**`<5%` met**), `15.95%` median at $s=1.0$, `6.07%` median at $s=1.5$, and `12.83%` median at $s=2.0$ (adding `5.5–22.3 ms` over a `134–235 ms` Parquet scan).
     - **Strided (`stride=4`, 1-in-4 rows):** **`3.40%` median** at $s=1.5$ and **`1.84%` median** at $s=2.0$ (**`<5%` met**), `7.35%` median at $s=0.5$, and `9.89%` median at $s=1.0$.
     - **Important Qualification:** The `<5%` target was achieved **only in the specific tested configurations above, not universally** across every skew level and stride.
   - On an in-memory **cached RDD** micro-scan (`N = 500,000`), median overhead dropped from `32.49%–56.59%` (v1) to **`17.84%–30.58%`** (v2 full-stream), adding `4.1–9.2 ms`.

2. **Python Scan Overhead (`N = 1,000,000`):**
   - After 6.7×–8.2× speedup (CMS double hashing + native lists, HLL `bytearray` + `bit_length()`, Reservoir Algorithm L, and fused `mmh3.hash64`):
     - **Full-stream (`stride=1`):** `1.36–1.90 s` (default config) or `0.78–0.89 s` (balanced `w=2048, d=3, p=10, k=512`), i.e., **691%–1,814%** additive overhead vs. `dict.get()` (`0.075–0.129 s`) or **290%–671%** vs. CSV-parse loop (`0.213–0.307 s`). **Python did not achieve `<5%` on full streams.**
     - **Strided (`stride=64`, `balanced` config):** **`5.78%–6.72%`** (`5.8%–6.7%`) additive overhead vs. the CSV-parse loop (`13.71%–18.56%` vs. `dict.get()`), preserving **`1.000` Precision** at $s \ge 1.0$, **but reducing Recall to `0.2239–0.3398`** (`F1 = 0.3659–0.5000`). Precision alone does not imply strong prediction quality; high strides trade scan cost for substantial recall loss.

---

## 2. Root-Cause Diagnosis & Implemented Optimizations

### 2.1 Python (`cProfile`, `100k` keys, $s=1.0$)
- **Before (`0.9525 s`, `2,638,569` calls):** CMS called `mmh3.hash` 5× per key with NumPy 2D scalar boxing (`48.8%`); Reservoir Algorithm R called `randint` on every item (`29.5%`); HLL used a Python bit-scan loop (`21.7%`).
- **After (`0.1420 s` indiv / `0.1155 s` batch, `970,792` calls):**
  - `CountMinSketch`: Kirsch-Mitzenmacher double hashing (`mmh3.hash64`), native `list[list[int]]`, power-of-2 bitmask.
  - `HyperLogLog`: `bytearray` registers, C-level `int.bit_length()`, `add_hash32`.
  - `ReservoirSampler`: Vitter's **Algorithm L** geometric skip gaps (`O(k log(N/k))` RNG calls).
  - **Fused Pipeline:** Single `mmh3.hash64` shared across CMS + HLL (`python_sub5_benchmark.py`).

### 2.2 Pure Scala/JVM (`src/scala/src/main/scala/com/bd06/`)
- `CountMinSketch.scala`: Replaced 2D `Array[Array[Long]]` and 5× `MurmurHash3.stringHash` with flat 1-D `Array[Long]`, bitmasking, and SplitMix32 double hashing (`updateHash(h1)`).
- `HyperLogLog.scala`: Added `addHash(h)` sharing the single `MurmurHash3.stringHash` computed for CMS.
- `ReservoirSampler.scala`: Replaced Algorithm R (`rng.nextLong() % _count`) with Vitter's **Algorithm L**.

---

## 3. Fair Benchmark Results

### 3.1 Pure-JVM Scan Overhead on Spark 3.5.4 (`PureJvmScanBenchmark.scala`)
Both baseline and sketch scans execute inside the JVM (`System.nanoTime()`, 2 warmup trials, zero Py4J in the timed loop). `overhead_median_pct` reports the median of per-trial overheads `((s_i - b_i) / b_i) * 100`, preserving all negative and outlier trials.

| Workload | Skew ($s$) | Stride | Baseline Med (ms) | Sketch Med (ms) | Median Overhead (%) | Mean Overhead (%) |
|---|---:|---:|---:|---:|---:|---:|
| Cached RDD (`500k`) | 0.5 | 1 | 32.45 | 41.60 | +30.58% | +16.83% |
| Cached RDD (`500k`) | 1.0 | 1 | 18.84 | 30.68 | +26.65% | +15.06% |
| Cached RDD (`500k`) | 1.5 | 1 | 16.73 | 21.78 | +26.52% | +67.02% |
| Cached RDD (`500k`) | 2.0 | 1 | 15.48 | 19.58 | +17.84% | +62.16% |
| Parquet FileScan (`2M`) | 0.5 | 1 | 235.47 | 240.96 | **+2.33%** | **+3.09%** |
| Parquet FileScan (`2M`) | 1.0 | 1 | 154.62 | 171.79 | +15.95% | +14.42% |
| Parquet FileScan (`2M`) | 1.5 | 1 | 134.26 | 143.55 | +6.07% | +5.71% |
| Parquet FileScan (`2M`) | 2.0 | 1 | 134.60 | 156.93 | +12.83% | +10.85% |
| Parquet FileScan (`2M`) | 0.5 | 4 | 159.35 | 171.66 | +7.35% | +7.35% |
| Parquet FileScan (`2M`) | 1.0 | 4 | 143.84 | 160.78 | +9.89% | +8.78% |
| Parquet FileScan (`2M`) | 1.5 | 4 | 133.10 | 137.87 | **+3.40%** | **-0.76%** |
| Parquet FileScan (`2M`) | 2.0 | 4 | 130.44 | 135.48 | **+1.84%** | +7.57% |

![Pure-JVM Scan Overhead](experiments/final_optimization/python_vs_jvm_overhead.png)

### 3.2 Python Fused-Hash & Strided Sampling (`N = 1,000,000`, `python_sub5_results.csv`)
Representative results at $s = 1.0$ (`dict_med = 0.1192 s`, `parse_med = 0.2826 s`, `true_heavy = 203`):

| Config | Stride | Sketch Med (s) | Add. Ovhd vs Parse (%) | Add. Ovhd vs Dict (%) | Precision | Recall | F1 | Top-50 Jaccard | Mem (KB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Default (`4096,5,12,1024`) | 1 | 1.8965 | 671.16% | 1,590.84% | 0.9463 | 0.6946 | 0.8011 | 0.9231 | 222.0 |
| Default (`4096,5,12,1024`) | 8 | 0.2236 | 79.13% | 187.55% | 1.0000 | 0.6847 | 0.8129 | 0.9608 | 222.0 |
| Default (`4096,5,12,1024`) | 32 | 0.0574 | 20.30% | 48.12% | 1.0000 | 0.4877 | 0.6556 | 0.9231 | 222.0 |
| Balanced (`2048,3,10,512`) | 1 | 0.8727 | 308.82% | 732.00% | 0.9340 | 0.4877 | 0.6408 | 0.8182 | 78.0 |
| Balanced (`2048,3,10,512`) | 32 | 0.0338 | 11.96% | 28.35% | 1.0000 | 0.3645 | 0.5343 | 0.7241 | 78.0 |
| Balanced (`2048,3,10,512`) | 64 | 0.0163 | **5.78%** | 13.71% | 1.0000 | 0.2906 | 0.4504 | 0.8182 | 78.0 |

*(Caveat: `python_sub5_benchmark.py` uses `keys[::stride]` C list slicing, which assumes an indexable sequence rather than a single-pass iterator.)*

![Python Stride Trade-off](experiments/final_optimization/python_stride_tradeoff.png)

---

## 4. Pareto Trade-Off, AQE Skew-Join, & Scaled TPC-DS (`SF=0.1`)

- **Pareto Study (60 configs, `N=200,000`, $s=1.0$):** 10 Pareto-optimal configurations identified (`experiments/final_optimization/pareto_results.csv`). Best balanced configuration: `w=2048, d=3, p=10, k=1024` (`Precision = 0.9208`, `Recall = 0.8455`, `F1 = 0.8815`, `Memory = 107.0 KB`).
- **AQE Skew-Join (`N=1,000,000` × `5,000`, `skewedPartitionThresholdInBytes=16KB`):** Separate from the scan-overhead benchmark (`experiments/final_optimization/aqe_skew_results.csv`, `aqe_plan_verification.txt`). AQE skew splitting **activated at $s=2.0$** (`SortMergeJoin(skew=true)` and `AQEShuffleRead skewed`), reducing join time from `0.3241 s` (Default) to `0.0285 s`, **but did not activate at $s=1.5$** (`aqe_skew_active = False`).
- **Scaled TPC-DS (`SF=0.1`, `288,464` `store_sales` rows):** Generated via DuckDB `dsdgen(sf=0.1)` (`experiments/final_optimization/tpcds_sf01_results.csv`), **not** a full `SF >= 1` or multi-node cluster benchmark. `F1 = 1.000` across all 4 skew levels; W1/W2 partition imbalance at $s=2.0$ dropped from `5.5942` (Default) to `2.2149` (Predictor-Salted). Because the sketch profiling scan executes once per dataset/skew before partitioning, `baseline_s`, `sketch_s`, `scan_overhead_pct`, `precision`, `recall`, and `f1` are intentionally shared across W1/W2/W3 and strategies for each skew level, and W1 GroupBy / W2 TwoWayJoin share `ss_item_sk` partitioning metrics.

![Pareto F1 vs Overhead](experiments/final_optimization/pareto_f1_vs_overhead.png)

![Pareto F1 vs Memory](experiments/final_optimization/pareto_f1_vs_memory.png)

---

## 5. Spark 3.5.4 Standalone Cluster Benchmark & Results

To bridge the gap between `local[*]` micro-benchmarks and distributed cluster execution, a genuine **Spark 3.5.4 Standalone Cluster** was configured and executed under WSL2 Ubuntu (`spark://127.0.0.1:7077`).

### 5.1 Standalone Cluster Architecture & Evidence
- **Master:** `spark://127.0.0.1:7077` (REST API at `http://127.0.0.1:8080/json/`, status `ALIVE`).
- **Workers:** 2 alive Worker daemons (`SPARK_WORKER_INSTANCES=2`, each allocated 4 cores and 1,536 MB RAM, totaling 8 execution cores).
- **Executor JVMs:** Tasks executed across 4 distinct worker JVM process IDs (`[1373, 1374, 1375, 1378]`).
- **Extension JAR Loading:** `heavy-key-sketch-extension-1.0.0.jar` loaded via `--jars` and registered via `--conf spark.sql.extensions=com.bd06.spark.HeavyKeySketchExtension`.
- **Honest Cluster Scope:** This is a true distributed Spark Standalone deployment executing over socket/RPC layers with real executor JVM boundaries, distinct task slots, and remote shuffle stages on the same physical host under WSL2 Ubuntu, **not** a physical multi-rack cluster. Full registration and execution logs are preserved in `experiments/final_optimization/standalone_cluster_evidence.txt`.

### 5.2 Standalone Equi-Join Benchmark (`N = 200,000`, 8 Partitions, Salt Factor = 8)
Evaluated across all 4 Zipf skews ($s \in \{0.5, 1.0, 1.5, 2.0\}$) comparing Default Spark, Spark 3.5 AQE Skew Join, Predictor-Salted, and Oracle-Salted (`experiments/final_optimization/standalone_join_results.csv`):

| Skew ($s$) | Strategy | Wall Time (s) | Max/Median Task Time Ratio | Shuffle Bytes Read | Total Shuffle Bytes | Skew Reduction vs Default |
|---|---|---:|---:|---:|---:|---:|
| 0.5 | Default | 0.4457 | 4.635 | 1,387,622 | 2,775,244 | Baseline |
| 0.5 | AQE Skew Join | 0.4172 | 3.439 | 1,389,865 | 2,779,730 | -25.8% |
| 0.5 | **Predictor-Salted** | 0.6270 | **2.607** | 1,488,486 | 2,976,972 | **-43.8%** |
| 0.5 | Oracle-Salted | 0.3618 | 2.337 | 1,503,433 | 3,006,866 | -49.6% |
| 1.0 | Default | 0.2951 | 3.185 | 1,186,714 | 2,373,428 | Baseline |
| 1.0 | AQE Skew Join | 0.3087 | 3.255 | 1,186,713 | 2,373,426 | +2.2% |
| 1.0 | **Predictor-Salted** | 0.3012 | **1.866** | 1,698,798 | 3,397,596 | **-41.4%** |
| 1.0 | Oracle-Salted | 0.3063 | 1.837 | 1,709,033 | 3,418,066 | -42.3% |
| 1.5 | Default | 0.2353 | 5.838 | 489,868 | 979,736 | Baseline |
| 1.5 | AQE Skew Join | 0.3270 | 5.500 | 489,291 | 978,582 | -5.8% |
| 1.5 | **Predictor-Salted** | 0.2774 | **2.248** | 1,158,335 | 2,316,670 | **-61.5%** |
| 1.5 | Oracle-Salted | 0.2605 | 1.964 | 1,158,335 | 2,316,670 | -66.4% |
| 2.0 | Default | 0.1993 | 6.500 | 167,444 | 334,888 | Baseline |
| 2.0 | AQE Skew Join | 0.2978 | 5.431 | 167,881 | 335,762 | -16.4% |
| 2.0 | **Predictor-Salted** | 0.2851 | **2.087** | 692,019 | 1,384,038 | **-67.9%** |
| 2.0 | Oracle-Salted | 0.2821 | 2.383 | 692,019 | 1,384,038 | -63.3% |

**Key Standalone Finding:** At severe skew ($s=2.0$), default Spark hash partitioning produces severe reducer stragglers ($\max/\text{median} = 6.500\times$). Reactive AQE reduces this ratio to $5.431\times$, but Predictor-Salted execution dramatically drops it to **$2.087\times$ (a 67.9% reduction in task runtime skew)** by distributing heavy keys across all 8 reducer partitions before shuffle materialization.

### 5.3 Standalone GroupBy Benchmark (`N = 200,000`, 8 Partitions)
Evaluated across Default, BPAG (documented approximation), Predictor-Salted, Oracle-Salted, and AQE (`experiments/final_optimization/standalone_groupby_results.csv`):

| Skew ($s$) | Strategy | Wall Time (s) | Max/Median Task Ratio | Total Shuffle Bytes | Precision | Recall | F1 |
|---|---|---:|---:|---:|---:|---:|---:|
| 0.5 | Default | 0.4358 | 1.580 | 838,938 | - | - | - |
| 0.5 | BPAG | 0.5114 | 1.765 | 1,356,047 | - | - | - |
| 0.5 | **Predictor-Salted** | **0.3745** | **1.572** | 1,578,716 | 0.9524 | 0.8163 | 0.8791 |
| 0.5 | Oracle-Salted | 0.3381 | 1.390 | 1,602,233 | - | - | - |
| 0.5 | AQE | 0.3866 | 1.547 | 837,064 | - | - | - |
| 1.0 | Default | 0.1761 | 1.682 | 589,432 | - | - | - |
| 1.0 | BPAG | 0.2420 | 1.566 | 1,054,913 | - | - | - |
| 1.0 | **Predictor-Salted** | 0.2760 | 2.281 | 1,316,495 | 0.9900 | 0.8839 | 0.9340 |
| 1.0 | Oracle-Salted | 0.3084 | 1.762 | 1,347,029 | - | - | - |
| 1.0 | AQE | 0.1756 | 1.648 | 588,582 | - | - | - |
| 1.5 | Default | 0.1295 | 2.006 | 174,390 | - | - | - |
| 1.5 | BPAG | 0.2229 | 1.994 | 339,990 | - | - | - |
| 1.5 | **Predictor-Salted** | 0.2126 | **1.600** | 430,548 | 1.0000 | 1.0000 | 1.0000 |
| 1.5 | Oracle-Salted | 0.2292 | 1.934 | 430,721 | - | - | - |
| 1.5 | AQE | 0.1726 | 1.367 | 174,466 | - | - | - |
| 2.0 | Default | 0.1164 | 2.077 | 49,478 | - | - | - |
| 2.0 | BPAG | 0.1707 | 1.726 | 94,886 | - | - | - |
| 2.0 | **Predictor-Salted** | 0.2436 | **1.640** | 116,284 | 1.0000 | 1.0000 | 1.0000 |
| 2.0 | Oracle-Salted | 0.1843 | 1.667 | 116,306 | - | - | - |
| 2.0 | AQE | 0.1287 | 1.533 | 49,148 | - | - | - |

At $s \ge 1.5$, Predictor-Salted execution reduces the max/median task time ratio from $2.01–2.08\times$ down to **$1.60–1.64\times$**, while achieving **perfect Precision (1.000), Recall (1.000), and F1 (1.000)**.

### 5.4 Standalone Scaled TPC-DS SF=0.1 (`288,464` rows, `1,800` items)
Executed directly against the Standalone cluster across all 4 skews (`experiments/final_optimization/standalone_tpcds_sf01_results.csv`):
- **Precision, Recall, F1:** **`1.000` across all 4 skew levels ($s \in \{0.5, 1.0, 1.5, 2.0\}$)**.
- **Correctness:** Verified 100% identical aggregate row counts and sums between Default and Predictor-Salted execution (`correctness = True`).
- **Task Skew Mitigation:** At $s=0.5$, max/median task runtime ratio decreased from $2.226\times$ (Default) to **$1.933\times$** (Predictor-Salted).

### 5.5 Adaptive Selective-Salting Investigation & Before/After Results
**Discovered Weakness:** In the initial standalone benchmark (`standalone_join_results.csv`), fixed-factor (`SALT_FACTOR=8`) Predictor-Salted Join reduced task skew across all four Zipf skews, **but increased total wall-clock runtime** at every skew level (`s=0.5`: `0.627s` vs Default `0.446s`; `s=2.0`: `0.285s` vs Default `0.199s`). Root-cause analysis (`experiments/final_optimization/BENCHMARK_DESIGN_REVIEW.md`) identified three causes:
1. **Right-Side Replication Overhead:** Salting a join replicates every dimension-side heavy-key row `8×`. At `s=0.5`, 42 keys were salted, multiplying shuffle bytes; at `s=2.0`, shuffle bytes increased **4.14×** (`1,387,642 B` vs `334,834 B`).
2. **No Bypass at Low Skew:** Salting was applied unconditionally even when predicted heavy-key load (`skew_score`) was too small (`0.0804` at `s=0.5`) to amortize two-phase aggregation and replication overhead.
3. **Unbounded Key Set:** At `s=1.0`, `100` keys passed the threshold and were all replicated `8×`.

**Implemented Fix (`src/python/salting/adaptive_salting.py`):** Implemented `AdaptiveSaltingPolicy` plus native Spark 3.5.4 DataFrame helpers (`build_adaptive_salted_df()`, `build_adaptive_replicated_dim_df()`) using **prediction-time information only** (no Oracle/ground-truth leakage, no hardcoded Zipf parameters):
- **Bypass Gate:** Bypasses salting when `skew_score < min_skew_score` (`0.15`), falling back cleanly to unsalted execution.
- **Confidence Pruning:** Filters out low-confidence predictions (`confidence_score < 0.40`).
- **Top-N Cap & Actual Per-Key Proportional Salt Factors in Spark:** Caps salted keys at `max_keys_to_salt = 20`, scales per-key salt factor by $\max(2, \text{round}(S_{\max} \cdot \sqrt{f / f_{\max}}))$, and applies a Spark SQL `create_map` + `pmod` / `sequence` expression so each predicted key uses its own factor (e.g., at `s=2.0`: `key_0:8, key_1:4, key_2:3, key_3:2, key_4:2`) while non-predicted and `NULL` keys remain unsalted/unreplicated.
- Verified with **28 unit tests** in `tests/test_adaptive_salting.py` (`25` pure-Python + `3` live Spark 3.5.4 DataFrame tests in WSL2) and a **44-row smoke test** (`remediation_smoke_results.csv`, `N=10,000`, `44/44` correct).

**Before/After Controlled Standalone Results (`Spark 3.5.4`, `N = 200,000`, `3 repeats`, `remediation_adaptive_benchmark_results.csv`, `44/44` correct; historical run preserved in `adaptive_benchmark_results.csv`):**

| Skew ($s$) | Workload | Default (s) | Predictor-Fixed (s) | Predictor-Adaptive (s) | Fixed Skew Ratio | Adaptive Skew Ratio | Fixed Shuffle (B) | Adaptive Shuffle (B) | Adaptive Action (Spark Factors) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| 0.5 | GroupBy | 0.366 ±0.101 | 0.335 ±0.023 | **0.173 ±0.014** | 1.62 | **1.60** | 1,576,944 | **837,646 (-46.9%)** | **Bypassed** (`0` keys) |
| 0.5 | Join | 0.469 ±0.046 | 0.384 ±0.079 | **0.287 ±0.040** | 2.65 | 3.25 | 2,978,068 | **2,775,232 (-6.8%)** | **Bypassed** (`0` keys) |
| 1.0 | GroupBy | 0.171 ±0.020 | **0.258 ±0.017** | 0.262 ±0.037 | **1.64** | 2.27 | 1,316,739 | **1,057,748 (-19.7%)** | Salted `20` (`2–8`) |
| 1.0 | Join | 0.254 ±0.010 | **0.288 ±0.003** | 0.327 ±0.061 | **1.97** | 2.49 | 3,401,206 | **2,691,110 (-20.9%)** | Salted `20` (`2–8`) |
| 1.5 | GroupBy | 0.115 ±0.002 | 0.208 ±0.021 | **0.207 ±0.016** | **2.13** | 2.16 | 430,880 | **352,242 (-18.3%)** | Salted `20` (`2–8`) |
| 1.5 | Join | 0.213 ±0.027 | 0.253 ±0.014 | **0.248 ±0.010** | **1.78** | 2.14 | 2,315,126 | **2,000,096 (-13.6%)** | Salted `20` (`2–8`) |
| 2.0 | GroupBy | 0.110 ±0.013 | 0.187 ±0.018 | **0.180 ±0.013** | **2.20** | 2.24 | 115,771 | **102,358 (-11.6%)** | Salted `8` (`2–8`, `key_0:8, key_1:4, key_2:3`) |
| 2.0 | Join | 0.197 ±0.011 | **0.287 ±0.034** | 0.311 ±0.012 | **2.05** | 2.70 | 1,387,484 | **1,283,386 (-7.5%)** | Salted `8` (`2–8`, `key_0:8, key_1:4, key_2:3`) |

**Honest Interpretation:**
- At **`s=0.5` (low skew)**, `AdaptiveSaltingPolicy` detects low skew (`skew_score = 0.0804 < 0.15`) and **bypasses** salting, beating Default in both GroupBy (`0.173s` vs `0.366s`) and Join (`0.287s` vs `0.469s`) while cutting GroupBy shuffle bytes by `46.9%` vs. fixed salting.
- Across **`s=1.0, 1.5, 2.0`**, per-key proportional Spark salting reduces shuffle bytes below fixed-8 salting on every workload (`-11.6% to -19.7%` GroupBy; `-7.5% to -20.9%` Join) and lowers Join task skew vs. Default (`2.49–2.70` vs `3.05–7.19`).
- **Negative Runtime Result at Small Scale:** At `N=200,000` with `s=1.0, 1.5, 2.0`, **neither Fixed nor Adaptive salting beats Default in wall-clock runtime** (`0.248–0.327s` vs Default `0.197–0.254s` Join; `0.180–0.262s` vs `0.110–0.171s` GroupBy). At sub-second stage times (~`0.11–0.25s`), dimension-side replication and two-phase aggregation cost more than the straggler savings.

---

## 6. Big Data Curriculum Alignment & Syllabus Mapping

This project directly operationalizes the core concepts of the Big Data Computing curriculum. Detailed references are in [docs/SYLLABUS_MAPPING.md](docs/SYLLABUS_MAPPING.md) and [docs/VIVA_PREPARATION.md](docs/VIVA_PREPARATION.md):
- **Unit 1 (Partitioner & Data Skew):** Contrasts Spark's default Murmur3/hash partitioning against BPAG sample-based partitioning (`src/python/bpag/bpag_partitioner.py`) and adaptive selective salting (`src/python/salting/adaptive_salting.py`), demonstrating how power-law distributions create reducer stragglers and the shuffle-cost vs. task-balance trade-off.
- **Unit 2 (DAG, Stages & Shuffling):** Instruments Spark execution using `StageMetricsCollector.scala` to extract internal `TaskMetrics` (`executorRunTime`, `shuffleReadMetrics`, `shuffleWriteMetrics`), quantitatively evaluating how shuffle boundaries and reducer skews impact stage completion time.
- **Unit 3 (Spark SQL & Catalyst Extensions):** Implements a native Scala Spark SQL extension (`HeavyKeySketchExtension.scala`) that registers `HeavyKeyOptimizerRule` into Spark Catalyst, combining flat 1-D `CountMinSketch`, `HyperLogLog`, and `ReservoirSampler` to pre-compute heavy-key statistics during scan time prior to shuffle.

---

## 7. Rigorous Rubric Compliance Matrix & BPAG Fidelity

Each rubric requirement is categorized strictly under **(A) Implemented**, **(B) Experimentally Verified**, **(C) Partially Reproduced**, and **(D) Limitation / Not Possible** in [docs/RUBRIC_COMPLIANCE_MATRIX.md](docs/RUBRIC_COMPLIANCE_MATRIX.md) and [docs/BPAG_FIDELITY_AUDIT.md](docs/BPAG_FIDELITY_AUDIT.md):
1. **BPAG Sampling/Partitioning (C — Partially Reproduced):** Step-size sampling, HWK/LWK split, HWKP round-robin/least-loaded, and LWKP CRC32 routing implemented from public abstract/metadata. Exact step formulas, adaptive monitoring frequency, and Spark 2.4.8 `ShuffleManager` hooks are unavailable behind the Springer paywall (**D**).
2. **Spark SQL Extension in Scala (A, B):** Native Scala extension JAR (`heavy-key-sketch-extension-1.0.0.jar`) compiled with Maven (`5/5` tests), verified on Spark 3.5.4 Driver and Standalone Workers.
3. **Sketch Size vs. Accuracy Tuning (A, B):** 60-configuration Pareto analysis across CMS width/depth, HLL precision, and Reservoir size.
4. **Precision/Recall & Overhead (A, B, D):** `<5%` scan overhead achieved **only on pure JVM Parquet** in specific configs (`2.33%` median at `s=0.5` full stream, `1.84%–3.40%` at `s=1.5, 2.0` stride-4); Python does **not** meet `<5%` on full streams (**D**).
5. **Salting Performance Gain (A, B, D):** Join task skew reduced by `60.8%–63.8%` at `s=1.5, 2.0`; `AdaptiveSaltingPolicy` eliminates the `s=0.5` regression via bypass; small-N (`200k`) Join wall time remains slower than Default due to replication shuffle cost (**D**).
6. **TPC-DS with Zipf Skew (A, B, D):** 288,464 rows `store_sales` at `SF=0.1` via DuckDB `dsdgen` executed on Standalone Cluster (`F1=1.000`, `correctness=True`); limited to `SF=0.1` (**D**).
7. **Spark 3.5 Standalone Cluster (B, D):** Live 2-worker standalone cluster on `spark://127.0.0.1:7077` verified across 4 worker JVM PIDs; same-host WSL2 topology (**D**).
8. **Baselines (Default, AQE, BPAG) (A, B):** Direct head-to-head standalone comparison on identical cached data (`Default`, `AQE`, `BPAG`, `Predictor-Fixed`, `Predictor-Adaptive`, and `Oracle` upper bound).
9. **Metrics (A, B):** Wall time (`mean ± std`), max/median task ratio, and shuffle bytes collected via `StageMetricsCollector`.
10. **Integrated Evaluation (A, B):** Heavy-key precision, recall, top-K overlap, scan overhead, and stage time reported transparently without discarding unfavorable runs.

---

## 8. Limitations, Reproducibility & Verification

- **Cluster Mode Disclosure:** The Spark 3.5.4 Standalone cluster executed with 1 Master and 2 Worker processes on the same physical host under WSL2 Ubuntu. It is a genuine distributed standalone cluster configuration, but not a physical multi-rack deployment.
- **BPAG Approximation:** `src/python/bpag/bpag_partitioner.py` is explicitly audited as a **partial approximation** from public Springer metadata ([docs/BPAG_FIDELITY_AUDIT.md](docs/BPAG_FIDELITY_AUDIT.md)).
- **Tests Passing:** **`100/100` non-Spark Python tests** passing on Windows (`pytest tests/ -q`), **`3/3` live Spark 3.5.4 per-key DataFrame tests** verified in WSL2, and **`5/5` Scala Maven tests** (`mvn -f src/scala/pom.xml test -B`) passing completely.
- **Submission Archive & Preservation:** `Heavy_Key_Prediction_Final_Optimized_Submission.zip` verified via `testzip() == None` with no virtual environments, git metadata, caches, or secrets. All historical reports, original CSVs, and prior commits remain preserved; `master` remains untouched at `f9e08a1`.
