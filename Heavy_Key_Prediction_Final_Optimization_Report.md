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

## 5. Limitations, Reproducibility & Verification

- **Cluster Mode Limitation:** All Spark 3.5.4 benchmarks executed in `local[*]` mode on a single machine, not a multi-node distributed cluster.
- **BPAG Approximation:** `src/python/bpag/bpag_partitioner.py` remains explicitly documented as an approximation from public Springer metadata (`docs/BPAG_REPRODUCTION_NOTES.md`).
- **Tests:** `75/75` Python pytest tests (`.\.venv\Scripts\python.exe -m pytest tests/ -q`) and `5/5` Scala Maven tests (`mvn -f src/scala/pom.xml test -B`) pass.
