# Experiment Plan — BD-06 Heavy-Key Prediction

## 1. Research Questions

1. **RQ1 — Accuracy:** How accurately does the sketch-based predictor identify
   heavy keys (precision, recall, top-k overlap) across different skew levels?
2. **RQ2 — Overhead:** Does the sketch add less than 5% scan overhead?
3. **RQ3 — Performance:** Does salting predicted keys reduce stage time and
   shuffle bytes compared to Default Spark, AQE, and BPAG-style baselines?
4. **RQ4 — Sensitivity:** How do sketch parameters (CMS width/depth, HLL
   precision, reservoir size, threshold α) affect accuracy and overhead?

## 2. Independent Variables

| Variable | Values | Rationale |
|----------|--------|-----------|
| Zipf skew parameter (s) | 0.5, 1.0, 1.5, 2.0 | Low to extreme skew |
| CMS width (w) | 1024, 4096, 16384 | Memory vs. accuracy trade-off |
| CMS depth (d) | 3, 5, 7 | Confidence vs. cost |
| HLL precision (p) | 10, 12, 14 | Cardinality accuracy |
| Reservoir size (k) | 256, 1024, 4096 | Candidate coverage |
| Threshold multiplier (α) | 2.0, 5.0, 10.0 | Sensitivity of heavy-key cutoff |
| Dataset size (N) | 1M, 10M, 100M records | Scale |
| Number of distinct keys (C) | 10K, 100K, 1M | Cardinality |
| Salt factor | 4, 8, 16 | Degree of key redistribution |

## 3. Dependent Variables (Metrics)

| Metric | Measurement Method |
|--------|--------------------|
| Precision | TP / (TP + FP) vs. exact ground truth |
| Recall | TP / (TP + FN) vs. exact ground truth |
| F1 Score | 2 × P × R / (P + R) |
| Top-k Overlap | Jaccard(predicted_top_k, true_top_k), k = 10, 50, 100 |
| Scan Overhead (%) | (T_sketch − T_baseline) / T_baseline × 100 |
| Stage Time (s) | Wall-clock time for join/group-by stage |
| Shuffle Bytes | SparkListener shuffle bytes metrics |
| Peak Sketch Memory (bytes) | sizeof(CMS) + sizeof(HLL) + sizeof(Reservoir) |

## 4. Controlled Variables

- Random seed: fixed at 42 (all generators and hash functions)
- Hardware: same machine for all runs
- Spark configuration: identical JVM heap, executor count, parallelism
- Data schema: identical column types and join/group-by structure
- Key distribution family: Zipf (only s varies)

## 5. Baselines

| ID | Method | Configuration |
|----|--------|---------------|
| B1 | Default Spark | `spark.sql.adaptive.enabled = false` |
| B2 | Spark AQE | `spark.sql.adaptive.enabled = true`, `spark.sql.adaptive.skewJoin.enabled = true` |
| B3 | BPAG-style | Pre-aggregation with fixed partition count; no sketch |
| B4 | **Ours** | CMS + HLL + Reservoir → predict → salt |

## 6. Experiment Matrix

### Experiment 1: Prediction Accuracy vs. Skew Level
- **Goal:** Answer RQ1
- **Vary:** Zipf s ∈ {0.5, 1.0, 1.5, 2.0}
- **Fix:** w=4096, d=5, p=12, k=1024, α=5.0, N=10M, C=100K
- **Measure:** Precision, Recall, F1, Top-k Overlap
- **Runs:** 5 repetitions per configuration (different seeds: 42–46)

### Experiment 2: Scan Overhead
- **Goal:** Answer RQ2
- **Vary:** N ∈ {1M, 10M, 100M}, sketch params at default
- **Fix:** s=1.0, C=100K
- **Measure:** Scan Overhead (%), Peak Sketch Memory
- **Runs:** 10 repetitions (for stable timing)

### Experiment 3: End-to-End Performance (Spark)
- **Goal:** Answer RQ3
- **Vary:** Method ∈ {B1, B2, B3, B4}, Zipf s ∈ {0.5, 1.0, 1.5, 2.0}
- **Fix:** N=10M, C=100K, default sketch params for B4
- **Measure:** Stage Time, Shuffle Bytes
- **Runs:** 5 repetitions per cell

### Experiment 4: Parameter Sensitivity
- **Goal:** Answer RQ4
- **Vary:** One parameter at a time (w, d, p, k, α) — see §2 for ranges
- **Fix:** s=1.0, N=10M, C=100K, other params at default
- **Measure:** Precision, Recall, Scan Overhead
- **Runs:** 3 repetitions per configuration

## 7. Execution Protocol

1. Generate dataset with fixed seed.
2. Record baseline scan time (no sketch).
3. Run sketch-augmented scan; record time and sketch state.
4. Run predictor; record predicted heavy keys + scores.
5. Compute metrics against ground truth.
6. For Spark experiments: run all four methods on the same dataset, record
   SparkListener metrics.
7. Store raw results as CSV in `experiments/results/`.
8. Generate plots and tables in `outputs/`.

## 8. Statistical Reporting

- Report mean ± standard deviation for all metrics.
- Use at least 5 repetitions for accuracy experiments and 10 for timing.
- Report the full distribution (box plots) for timing metrics.
- Do NOT report p-values or significance unless a proper test is run.

## 9. What This Plan Does NOT Cover Yet

- Distributed sketch merging (deferred to Spark integration phase).
- Comparison with more advanced skew-handling techniques (e.g., broadcast join).
- Multi-column key sketching.
- Streaming / incremental re-prediction during the scan.

