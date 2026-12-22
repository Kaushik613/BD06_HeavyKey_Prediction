# BD-06 Dataset & Experiment Configuration Inventory

This document provides the single authoritative inventory of every dataset, schema, skew parameter, repetition count, and ground-truth definition actually used in the BD-06 experiments.

## 1. Real-World vs. Synthetic Classification

- **Real-world production dataset used?** **No.** No external web-log, e-commerce, or clickstream trace is included or used.
- **Static datasets checked into `data/`?** **No.** `data/raw/`, `data/processed/`, and `data/generated/` contain `.gitkeep` placeholders only. The only binary in `data/` is the cached DuckDB TPC-DS extension (`data/raw/duckdb_ext/v2.0.1/windows_amd64/tpcds.duckdb_extension`, `48.2 MB`).
- **How data is produced:** All datasets are **generated programmatically at runtime** using either:
  1. `ZipfKeyGenerator` (`src/python/data_gen/zipf_generator.py`) with NumPy `default_rng` inverse-CDF sampling ($P(r) \propto 1/r^s$), or
  2. DuckDB's `tpcds` (`dsdgen`) extension (`SF=0.01` and `SF=0.1`) with controlled Zipf skew injected onto `ss_item_sk`.

## 2. Complete Experiment Dataset Matrix

| Experiment Family | Script | Records (`N`) | Distinct Keys (`C`) | Zipf `s` | Partitions / Reps | Schema | Ground-Truth Definition | Raw CSV |
|---|---|---:|---:|---|---|---|---|---|
| **Tuning (Validation + Held-Out Test)** | `experiments/rubric_remediation/tune_sketches.py` | `100,000` | `10,000` (`C_cfg`) | `0.5, 1.0, 1.5, 2.0` | Python-only; 3 held-out seeds (`200, 201, 202`) | `list[str]` (`key_0..key_9999`) | **D2:** `α · N / C_cfg` (`α = 5.0`) | `tuning_validation_results.csv`, `tuning_test_selected.csv` |
| **Python Pipeline Summary** | `experiments/run_experiments.py` | `100,000` | `10,000` (`C_cfg`) | `0.5, 1.0, 1.5, 2.0` | Python-only; `2` runs | `list[str]` | **D2:** `α · N / C_cfg` (`α = 5.0`) | `experiments/results/python_pipeline_summary.csv` |
| **Python Sub-5% Scan** | `experiments/final_optimization/python_sub5_benchmark.py` | `1,000,000` | `10,000` | `0.5, 1.0, 1.5, 2.0` | Strides `1, 4, 8, 16, 32, 64` | `list[str]` | Exact `Counter` (`C_obs`) | `python_sub5_results.csv` |
| **Pure-JVM 2M Parquet Scan** | `experiments/final_optimization/jvm_parquet_2m_benchmark.py` | `2,000,000` | `10,000` | `0.5, 1.0, 1.5, 2.0` | Spark `local[*]`; strides `1, 4`; 2 warmup + 7 trials | Temp Parquet single key col | Sketch output only (no P/R/F1) | `jvm_parquet_2m_results.csv` |
| **Pareto Sweep (60 configs)** | `experiments/final_optimization/pareto_tradeoff.py` | `200,000` | `10,000` | `1.0` | Python-only; 1 run/config | `list[str]` | Exact `Counter` | `pareto_results.csv` |
| **AQE Skew-Join Diagnostic** | `experiments/final_optimization/aqe_skew_experiment.py` | `1,000,000` × `5,000` | `5,000` | `1.5, 2.0` | Spark `local[*]`; `16 KB` skew threshold | Fact + Dim DataFrames | Join row count (`1,000,000`) | `aqe_skew_results.csv` *(rows 6–7 flagged as artifact)* |
| **TPC-DS `SF=0.01`** | `experiments/rubric_remediation/tpcds_experiment.py` | `28,810` (`store_sales`) | `180` (`148` at `s=2.0`) | `0.5, 1.0, 1.5, 2.0` | `8` hash partitions; Python sim | `ss_item_sk` resampled Zipf | Exact `Counter` (`C_obs`) | `tpcds_experiment_results.csv` |
| **TPC-DS `SF=0.1` (Python)** | `experiments/final_optimization/tpcds_scaled_experiment.py` | `288,464` (`store_sales`) | `1,800` items, `10,000` customers | `0.5, 1.0, 1.5, 2.0` | `8` hash partitions; Python sim | `ss_item_sk` resampled Zipf | Exact `Counter` (`C_obs`) | `tpcds_sf01_results.csv` *(W1/W2 share `ss_item_sk` load)* |
| **Standalone Smoke Test** | `experiments/final_optimization/adaptive_benchmark.py` | `10,000` | `500` | `0.5, 1.0, 1.5, 2.0` | Spark `3.5.4` Standalone; `8` parts; `1` rep | Fact `(_row_id, key, _bpag_part)`; Dim `(dim_key, dim_val)` | **D1:** `α · N / C_obs` (`α = 5.0`) | `remediation_smoke_results.csv` |
| **Standalone Adaptive (Final)** | `experiments/final_optimization/adaptive_benchmark.py` | `200,000` | `5,000` | `0.5, 1.0, 1.5, 2.0` | Spark `3.5.4` Standalone (`spark://127.0.0.1:7077`); `8` parts; `1` warmup + `3` reps | Fact `(_row_id, key, _bpag_part)`; Dim `(dim_key, dim_val)` | **D1:** `α · N / C_obs` (`α = 5.0`) | `remediation_adaptive_benchmark_results.csv` |
| **Standalone TPC-DS `SF=0.1`** | `experiments/final_optimization/standalone_full_benchmark.py` | `288,464` (`store_sales`) | `1,800` items | `0.5, 1.0, 1.5, 2.0` | Spark `3.5.4` Standalone; `8` parts; `2` reps | `ss_item_sk` resampled Zipf | **D1:** `α · N / C_obs` (`α = 5.0`) | `standalone_tpcds_sf01_results.csv` |

## 3. D1 vs. D2 Ground-Truth Definitions (Do Not Combine)

- **D2 (`α · N / C_cfg`)**: Uses the **configured** universe cardinality `C_cfg` (e.g., `10,000`). At extreme skew (`s=2.0`), most tail keys are rarely sampled (`C_obs << C_cfg`), so D2 marks many moderate keys as heavy that rarely appear in the `k=1024` reservoir. Result: D2 default F1 = **`0.6546 / 0.7799 / 0.5519 / 0.3360`** (`tuning_test_selected.csv`).
- **D1 (`α · N / C_obs`)**: Uses the **observed** distinct key count `len(Counter(keys))`, matching what the predictor computes (`α · N / HLL_estimate`). At `s=2.0`, only `8` keys exceed threshold. Result: D1 F1 = **`0.8791 / 0.9340 / 1.0000 / 1.0000`** (`remediation_adaptive_benchmark_results.csv`).

## 4. Sketch & Baseline Default Parameters

- **Count-Min Sketch:** `width = 4096`, `depth = 5`, `seed = 42` (nominal `163,840` B).
- **HyperLogLog:** `precision = 12` (`m = 4,096` registers, nominal `4,096` B).
- **Reservoir Sampler (Algorithm L):** `size = 1024` (estimated `59,392` B at `58` B/item).
- **Total nominal sketch footprint:** `227,328` bytes (`222.0 KiB`).
- **Heavy-key threshold multiplier:** `alpha = 5.0`.
- **Fixed salt factor:** `SALT_FACTOR = 8`.
- **Adaptive policy defaults:** `min_confidence = 0.40`, `min_skew_score = 0.15`, `max_keys_to_salt = 20`, `base_salt_factor = 8`.
- **Note on `experiments/configs/default_config.yaml`:** Lists exploratory values (`N = 10,000,000`, `C = 100,000`) and is **not** dynamically loaded by the standalone/remediation scripts.
