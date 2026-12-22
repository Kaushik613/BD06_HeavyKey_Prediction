# Real-World Dataset Integration Audit — NYC Yellow Taxi (Oct 2026)

## 1. Files Inspected
- `data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet` (`75,037,842` B)
- `data/real_world/nyc_taxi/taxi_zone_lookup.csv` (`12,331` B)
- Existing source modules reused directly: `count_min_sketch.py`, `hyperloglog.py`, `reservoir_sampler.py`, `heavy_key_predictor.py`, `salting_strategy.py`, `adaptive_salting.py`, `metrics.py`.

## 2. Files Created (Zero Existing Files Overwritten or Deleted)
- `experiments/real_world/nyc_taxi_experiment.py`
- `results/real_world/nyc_taxi/dataset_validation.json`
- `results/real_world/nyc_taxi/pickup_frequency.csv`
- `results/real_world/nyc_taxi/dropoff_frequency.csv`
- `results/real_world/nyc_taxi/top_pickup_zones.csv`
- `results/real_world/nyc_taxi/top_dropoff_zones.csv`
- `results/real_world/nyc_taxi/key_distribution_summary.json`
- `results/real_world/nyc_taxi/sketch_prediction_results.json`
- `results/real_world/nyc_taxi/partition_simulation_results.csv`
- `reports/NYC_TAXI_DATASET_VALIDATION.md`
- `reports/REAL_WORLD_DATASET_INTEGRATION_AUDIT.md`
- `docs/NYC_TAXI_DATASET_DOCUMENTATION.md`
- `docs/REAL_WORLD_EXPERIMENT_METHODOLOGY.md`
- `docs/REAL_WORLD_EXPERIMENT_RESULTS.md`
- `tests/test_nyc_taxi_real_world.py`

## 3. Dependencies & Environment
- Windows Python `3.12.10`: `pyarrow 25.0.1`, `pandas 3.0.0`, `numpy 2.4.2`, `pytest 9.1.1`.
- Missing on Windows Python `3.12`: `mmh3` (existing sketches fall back to built-in `hash()`), `pyspark`.
- WSL2 Ubuntu: Spark `3.5.4` present at `$HOME/tools/spark-3.5.4-bin-hadoop3`, Maven `3.9.9` present, `.venv-wsl` absent.

## 4. Actual Status Summary
| Phase | Status | Evidence |
|---|---|---|
| Phase 1: Dataset Validation | **COMPLETE** | `dataset_validation.json`, `4,366,094` rows, `0` nulls/invalid IDs |
| Phase 2: Key Distribution Profiling | **COMPLETE** | `PULocationID` Gini=`0.8221`, `DOLocationID` Gini=`0.7760` |
| Phase 3: Existing Sketch/Predictor/Salting Integration | **COMPLETE** | Zero-leakage 20/80 split: PU F1=`0.9767`, DO F1=`1.0000` |
| Phase 4–5: Spark `3.5.4` Benchmark | **NOT RUN** | `.venv-wsl` absent; Python partition sim clearly labeled |
| Phase 7: Documentation & Reports | **COMPLETE** | All 5 markdown docs/reports created |
| Phase 8: Focused Tests | **COMPLETE** | See `tests/test_nyc_taxi_real_world.py` |

## 5. Remaining Work & Risks
1. Recreate `.venv-wsl` in WSL2 (`numpy`, `mmh3`, `duckdb`, `pyspark==3.5.4`) and run a Spark `3.5.4` Standalone GroupBy/Join benchmark over `yellow_tripdata_2026-10.parquet` to obtain real Spark runtime and shuffle-byte measurements.
2. Install `mmh3` in Windows Python if deterministic MurmurHash3 parity with Scala is required for local Python reruns.
3. Timestamp outliers (`2009`–`2026-11`) exist in raw TLC data; filter by date range if performing temporal analysis.
