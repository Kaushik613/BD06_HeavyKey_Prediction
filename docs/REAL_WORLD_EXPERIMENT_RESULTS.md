# Real-World Experiment Results — NYC Yellow Taxi (October 2026)

All values below are actual measured outputs produced by `experiments/real_world/nyc_taxi_experiment.py` (Python `3.12.10`, PyArrow `25.0.1`, NumPy `2.4.2`, `mmh3_available = false`).

## 1. Key Frequency Distribution Summary (`results/real_world/nyc_taxi/key_distribution_summary.json`)
| Metric | `PULocationID` | `DOLocationID` |
|---|---:|---:|
| Total / valid rows | `4,366,094` | `4,366,094` |
| Nulls / invalid IDs | `0` / `0` | `0` / `0` |
| Distinct valid keys | `260` | `260` |
| Mean / median frequency | `16,792.67` / `788.0` | `16,792.67` / `1,760.0` |
| Std dev / max frequency | `36,205.84` / `203,041` | `32,369.24` / `182,551` |
| Max / mean ratio | `12.0910` | `10.8709` |
| Top-1 / Top-5 / Top-10 share | `4.65%` / `19.34%` / `33.18%` | `4.18%` / `16.92%` / `29.55%` |
| **Gini coefficient** | **`0.8221`** | **`0.7760`** |
| Heavy keys (`α = 5 / 3 / 2`) | `22` / `35` / `44` | `18` / `31` / `45` |

### Top 5 Zones
- **Pickup (`top_pickup_zones.csv`):** `237` Upper East Side South (`203,041`, `4.65%`), `236` Upper East Side North (`181,329`, `4.15%`), `161` Midtown Center (`172,034`, `3.94%`), `132` JFK Airport (`152,278`, `3.49%`), `142` Lincoln Square East (`135,647`, `3.11%`).
- **Drop-off (`top_dropoff_zones.csv`):** `236` Upper East Side North (`182,551`, `4.18%`), `237` Upper East Side South (`180,953`, `4.14%`), `161` Midtown Center (`143,342`, `3.28%`), `142` Lincoln Square East (`117,578`, `2.69%`), `230` Times Sq/Theatre District (`114,187`, `2.62%`).

## 2. Sketch Heavy-Key Prediction Results (`results/real_world/nyc_taxi/sketch_prediction_results.json`)
20% observation split (`873,219` rows) → 80% unseen evaluation split (`3,492,875` rows), `α = 5.0`, nominal sketch memory `227,328` B (`222.0 KiB`):

| Key | HLL Est. (Error) | True Heavy (Eval) | Predicted | TP / FP / FN | Precision | Recall | F1 | Top-10 Jaccard | Adaptive Decision |
|---|---:|---:|---:|---|---:|---:|---:|---:|---|
| `PULocationID` | `256.89` (`1.20%`) | `22` | `21` | `21 / 0 / 1` | **`1.0000`** | **`0.9545`** | **`0.9767`** | **`1.0000`** | Salted `20` keys (cap reached, factors `5–8`, `skew_score=0.5870`) |
| `DOLocationID` | `256.89` (`1.20%`) | `18` | `18` | `18 / 0 / 0` | **`1.0000`** | **`1.0000`** | **`1.0000`** | **`1.0000`** | Salted `18` keys (factors `6–8`, `skew_score=0.4675`) |

*Note on high accuracy:* Because `PULocationID` and `DOLocationID` have only `260` distinct valid zones (smaller than `reservoir_size = 1024`), heavy keys are captured reliably even in a 20% sample.

## 3. Partition-Load Simulation (`results/real_world/nyc_taxi/partition_simulation_results.csv`)
**Execution mode:** `python_partition_simulation_not_spark` (`8` MD5 hash partitions over `3,492,875` unseen eval rows):

| Key | Strategy | Keys Salted | Max Load | Min Load | Imbalance Ratio | Load CV |
|---|---|---:|---:|---:|---:|---:|
| `PULocationID` | Default | `0` | `655,340` | `205,870` | `1.5010` | `0.4060` |
| `PULocationID` | Fixed Salting (`S=8`) | `21` | `540,932` | `273,824` | `1.2389` | `0.2184` |
| `PULocationID` | Adaptive Salting | `20` | **`534,909`** | `327,895` | **`1.2251`** | **`0.1633`** |
| `DOLocationID` | Default | `0` | `671,298` | `218,583` | `1.5375` | `0.4192` |
| `DOLocationID` | Fixed Salting (`S=8`) | `18` | **`577,330`** | `337,706` | **`1.3223`** | `0.2176` |
| `DOLocationID` | Adaptive Salting | `18` | `583,306` | `355,816` | `1.3360` | **`0.2043`** |

## 4. Spark `3.5.4` Standalone Real-World Benchmark
**Status: `NOT RUN`.**  
WSL2 Ubuntu contains `$HOME/tools/spark-3.5.4-bin-hadoop3`, but `/mnt/d/BD06_HeavyKey_Prediction/.venv-wsl/bin/python` is currently absent, and Windows Python lacks `pyspark`. No Spark runtime, shuffle-byte, or task-skew metrics are claimed for NYC Yellow Taxi.
