# Real-World Experiment Methodology (NYC Yellow Taxi Oct 2026)

## 1. Objective
Validate BD-06's existing streaming sketches, `HeavyKeyPredictor`, `SaltingStrategy`, and `AdaptiveSaltingPolicy` on an unmanipulated, real-world dataset (`4,366,094` NYC Yellow Taxi trips) without modifying existing algorithms or leaking exact full-data counts into the predictor.

## 2. Leakage-Free Experimental Design
We use a deterministic **20% observation / 80% unseen evaluation split** (`sample_stride = 5`):
- **Observation split (`row_idx % 5 == 0`, `873,219` rows per key):** Fed *exclusively* into the streaming sketches (`CountMinSketch`, `HyperLogLog`, Algorithm-L `ReservoirSampler`).
- **Evaluation split (`row_idx % 5 != 0`, `3,492,875` rows per key):** Exact frequencies are counted *solely* for post-hoc ground-truth evaluation (`precision`, `recall`, `F1`, `top10_jaccard`) and partition-load simulation.

**Zero oracle leakage:** `HeavyKeyPredictor` and `AdaptiveSaltingPolicy` never see exact counts or evaluation-split rows.

## 3. Existing Algorithm Configuration
Reused directly from `src/python/` without duplicating implementations:
- **`CountMinSketch`:** `width = 4096`, `depth = 5`, `seed = 42` (`43` for `DO`), nominal `163,840` B.
- **`HyperLogLog`:** `precision = 12` (`m = 4,096` registers), nominal `4,096` B.
- **`ReservoirSampler` (Algorithm L):** `size = 1024`, nominal `59,392` B (`58` B/item).
- **`HeavyKeyPredictor`:** `alpha = 5.0` → key is heavy if $\hat{f}(k) \ge 5.0 \cdot (N_{\text{obs}} / \hat{C}_{\text{HLL}})$.
- **`SaltingStrategy` (Fixed):** `salt_factor = 8` on all predicted heavy keys.
- **`AdaptiveSaltingPolicy`:** `min_confidence = 0.40`, `min_skew_score = 0.15`, `max_keys_to_salt = 20`, `base_salt_factor = 8`.

## 4. Partition Simulation vs. Spark Execution
- **Python partition-load simulation:** Evaluates `Default`, `Fixed_Salting`, and `Adaptive_Salting` across `8` MD5-hash partitions on the unseen `80%` evaluation split (`3,492,875` rows), clearly tagged `python_partition_simulation_not_spark`.
- **Spark `3.5.4` Standalone benchmark:** **Status = `NOT RUN`** because WSL2 `.venv-wsl` is currently absent and Windows Python does not have `pyspark`. We do **not** present the Python simulation as a Spark benchmark.

## 5. Reproducibility
```powershell
python experiments\real_world\nyc_taxi_experiment.py `
  --parquet data\real_world\nyc_taxi\yellow_tripdata_2026-10.parquet `
  --zones data\real_world\nyc_taxi\taxi_zone_lookup.csv `
  --out-dir results\real_world\nyc_taxi
```
