# NYC Yellow Taxi (Oct 2026) — Apache Spark 3.5.4 Standalone Benchmark Report

**Dataset:** `data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet` (`4,366,094` rows) joined with `taxi_zone_lookup.csv` (`265` zones)  
**Prediction Source (Zero Leakage):** `results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json` (observation-only deterministic BLAKE2b hash split, ~`20%` of rows; no evaluation ground truth used)  
**Raw Outputs:** `results/real_world/nyc_taxi_spark/{spark_benchmark_results.csv,spark_benchmark_summary.json,spark_cluster_evidence.txt}`  
**Repro Command:** `experiments/real_world/run_nyc_taxi_spark.sh`

---

## 1. Execution Environment & Cluster Verification
- **Apache Spark:** `3.5.4` (`spark-3.5.4-bin-hadoop3`, Standalone Master `spark://127.0.0.1:7077`)
- **Workers:** `2` alive workers (`4` cores, `1,536 MB` RAM each; `spark.executor.cores=2`, `spark.executor.memory=1g`, `spark.cores.max=4`, `spark.driver.memory=2g`)
- **Java:** OpenJDK `17.0.21.1` (Ubuntu WSL2)
- **Python:** `3.12.3` in isolated `.venv-wsl` (`numpy` installed; Windows Python untouched)
- **Host Resources:** `16` vCPUs, `7.4 GiB` RAM (`6.7 GiB` free), same-host WSL2 loopback topology (**not** a physical multi-rack cluster)
- **Extension JAR:** `src/scala/target/heavy-key-sketch-extension-1.0.0.jar` (`StageMetricsCollector` collecting real `TaskMetrics`)
- **Spark Settings:** `spark.sql.shuffle.partitions=8`, `spark.sql.autoBroadcastJoinThreshold=-1`, `spark.sql.adaptive.enabled=false` (to isolate salting vs. unsalted default), `1` warm-up + `3` timed repeats per strategy

---

## 2. Observation-Only Predicted Heavy Keys & Adaptive Factors Used
- **`PULocationID` (`19` keys, `P=1.0000`, `R=0.8636`, `F1=0.9268`):** `236:8, 237:8, 161:7, 132:7, 142:7, 162:6, 79:6, 186:6, 230:6, 138:6, 239:6, 68:6, 234:6, 170:6, 163:6, 141:6, 48:6, 249:5, 140:5`
- **`DOLocationID` (`19` keys, `P=0.9474`, `R=1.0000`, `F1=0.9730`):** `236:8, 237:8, 161:7, 142:6, 239:6, 170:6, 162:6, 230:6, 141:6, 68:6, 79:6, 234:6, 163:6, 238:6, 246:6, 48:6, 263:6, 186:5, 140:6`

---

## 3. Actual Spark 3.5.4 Benchmark Results (`4,366,094` rows, `8` partitions, `3` repeats)

| Key | Workload | Strategy | Wall Time (s) | Task Skew (`max/med`) | Post-Shuffle Part. Imb. | Max Part. Load | Total Shuffle (B) | Correct |
|---|---|---|---:|---:|---:|---:|---:|---|
| `PULocationID` | GroupBy | Default | **`0.588 ±0.183`** | `1.624` | `1.7627` | `962,024` | **`68,322`** | `True` |
| `PULocationID` | GroupBy | Fixed Salting (`S=8`) | `0.762 ±0.082` | `10.360` | **`1.2701`** | `693,196` | `164,736` | `True` |
| `PULocationID` | GroupBy | Adaptive Salting | `0.625 ±0.056` | `10.048` | `1.3500` | `736,763` | `155,640` | `True` |
| `PULocationID` | Join | Default | **`1.436 ±0.163`** | `3.087` | `1.7627` | `962,024` | **`80,195,214`** | `True` |
| `PULocationID` | Join | Fixed Salting (`S=8`) | `1.991 ±0.264` | `1.814` | **`1.2701`** | `693,196` | `102,899,332` | `True` |
| `PULocationID` | Join | Adaptive Salting | `1.853 ±0.142` | **`1.703`** | `1.3500` | `736,763` | `101,344,799` | `True` |
| `DOLocationID` | GroupBy | Default | **`0.506 ±0.085`** | `2.146` | `1.8214` | `994,046` | **`70,196`** | `True` |
| `DOLocationID` | GroupBy | Fixed Salting (`S=8`) | `1.054 ±0.157` | `15.267` | `1.2093` | `659,989` | `164,412` | `True` |
| `DOLocationID` | GroupBy | Adaptive Salting | `0.992 ±0.018` | `18.730` | **`1.2021`** | `656,035` | `153,423` | `True` |
| `DOLocationID` | Join | Default | `1.859 ±0.747` | `3.006` | `1.8214` | `994,046` | **`82,592,358`** | `True` |
| `DOLocationID` | Join | Fixed Salting (`S=8`) | **`1.699 ±0.025`** | **`1.264`** | `1.2093` | `659,989` | `104,243,934` | `True` |
| `DOLocationID` | Join | Adaptive Salting | `2.233 ±0.509` | `1.631` | **`1.2021`** | `656,035` | `102,966,022` | `True` |

*(Exact `max_partition_load` and `raw_times_sec` are in `results/real_world/nyc_taxi_spark/spark_benchmark_results.csv`.)*

---

## 4. Honest Interpretation & Key Findings
1. **Correctness:** **`12 / 12`** strategy×workload×key cells passed exact output checks (`GroupBy`: exact `{key: count}` dict; `Join`: exact row count & `sum(total_amount)` within `$0.05` float rounding tolerance).
2. **Join Task-Skew & Partition-Balance Gains (Real ~80–104 MB Shuffle):**
   - `PULocationID` Join task skew dropped **`3.09 → 1.70` (`-45.0%`)** with Adaptive Salting (`1.81` Fixed).
   - `DOLocationID` Join task skew dropped **`3.01 → 1.26` (`-58.1%`)** with Fixed Salting and **`1.63` (`-45.8%`)** with Adaptive Salting.
   - Post-shuffle partition imbalance dropped from **`1.763 / 1.821`** (Default) to **`1.202–1.350`** (Salted).
3. **Why GroupBy Salting Was Slower & Had High `task_skew` Ratios:**
   - Spark's default partial hash-aggregation already collapses `4.36M` rows to just `260` keys inside mappers (`~68–70 KB` shuffle). Adding two-phase salting increases shuffle to `~153–165 KB`, adds a second shuffle stage, and makes tiny Stage-2 tasks report extreme `max/median` ratios (`10–19×`) due to millisecond-scale scheduling/floor noise.
4. **Adaptive vs. Fixed Salting:**
   - Adaptive reduced total shuffle bytes compared to Fixed on **all 4 workload×key pairs** (`-1.2%` to `-6.7%`) and lowered wall time vs. Fixed on **3 of 4 pairs** (`PU` GroupBy `-18.0%`, `PU` Join `-6.9%`, `DO` GroupBy `-5.9%`).
   - On `DO` Join, Fixed was faster (`1.699s ±0.025s`) while Adaptive had higher run-to-run variance (`2.233s ±0.509s`) on the same-host cluster.
5. **Wall Time vs. Default:** Salting beat Default on wall time in **1 of 4** pairs (`DO` Join Fixed: `1.699s` vs `1.859s`). On `PU` Join (`1.436s` Default vs `1.853s` Adaptive) and both GroupBy runs, Default remained faster because the ~`25%` extra shuffle bytes from salting outweigh the straggler savings at moderate real-world skew (Top-1 key `4.65%` / `4.18%`).

---

## 5. Limitations
- Same-host WSL2 Standalone cluster (2 workers, loopback TCP), not a physical multi-rack cluster.
- `StageMetricsCollector` clamps sub-ms task durations to `1 ms`, inflating `max/median` ratios on tiny GroupBy Stage-2 tasks.
- Only `3` timed repeats per cell; `DO` Join Default (`±0.747s`) and Adaptive (`±0.509s`) exhibit noticeable single-host variance.
- Synthetic, TPC-DS, previous NYC Taxi results, and submission ZIPs were left untouched.
