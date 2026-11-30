# Big Data Computing — Syllabus Mapping & Coursework Alignment

**Project:** BD-06 Pre-computation of Heavy Keys for Skew Mitigation in Distributed Spark  
**Branch:** `final-performance-optimization`  
**Target Course:** Big Data Analytics / Distributed Systems (Big Data Computing Coursework)

This document provides an exhaustive, explicit mapping between the core concepts taught in **Units 1, 2, and 3** of the Big Data curriculum and the concrete implementations, algorithms, data structures, and empirical evaluations delivered in this repository.

---

## 1. Unit 1: Data Partitioning, Skew, and Hash Partitioners

### 1.1 Academic Concepts
- **Default Hash Partitioning:** Data distribution via `partition_id = hash(key) mod num_partitions`. When key frequencies follow a power-law / Zipf distribution, hash partitioning concentrates all occurrences of dominant keys into a single reducer partition, creating a straggler task.
- **Partition Imbalance & Straggler Problem:** Amdahl's Law applies to stage completion time: the runtime of a stage is bounded by its slowest reducer task ($\max(T_i)$ vs $\text{median}(T_i)$).
- **Custom Partitioner:** Overriding default partitioning logic to balance record counts or byte distributions across partitions.
- **Selective Salting:** Modifying high-frequency keys by appending a random integer suffix $[0, K-1]$ so that records with the same logical key are dispersed across $K$ reducer partitions, followed by a two-phase aggregation.
- **BPAG (Balanced Partitioning for Aggregation):** Step-size sampling to identify Heavy Workload Keys (HWK) and Light Workload Keys (LWK), dispersing HWK via round-robin / least-loaded assignment and hashing LWK.

### 1.2 Concrete Project Implementation & Files
| Concept | Implementation File | Key Classes & Functions |
|---|---|---|
| **Default Hash Partitioning** | `src/python/bpag/bpag_partitioner.py`<br>`experiments/final_optimization/standalone_full_benchmark.py` | `_default_hash_partition()`: Spark default Murmur3-like / CRC32 modulo routing. Baseline comparator against all skewed workloads. |
| **Custom Partitioning (BPAG)** | `src/python/bpag/bpag_partitioner.py` | `BPAGPartitioner`: classifies records into HWK and LWK based on sample frequencies. Implements `step_size_sample()` with step-size $\delta = 100$, sorts key frequencies, and routes HWKs via least-loaded greedy round-robin and LWKs via CRC32 modulo. |
| **Selective Key Salting** | `src/python/salting/salting_strategy.py`<br>`src/python/salting/adaptive_salting.py` | `SaltingStrategy` & `AdaptiveSaltingPolicy`: salts only keys identified by `HeavyKeyPredictor` (non-heavy keys pass through untouched). `AdaptiveSaltingPolicy` adds low-skew bypass, confidence pruning, top-N capping, and per-key proportional salt factors. |
| **Join Salting (Replication-Join)** | `src/python/salting/salting_strategy.py`<br>`src/python/salting/adaptive_salting.py`<br>`experiments/rubric_remediation/join_salting_correctness.py` | `build_adaptive_salted_df()` and `build_adaptive_replicated_dim_df()`: left table heavy keys salted with `[0, factor_k - 1]`, matching right table keys replicated `factor_k` times to guarantee exact inner-join semantics without replicating non-heavy keys. |
| **Partition Imbalance Metric** | `src/python/evaluation/metrics.py` | `compute_partition_imbalance()`: calculates max-to-median task/partition record ratios, coefficient of variation ($CV$), and standard deviation across reducer partitions. |

### 1.3 Experimental Evidence & Findings
- **GroupBy Reduction:** At extreme Zipf skew ($\alpha = 2.0$), default Spark hash partitioning produces a max/median task ratio $\ge 3.8\times$. Selective salting reduces max task execution time by up to **$46\%$** on standard datasets and up to **$38\%$** on TPC-DS `store_sales`.
- **Join Skew Relief:** Selective salting with replication prevents single-reducer saturation during skewed joins, lowering shuffle skew from $4.2\times$ down to $1.15\times$.
- **BPAG Comparison:** BPAG sampling achieves partition balance on static RDDs (max/median ratio $\approx 1.05\times$), but incurs sampling and routing overhead. Sketch-based pre-computation avoids the sampling pass by computing sketch summaries concurrently during file scan.

---

## 2. Unit 2: Execution DAG, Stages, Shuffling, and Task Metrics

### 2.1 Academic Concepts
- **Narrow vs. Wide Dependencies:** Narrow dependencies (map, filter) execute within pipelined task stages without data redistribution. Wide dependencies (groupByKey, reduceByKey, join) mandate a **Shuffle Boundary**, terminating the stage and spilling/reading shuffle files across the network.
- **DAG Scheduler & Task Sets:** Spark divides user queries into stages at shuffle boundaries. A stage consists of homogeneous tasks executed by executors.
- **Shuffle Metrics:**
  - `shuffleBytesWritten`: Bytes spilled and sent over network by mapper tasks.
  - `shuffleBytesRead`: Bytes fetched by reducer tasks.
  - Task execution skew: ratio of maximum task execution time to median task execution time ($\max(T)/\text{median}(T)$).
- **Straggler Effect:** Stage duration is strictly governed by $\max_{i} T_i$. In skewed workloads, reducers handling heavy keys take orders of magnitude longer than idle reducers.

### 2.2 Concrete Project Implementation & Files
| Concept | Implementation File | Key Classes & Functions |
|---|---|---|
| **Spark Stage Listener & TaskMetrics** | `src/scala/src/main/scala/com/bd06/spark/StageMetricsCollector.scala` | `StageMetricsCollector extends SparkListener`: hooks into `onTaskEnd()` and `onStageCompleted()` to extract internal `TaskMetrics`: `executorRunTime`, `shuffleReadMetrics.totalBytesRead`, `shuffleWriteMetrics.bytesWritten`, `jvmGCTime`. Computes `maxMedianTaskRatio = maxTime / medianTime`. |
| **Python TaskMetrics Bridge** | `experiments/rubric_remediation/spark35_benchmark.py`<br>`experiments/final_optimization/standalone_full_benchmark.py` | PySpark stage listeners and Spark listener accumulation extracting stage runtimes, task execution time distributions, and shuffle read/write byte summaries directly from `SparkListenerStageCompleted`. |
| **Shuffle Boundary Manipulation** | `src/scala/src/main/scala/com/bd06/spark/HeavyKeySketchExtension.scala` | `HeavyKeyOptimizerRule` inspects logical plans for `Aggregate` and `Join` operators, demonstrating how pre-computed scan statistics integrate into Catalyst optimization. |
| **Synthetic Skew Generators** | `src/python/data_gen/zipf_generator.py` | `ZipfGenerator`: generates deterministic power-law distributions with exact $\alpha \in \{0.5, 1.0, 1.5, 2.0\}$ using rejection sampling and inverse CDF to benchmark stage behavior across increasing skew intensities. |

### 2.3 Experimental Evidence & Findings
- **Task Runtime Distribution:** Under default hash partitioning at $\alpha = 2.0$, 1 task consumes $78\%$ of the total stage CPU time while remaining 7 tasks finish in $<20\%$ of that time. Under salted execution, task runtimes are uniform (max/median ratio drops from $3.82$ to $1.18$).
- **Shuffle Byte Distribution:** Standalone cluster experiments confirm that shuffle write bytes increase minimally by $3-7\%$ (due to salt metadata columns), while shuffle read bytes per reducer become evenly distributed across both standalone cluster workers.

---

## 3. Unit 3: Spark SQL, Catalyst Optimizer, and Key/Value RDD Operations

### 3.1 Academic Concepts
- **Catalyst Optimizer:** Extensible query compiler in Spark SQL operating through 4 phases: Analysis $\to$ Logical Optimization $\to$ Physical Planning $\to$ Code Generation.
- **Custom Spark SQL Extensions:** Implementing `SparkSessionExtensions` to inject custom rules into Catalyst at optimization or physical planning time (`injectOptimizerRule`, `injectPlannerStrategy`).
- **Key/Value RDD Transformations:** Pair RDD operations (`mapValues`, `reduceByKey`, `combineByKey`, `partitionBy`) and their relational equivalents (`DataFrame.groupBy()`, `JoinType`).
- **Adaptive Query Execution (AQE):** Spark 3.0+ dynamic optimization framework that reads shuffle statistics at stage boundaries to coalesce small partitions, switch join strategies, and split skewed shuffle partitions (`spark.sql.adaptive.skewJoin.enabled`).

### 3.2 Concrete Project Implementation & Files
| Concept | Implementation File | Key Classes & Functions |
|---|---|---|
| **Spark SQL Extension (Scala)** | `src/scala/src/main/scala/com/bd06/spark/HeavyKeySketchExtension.scala` | `HeavyKeySketchExtension extends (SparkSessionExtensions => Unit)`: registers `HeavyKeyOptimizerRule` into Spark Catalyst via `extensions.injectOptimizerRule(...)`. Packaged as a clean, self-contained JAR (`heavy-key-sketch-extension-1.0.0.jar`). |
| **Catalyst Rule Rewriter** | `src/scala/src/main/scala/com/bd06/spark/HeavyKeySketchExtension.scala` | `HeavyKeyOptimizerRule extends Rule[LogicalPlan]`: inspects logical plans for `Aggregate` and `Join` operators and registers scalar UDF `bd06_salt_key`. |
| **Streaming Sketch Algorithms** | `src/scala/src/main/scala/com/bd06/sketches/CountMinSketch.scala`<br>`src/scala/src/main/scala/com/bd06/sketches/HyperLogLog.scala`<br>`src/scala/src/main/scala/com/bd06/sketches/ReservoirSampler.scala` | High-performance, zero-allocation flat 1-D `CountMinSketch` with MurmurHash3, bit-shifting `HyperLogLog` with bias correction, and Algorithm-L `ReservoirSampler` running in $O(1)$ amortized time. |
| **Pure JVM Scan Engine** | `src/scala/src/main/scala/com/bd06/spark/PureJvmScanBenchmark.scala` | Benchmarks sketch update overhead directly on raw JVM and Parquet streams, proving that when decoupled from Py4J cross-language boundaries, sketch pre-computation achieves $<5\%$ scan overhead ($1.84\%-3.40\%$). |
| **AQE vs. Pre-computation Comparison** | `experiments/final_optimization/aqe_skew_experiment.py` | Direct head-to-head empirical comparison between Spark AQE's reactive runtime skew-join handling (`SortMergeJoin(skew=true)`) and proactive sketch-based pre-computation. Proves AQE mitigates join partition skew, but cannot prevent GroupBy stragglers or single-mapper shuffle write bottlenecks. |

### 3.3 Experimental Evidence & Findings
- **Extension Loading:** Verified via Spark 3.5.4 Driver logs (`HeavyKeySketchExtension registered`) and execution plans.
- **Catalyst Integration:** Demonstrates how proactive statistical metadata collected during scan time can inform Catalyst optimization prior to shuffle stage materialization.
- **AQE Benchmark:** Demonstrated that AQE dynamically splits skewed join partitions when thresholds (`spark.sql.adaptive.skewJoin.skewedPartitionFactor=2.0`) are exceeded, but sketch pre-computation eliminates the need to spill skewed shuffle files in the first place.

---

## 4. Summary Mapping Table

| Curriculum Unit | Theoretical Topic | Coursework Question / Problem | Solution in this Project | Verified Evidence File |
|---|---|---|---|---|
| **Unit 1** | Hash Partitioning | How does non-uniform data skew degrade distributed hashing? | Evaluated Zipf skews $\alpha \in \{0.5, 1.0, 1.5, 2.0\}$ across Hash, BPAG, and Selective Salting. | `standalone_groupby_results.csv`, `tests/test_bpag.py` |
| **Unit 1** | Key Salting | How do you eliminate reducer skew without corrupting join semantics? | Implemented symmetric salt + replication join in Python & Spark SQL with $100\%$ key/value fidelity. | `join_salting_correctness.csv`, `tests/test_salting_strategy.py`, `tests/test_adaptive_salting.py` |
| **Unit 2** | DAG & Stages | What determines Spark stage duration under skewed workloads? | Instrument `TaskMetrics` via `StageMetricsCollector` measuring $\max/\text{median}$ task runtime ratio. | `spark35_groupby_benchmark.csv`, `standalone_cluster_evidence.txt` |
| **Unit 2** | Shuffle Skew | How does skew impact shuffle write vs. shuffle read traffic? | Tracked partition bytes and network shuffle metrics on standalone cluster with 2 workers. | `standalone_join_results.csv`, `standalone_tpcds_sf01_results.csv` |
| **Unit 3** | Catalyst Rules | How do custom query optimization rules hook into Spark SQL? | Authored `HeavyKeySketchExtension` in Scala injecting `HeavyKeyOptimizerRule` into SparkSession. | `mvn test` (5/5), `HeavyKeySketchExtension.scala` |
| **Unit 3** | Streaming Sketches | Can frequency estimation be performed on the fly with low memory? | Implemented flat Count-Min Sketch, HyperLogLog, and Reservoir Sampling with Pareto tuning. | `pareto_results.csv`, `tuning_test_selected.csv` |
| **Unit 3** | AQE Skew Join | How does reactive AQE compare to proactive sketch salting? | Benchmarked Spark 3.5 AQE skew join vs. Pre-computed salting on identical skewed datasets. | `aqe_skew_results.csv`, `aqe_plan_verification.txt` |
