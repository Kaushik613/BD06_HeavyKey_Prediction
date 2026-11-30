# BD-06 Viva Preparation Guide

**Project:** Sketch-Based Heavy-Key Prediction Before the Shuffle  
**Examiner Questions & Technically Accurate Answers**

---

## 1. Sketch Data Structures

### Q: What is a Count-Min Sketch (CMS) and how does it work?

A Count-Min Sketch is a probabilistic frequency-estimation data structure. It uses a 2-D array of counters (`depth` rows × `width` columns) and `depth` independent hash functions.

- **Update:** For each incoming key, compute `depth` hash values → increment the counter at column `h_i(key)` in row `i`.
- **Query:** For a key, compute all `depth` hash values → return `min(table[i][h_i(key)])` over all rows.
- **Property:** `estimate(key) ≥ true_frequency(key)` always (never underestimates). Error bounded by `ε * N` with probability `1 − δ`, where `ε = e/width` and `δ = e^(-depth)`.

**Our implementation:** Flat 1-D `Array[Long]` (Scala) / `list[list[int]]` (Python) with Kirsch-Mitzenmacher double hashing from a single `MurmurHash3` call: `h_i = h1 + i * h2` to avoid `depth` separate hash calls.

### Q: What is HyperLogLog (HLL) and why do we use it?

HyperLogLog estimates the **distinct count (cardinality)** of a stream. It maps each key to a hash value and tracks the position of the leading `1` bit (register value) in a compressed array of `m = 2^precision` registers.

- **Update:** Hash the key, extract the first `precision` bits (register index), count trailing zeros in remaining bits → update register if larger.
- **Estimate:** Harmonic mean of `2^register_values` with bias correction constants.
- **Error:** ±1.04/√m standard error (at `precision=12`: m=4096 registers, ~1.6% error).

**Why we need it:** We use HLL to estimate `C_hat` (distinct key count). The heavy-key threshold is `alpha * (N / C_hat)`. Without a good cardinality estimate, we cannot set the threshold.

### Q: What is Reservoir Sampling and what is Algorithm L?

Reservoir sampling maintains a uniform random sample of exactly `k` elements from a stream of unknown length without storing all elements.

- **Algorithm R:** Keep the first `k` items. For the `i`-th item (i > k), include it with probability `k/i`, replacing a random existing element.
- **Algorithm L (Vitter, 1985):** Instead of evaluating each item, pre-compute a geometric skip gap to jump directly to the next item that enters the reservoir. This requires only `O(k log(N/k))` random numbers instead of `O(N)`, making it asymptotically faster.

**We use the reservoir** to find candidate heavy keys to query in the CMS. The reservoir gives us `get_unique_sample()` — a set of distinct keys that appeared in the stream — without storing all `N` keys.

---

## 2. Heavy-Key Prediction Pipeline

### Q: How does the predictor combine CMS, HLL, and Reservoir?

```
Step 1: HLL estimates C_hat (distinct key count)
Step 2: threshold = alpha × (N / C_hat)      [alpha=5.0 by default]
Step 3: For each unique key in reservoir.get_unique_sample():
        est_freq = CMS.estimate(key)
        if est_freq >= threshold:
            confidence = 0.7 × freq_ratio + 0.3 × reservoir_corroboration
            report as heavy key
Step 4: Sort by confidence (descending)
```

No Oracle (ground truth) information is used. The reservoir provides the candidate key set; CMS provides frequency estimates; HLL provides the threshold denominator.

### Q: Can CMS false-positives cause incorrect salting decisions?

Yes. CMS always over-estimates (never under-estimates). False positives can occur when:
- Hash collisions cause the minimum counter to exceed the threshold even though the true frequency does not.
- At low skew, many moderate-frequency keys are close to the threshold and may cross it due to collision noise.

**How we address this:** The confidence score requires both high CMS frequency ratio AND reservoir corroboration. The adaptive salting policy adds a minimum confidence threshold and limits the number of keys to salt, reducing the cost of false positives.

### Q: What is the threshold multiplier (alpha)?

Alpha controls sensitivity. `threshold = alpha × avg_frequency`. With `alpha=5.0`:
- A key is "heavy" if its frequency is ≥ 5× the average frequency.
- In a Zipf distribution with `s=2.0`, the top key's frequency is >> 5× average.
- At `s=0.5` (mild skew), fewer keys exceed the threshold.

---

## 3. Zipf Skew and Heavy Keys

### Q: What is a Zipf distribution and how does parameter `s` affect it?

A Zipf distribution assigns probability proportional to `1/rank^s` to the `rank`-th most common item. With `C` distinct keys:
- **s=0.5 (mild):** Top key has ≈3–5× average frequency. Many keys near-equal.
- **s=1.0 (Zipf's Law):** Top key ≈C× more frequent than the least frequent.
- **s=2.0 (extreme):** Top key may contain 30–70% of all records.

As `s` increases, the max/median reducer task ratio grows (more skew → more straggler effect).

---

## 4. Selective Salting

### Q: How does key salting work for GroupBy?

```
Phase 1 (Partial Aggregation with salt):
  salted_key = key + "_salt_" + (row_id % salt_factor)
  → distribute heavy key records across salt_factor partitions
  → each reducer sees key + "_salt_i" records → partial count

Phase 2 (Global Aggregation):
  GROUP BY original_key → SUM(partial counts)
  → merge partial results to get final count per key
```

Non-heavy keys pass through unchanged (salt suffix "0" or unmodified).

### Q: How does key salting work for Join?

For an equi-join `left.key == right.dim_key`:
1. **Left side (skewed):** Heavy keys get `salted_key = key + "_salt_" + (row_id % S)`.
2. **Right side (dimension):** Heavy keys get **replicated** `S` times with each salt variant.
3. **Join on `salted_key`:** Records match correctly because every left salt variant has a matching right salt variant.

**Cost:** Right-side replication multiplies shuffle bytes by `S` for each heavy key on the right side.

### Q: Why can salting reduce task skew but increase wall time?

This is a classic Big Data trade-off:

| Effect | Impact |
|---|---|
| Task skew reduction | Faster individual tasks; no straggler |
| Right-side replication | More shuffle bytes written and read |
| Two-phase aggregation | Additional shuffle stage for GroupBy |
| Small N overhead | Straggler cost is small; replication cost dominates |

**At large N** (millions of records per heavy key), straggler tasks can take seconds or minutes. Salting eliminates these at the cost of modest shuffle byte increase → wall time improves.

**At small N** (thousands of records per heavy key), straggler tasks take milliseconds. Replication and two-phase overhead exceed savings → wall time increases despite better task distribution.

**Our experiment (N=200,000)** falls in the small-N regime. The adaptive policy detects this via the skew_score and can bypass salting to avoid the overhead penalty.

---

## 5. Spark Partitioner and DAG

### Q: What is the default Spark hash partitioner?

Spark's default `HashPartitioner` assigns records to partitions as:
```
partition_id = abs(hash(key)) % num_partitions
```
where `hash` uses Murmur3 (for Scala/JVM) or Python's `hash()`. All records with the same key always go to the same partition. Under Zipf skew, the top key's partition gets disproportionately large → straggler.

### Q: What is a DAG in Spark and why do shuffle boundaries matter?

Spark represents a query as a Directed Acyclic Graph (DAG) of stages. Stage boundaries occur at **wide dependencies** (operations requiring data from multiple partitions, like `groupBy`, `join`, `reduceByKey`). At each boundary:
1. Mapper tasks write shuffle files (spill to disk if memory full).
2. Reducer tasks fetch shuffle files from all mappers.

Stage completion time = `max(reducer task times)`. Under skew, one reducer takes 10–100× longer than others → entire stage is delayed.

### Q: What is Adaptive Query Execution (AQE)?

AQE is Spark 3.0+'s runtime optimization framework. After each shuffle stage completes, AQE:
1. **Coalesces small partitions** to reduce overhead.
2. **Switches join strategies** (e.g., from sort-merge to broadcast join if the right side is small).
3. **Splits skewed partitions**: If a reducer partition is > `skewedPartitionFactor × median` size, AQE dynamically splits it and re-processes with extra tasks.

**Limitation:** AQE sees statistics only **after shuffle files are written**. It cannot prevent the initial skewed shuffle from being materialized. It also cannot help GroupBy stragglers (only join skew splitting).

### Q: Why does AQE not help GroupBy skew?

AQE's skew-join feature applies to `SortMergeJoin` only. A `groupBy` aggregation does not use AQE's skew-join splitter; there is no mechanism to split an already-landed reducer's groupBy partition mid-execution.

---

## 6. Stage/Task Metrics

### Q: What is max/median task time ratio and why does it matter?

For a stage with `N` tasks, let `T_i` be the execution time of task `i`:
- `max/median ratio = max(T_i) / median(T_i)`
- Ratio = 1.0 → perfectly balanced tasks.
- Ratio = 6.5 → the slowest task takes 6.5× the median time (severe straggler).

Stage duration ≈ max task time → high ratio = long-running stage.

**Our `StageMetricsCollector.scala`** extracts `TaskMetrics.executorRunTime` from Spark's internal listener API for every completed task.

### Q: What shuffle metrics do you collect?

| Metric | Meaning |
|---|---|
| `shuffleBytesWritten` | Bytes written by mapper tasks to shuffle files |
| `shuffleBytesRead` | Bytes read by reducer tasks from shuffle files |
| `totalShuffleBytes` | Sum of both (approximates total network + I/O cost) |

Salting typically increases shuffle bytes because right-side replication adds records.

---

## 7. Precision, Recall, F1, and Scan Overhead

### Q: What do precision, recall, and F1 mean for heavy-key prediction?

Let `P` = predicted heavy keys, `T` = true heavy keys:
- `precision = |P ∩ T| / |P|` — of predicted heavy keys, what fraction are truly heavy? (False positive rate inverted)
- `recall = |P ∩ T| / |T|` — of truly heavy keys, what fraction did we detect? (Miss rate inverted)
- `F1 = 2 × precision × recall / (precision + recall)` — harmonic mean

**High precision + low recall:** We only salt keys we're very sure about (conservative). May miss some heavy keys → incomplete skew mitigation.
**Low precision + high recall:** We salt many keys including some that aren't heavy → wasted replication cost.

### Q: How is scan overhead defined and measured?

```
overhead_pct = ((sketch_time - baseline_time) / baseline_time) × 100
```

- **Baseline:** Scan through all records with no sketch updates.
- **Sketch scan:** Same scan with CMS, HLL, and Reservoir updates on every record.
- **Goal:** <5% overhead (the sketch should be near-free compared to I/O).

**Our results:**
- **Pure JVM Parquet (2M rows):** 2.33% median at s=0.5 full stream ✓, 1.84%–3.40% at stride-4 ✓ — **<5% target met in these configurations**.
- **Python:** 290%–1800% overhead (not met) — Python function call overhead dominates.
- **Honest finding:** <5% is achievable in native JVM but not in interpreted Python without stride sampling, which trades recall for lower overhead.

---

## 8. Local vs. Standalone Cluster

### Q: What is the difference between `local[*]` and Standalone Cluster mode?

| Mode | `local[*]` | Standalone Cluster |
|---|---|---|
| Executors | Threads in driver JVM | Separate executor JVM processes |
| Communication | In-process method calls | Socket/RPC messages |
| Shuffle | In-memory via JVM | File-based shuffle + socket transfer |
| Task scheduling | Thread pool | Spark task scheduler + executor protocol |
| Worker isolation | None (shared JVM) | Separate JVM memory spaces |
| Network overhead | None | Loopback TCP (on same host) |

**Our Standalone Cluster:** 1 Master + 2 Worker processes on the same WSL2 host. Genuine distributed execution via real sockets and separate JVM processes, not a physical multi-rack cluster.

### Q: Why do you use a same-machine standalone cluster rather than a real distributed cluster?

Access to a real Hadoop/Yarn cluster or cloud cluster is not available for this coursework. The standalone cluster still provides:
- Genuine task scheduling via Spark Master/Worker protocol.
- Separate executor JVMs with real Spark TaskContext.
- Real shuffle file writes and socket-based shuffle reads.
- Accurate `TaskMetrics` from real executors.

This is an acknowledged limitation, explicitly documented in all reports.

---

## 9. Adaptive Salting

### Q: What is the adaptive salting policy and why is it needed?

The `AdaptiveSaltingPolicy` decides whether to salt and how aggressively, using only prediction-time information:

1. **Bypass condition:** If the skew score (estimated heavy-key load fraction) < `min_skew_score` threshold → no salting (default partitioning is cheaper).
2. **Confidence filter:** Only salt keys with confidence score ≥ `min_confidence` → eliminates false positives.
3. **Cap:** At most `max_keys_to_salt` distinct keys salted → prevents right-side replication explosion.
4. **Proportional per-key salt factor in Spark:** `build_adaptive_salted_df()` and `build_adaptive_replicated_dim_df()` use a Spark SQL `create_map` + `pmod`/`sequence` expression so each key receives its own proportional salt factor (e.g., `key_0:8, key_1:4, key_2:3`), reducing shuffle bytes by `7.5%–20.9%` compared to fixed-8 salting while keeping non-heavy and `NULL` keys unsalted.

**Why needed:** At low Zipf skew (s=0.5) and small N, our fixed-factor predictor salted many keys unnecessarily, increasing shuffle bytes and wall time. The adaptive policy bypasses salting when skew is insufficient and scales replication proportionally when skew is high.

---

## 10. BPAG vs. Sketch-Based Prediction

### Q: How does BPAG differ from your sketch-based approach?

| Aspect | BPAG | Sketch-Based (This Project) |
|---|---|---|
| Key identification | Step-size sampling (every Nth record) | CMS frequency estimate + HLL cardinality + Reservoir sampling |
| Timing | Before shuffle (uses ShuffleManager hooks in Spark 2.4.8) | Before shuffle (sketch updates during scan) |
| Memory | Bounded by sample size | Bounded by sketch dimensions (CMS width×depth×8 bytes + HLL registers) |
| Accuracy | Deterministic (from sample) | Probabilistic (bounded error) |
| Heavy key routing | HWKP dispersal + LWKP hashing | Selective salting (key suffix + replication for joins) |
| Spark version | Spark 2.4.8 | Spark 3.5.4 (via SQL extension) |

**Key difference:** BPAG modifies how records are routed to partitions at the ShuffleManager level. Our approach salts keys before the shuffle at the query level (via Catalyst rules), which is compatible with Spark 3.5.4 without internal ShuffleManager modifications.
