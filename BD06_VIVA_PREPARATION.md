# BD-06 Viva Preparation Guide — 100 Technical Questions & Answers

**Project:** BD-06 — Sketch-Based Heavy-Key Prediction Before the Shuffle  
**Institution:** Amrita Vishwa Vidyapeetham, Chennai | **Course:** Big Data Analytics  
**Team:** Sumanth Mannam (`CH.SC.U4AIE24044`), Sirasala Kaushik (`CH.SC.U4AIE24070`)

---

## Section A: Core Problem, Data Skew & Heavy Keys (Q1–Q12)

1. **Q: What problem does BD-06 solve?**  
   **A:** It predicts disproportionately frequent ("heavy") keys during the scan stage—*before* Spark's shuffle—using lightweight streaming sketches, then selectively salts only those heavy keys to reduce reducer stragglers.
2. **Q: What is data skew in distributed computing?**  
   **A:** Data skew occurs when a small subset of keys appears far more often than others, causing uneven data distribution across partitions so a few reducer tasks do much more work than the rest.
3. **Q: Why is data skew a serious problem in Apache Spark?**  
   **A:** A Spark stage finishes only when its *slowest* task finishes. One overloaded reducer ("straggler") delays the entire stage, wastes idle cluster cores, and can cause disk spills or out-of-memory errors.
4. **Q: What is a heavy key in this project?**  
   **A:** A key whose frequency meets or exceeds $\alpha \cdot (N / C)$, where $N$ is total record count, $C$ is distinct key count, and $\alpha = 5.0$ by default (i.e., at least $5\times$ the average key frequency).
5. **Q: What is a shuffle in Apache Spark?**  
   **A:** A shuffle is the all-to-all data redistribution across partitions triggered by wide dependencies such as `groupBy`, `reduceByKey`, and `join`. It involves serialization, disk writes, network transfer, and deserialization.
6. **Q: Why do we want to predict heavy keys *before* the shuffle?**  
   **A:** Once a skewed shuffle is written, the damage (skewed shuffle files and straggler tasks) is already incurred. Predicting before the shuffle lets us proactively spread heavy keys across multiple partitions.
7. **Q: What is the difference between proactive and reactive skew mitigation?**  
   **A:** Proactive methods (like our sketch predictor or BPAG) estimate key skew *before* shuffling. Reactive methods (like Spark AQE skew-join) detect skewed partitions *after* the shuffle write stage finishes.
8. **Q: What is the Zipf distribution?**  
   **A:** A power-law distribution where the frequency of the $r$-th most common key is proportional to $1/r^s$. Higher $s$ means steeper skew and fewer dominant keys.
9. **Q: Why did we choose Zipf parameters `s = 0.5, 1.0, 1.5, 2.0`?**  
   **A:** They span four distinct regimes: mild (`0.5`), classic Zipf's Law (`1.0`), heavy (`1.5`), and extreme (`2.0`), matching standard skew-mitigation literature and rubric requirements.
10. **Q: What does the straggler metric `max/median task-time ratio` measure?**  
    **A:** It divides the slowest task's runtime by the median task's runtime in a stage. A ratio of `1.0` means perfectly balanced tasks; `7.19` means the slowest task took `7.19×` longer than the median.
11. **Q: Why doesn't default hash partitioning handle skew?**  
    **A:** Spark's `HashPartitioner` routes every identical key to the exact same partition (`abs(hash(key)) % P`). It never splits a single hot key across multiple reducers.
12. **Q: When is skew mitigation *not* worth applying?**  
    **A:** When the dataset is uniform/mildly skewed, or when total task runtime is so small (e.g., <0.2 s) that extra shuffle/replication overhead outweighs any straggler savings.

---

## Section B: Count-Min Sketch (Q13–Q25)

13. **Q: What is a Count-Min Sketch (CMS)?**  
    **A:** A probabilistic frequency-estimation data structure using a 2-D counter table (`depth` rows × `width` columns) and `depth` hash functions to approximate item counts in sub-linear space.
14. **Q: Why use Count-Min Sketch instead of a Python `dict` or exact hash map?**  
    **A:** An exact hash map grows linearly with the number of distinct keys $O(C)$. CMS uses fixed, bounded memory $O(\text{width} \times \text{depth})$ regardless of cardinality.
15. **Q: How does CMS `update(key)` work?**  
    **A:** Compute the column index in each of the `depth` rows using the hash functions and increment each counter by `count` (default `1`).
16. **Q: How does CMS `estimate(key)` work?**  
    **A:** Read the counter at the hashed column in each row and return the **minimum** value across all `depth` rows.
17. **Q: Why does CMS take the *minimum* instead of the average?**  
    **A:** Hash collisions can only *increase* counter values. Every row is an upper bound on the true count, so the minimum row is the tightest upper bound.
18. **Q: Can CMS ever underestimate a frequency?**  
    **A:** No (for non-negative increments). It has **one-sided error**: $\hat{f}(x) \ge f(x)$ always.
19. **Q: What are the theoretical error bounds of CMS?**  
    **A:** With probability at least $1 - \delta$, $\hat{f}(x) \le f(x) + \varepsilon N$, where $\varepsilon = e/\text{width}$ and $\delta = e^{-\text{depth}}$.
20. **Q: What CMS dimensions do we use by default?**  
    **A:** `width = 4096`, `depth = 5`, giving nominal memory `4096 × 5 × 8 = 163,840 bytes` (`160 KiB`).
21. **Q: What is Kirsch-Mitzenmacher double hashing, and why did we use it?**  
    **A:** Instead of calling `mmh3.hash` 5 times per key, we compute two 32-bit hashes `(h1, h2)` from **one** `mmh3.hash64` call (or one `MurmurHash3.stringHash` + SplitMix32 in Scala) and derive row hashes as `h_i = h1 + i * h2`. This drastically reduces hashing cost.
22. **Q: Why use power-of-2 widths in CMS?**  
    **A:** Modulo `% width` becomes a fast bitwise AND `& (width - 1)`.
23. **Q: Can two CMS instances be merged across Spark partitions?**  
    **A:** Yes! CMS is a linear sketch—element-wise addition of two identically sized CMS tables yields the exact sketch of the combined stream (`mergeInPlace` in `CountMinSketch.scala`).
24. **Q: What is a CMS collision?**  
    **A:** When two different keys hash to the same cell in a row, adding their counts together and inflating the smaller key's estimate.
25. **Q: Does Python `list[list[int]]` actually use exactly `160 KiB` in RAM?**  
    **A:** No—`memory_bytes()` reports the *nominal* `int64` footprint (`depth * width * 8`). Python object/list pointers take more real heap memory; the Scala `Array[Long]` actually uses `160 KiB` contiguous bytes.

---

## Section C: HyperLogLog (Q26–Q35)

26. **Q: What is HyperLogLog (HLL)?**  
    **A:** A probabilistic cardinality estimator (Flajolet et al., 2007) that counts approximately how many *distinct* elements appear in a stream using very small fixed memory.
27. **Q: Why do we need HLL in a heavy-key predictor?**  
    **A:** To compute the heavy-key threshold $\alpha \cdot (N / \hat{C})$. CMS gives $N$ and $\hat{f}(k)$, while HLL estimates the denominator $\hat{C}$ without storing all unique keys.
28. **Q: How does HLL update its registers?**  
    **A:** It hashes the key to 32 bits, uses the top `p` bits to pick one of $m = 2^p$ registers, counts leading zeros `+ 1` (the *rank*) in the remaining `32 - p` bits, and stores `max(register[idx], rank)`.
29. **Q: How does HLL estimate cardinality from its registers?**  
    **A:** It computes the bias-corrected harmonic mean: $\alpha_m m^2 \left(\sum_{j=0}^{m-1} 2^{-R_j}\right)^{-1}$, then applies small-range linear counting or large-range 32-bit correction.
30. **Q: What is HLL's standard error formula?**  
    **A:** $\approx 1.04 / \sqrt{m}$. For our default `precision = 12` ($m = 4096$), standard error is $\approx 1.625\%$.
31. **Q: How much memory does our default HLL use?**  
    **A:** `4,096` registers × `1 byte` (`bytearray` in Python, `Array[Byte]` in Scala) = **`4 KiB`**.
32. **Q: Do duplicate keys change an HLL estimate?**  
    **A:** No—duplicates hash to the same register and rank, so taking `max` is idempotent.
33. **Q: How are two HLL sketches merged in Spark?**  
    **A:** Element-wise `max(r1[i], r2[i])` across all $m$ registers (`mergeInPlace` in `HyperLogLog.scala`).
34. **Q: Why did we use `int.bit_length()` in Python HLL?**  
    **A:** It runs in C and is much faster than a Python `while` loop counting leading zeros.
35. **Q: What is hash fusion between CMS and HLL?**  
    **A:** In Scala (`HeavyKeySketchExtension.scala` line 125–127) and `python_sub5_benchmark.py`, we hash each key **once** and reuse `h ^ 0x9e3779b9` for HLL, saving a redundant string hash per record.

---

## Section D: Reservoir Sampling & Algorithm L (Q36–Q44)

36. **Q: What is Reservoir Sampling?**  
    **A:** An algorithm that maintains a uniform random sample of size $k$ from a stream of unknown length $N$ in a single pass, where every element has equal probability $k/N$ of being kept.
37. **Q: Why do we need Reservoir Sampling alongside CMS and HLL?**  
    **A:** CMS can only *answer* a query for a given key—it cannot *list* keys. The reservoir supplies candidate keys (`get_unique_sample()`) to query in CMS without storing the entire key universe.
38. **Q: What is the difference between Algorithm R and Vitter's Algorithm L?**  
    **A:** Algorithm R draws a random number for *every* element ($O(N)$ RNG calls). Algorithm L draws geometric skip gaps to jump over rejected items, reducing RNG calls to $O(k \log(N/k))$ with the exact same uniform distribution.
39. **Q: Why do heavy keys naturally appear in a uniform reservoir?**  
    **A:** If a key represents 20% of the stream, it occupies roughly 20% of a uniform sample of size `k = 1024` (~205 slots).
40. **Q: What happens when reservoir size `k` is too small?**  
    **A:** Moderately heavy keys near the threshold may miss the sample entirely, causing **false negatives** and lower **recall**.
41. **Q: What is our default reservoir size and estimated memory?**  
    **A:** `k = 1024` items, estimated at `58 bytes/item` = **`59,392 bytes` (`58 KiB`)**.
42. **Q: How are two reservoirs merged in Scala?**  
    **A:** `ReservoirSampler.mergeInPlace` merges two reservoirs proportionally to their stream counts (`_count / (_count + other._count)`).
43. **Q: What is the limitation of sequential iterator merging in `ReservoirSampler.scala`?**  
    **A:** It iterates buffers sequentially up to `size`, which is a simple approximation rather than a shuffled hypergeometric merge.
44. **Q: What stale docstring bug did our technical audit catch in `reservoir_sampler.py`?**  
    **A:** Line 1 previously said `(Algorithm R)` even though the class implements Vitter's Algorithm L. That docstring has now been fixed.

---

## Section E: Heavy-Key Prediction & Confidence (Q45–Q54)

45. **Q: Walk through `HeavyKeyPredictor.predict()` step by step.**  
    **A:** (1) Estimate cardinality $\hat{C}$ from HLL; (2) compute `avg_freq = N / max(1, C_hat)`; (3) set `threshold = alpha * avg_freq`; (4) for each unique key in the reservoir, query CMS; (5) keep keys with `est_freq >= threshold`, compute confidence, and sort descending.
46. **Q: How is the confidence score calculated?**  
    **A:** `0.7 * min(1, est_freq / (2 * threshold)) + 0.3 * min(1, reservoir_count / expected_count)`, bounded to `[0.0, 1.0]`.
47. **Q: Why combine CMS frequency ratio and reservoir corroboration in confidence?**  
    **A:** CMS alone can over-estimate due to hash collisions. Requiring corroboration from the reservoir sample reduces the confidence of collision-induced false positives.
48. **Q: Does `HeavyKeyPredictor` ever use Oracle / ground-truth keys?**  
    **A:** **Never.** It only accesses `cms`, `hll`, and `reservoir`. Exact counts are computed separately *only* for evaluation metrics and the Oracle upper-bound baseline.
49. **Q: What are Precision, Recall, and F1 in this project?**  
    **A:** Precision = `TP / (TP + FP)` (fraction of predicted keys truly heavy); Recall = `TP / (TP + FN)` (fraction of truly heavy keys caught); F1 = harmonic mean of Precision and Recall.
50. **Q: Why is `D1` ground truth different from `D2` ground truth?**  
    **A:** **D2** defines threshold using the *configured* universe `C_cfg` (`α·N/C_cfg`); **D1** uses the *observed* distinct count `C_obs` (`α·N/len(exact)`). At high skew (`s=2.0`), `C_obs << C_cfg`, so D2 includes many tail keys missed by the reservoir (`F1=0.3360`), while D1 matches the predictor's own threshold (`F1=1.0000`).
51. **Q: Why must we never mix D1 and D2 F1 scores?**  
    **A:** Because they evaluate against different target sets (different thresholds). Comparing or averaging them directly is scientifically invalid.
52. **Q: What is Top-K Jaccard overlap?**  
    **A:** `|pred_top_k ∩ true_top_k| / |pred_top_k ∪ true_top_k|`, measuring ranking agreement on the heaviest `k` keys.
53. **Q: What happens to false positives when `width` decreases in CMS?**  
    **A:** Collisions increase, over-estimating normal keys above the threshold, which raises false positives and lowers precision.
54. **Q: What did our 60-config Pareto sweep (`pareto_results.csv`) find?**  
    **A:** At `N=200k, s=1.0`, the balanced pick `w=2048, d=3, p=10, k=1024` (row 27) achieved `P=0.9208`, `R=0.8455`, `F1=0.8815` at `107.0 KiB` nominal memory.

---

## Section F: Salting & Adaptive Per-Key Salting (Q55–Q66)

55. **Q: What is key salting in GroupBy?**  
    **A:** Phase 1 appends `_salt_i` (`i ∈ [0, S-1]`) to each heavy key so its rows spread across `S` reducers for partial aggregation. Phase 2 groups by the original key and sums the partial counts.
56. **Q: What is key salting in an Equi-Join?**  
    **A:** Left (fact) table heavy keys get a single random/modulo salt `_salt_i`. Right (dimension) table heavy keys are **replicated** `S` times (`_salt_0 .. _salt_{S-1}`) so every left row still finds its exact match.
57. **Q: Are non-heavy keys replicated during selective join salting?**  
    **A:** **No.** Non-heavy keys stay unchanged on the left and emit only 1 row on the right.
58. **Q: Why did fixed-factor (`S=8`) salting hurt Join wall-clock time in our standalone benchmark?**  
    **A:** Replicating heavy dimension keys `8×` increased total shuffle bytes up to `4.14×` (`s=2.0`), and at `s=0.5` it salted 42 keys unnecessarily. With `N=200,000`, stage runtimes are sub-second (~0.2 s), so shuffle overhead outweighed straggler savings.
59. **Q: How does `AdaptiveSaltingPolicy` improve on fixed salting?**  
    **A:** Using only prediction-time sketch data: (1) bypasses salting if `skew_score < 0.15`; (2) prunes predictions with `confidence < 0.40`; (3) caps salted keys at `max_keys_to_salt = 20`; (4) assigns per-key salt factors proportional to $\sqrt{f/f_{\max}}$.
60. **Q: How is `skew_score` computed?**  
    **A:** `min(1.0, sum(estimated_freq of predicted heavy keys) / total_count)`.
61. **Q: How are per-key salt factors actually executed inside Spark `3.5.4`?**  
    **A:** Via `build_adaptive_salted_df()` and `build_adaptive_replicated_dim_df()` using Spark SQL `create_map` + `pmod` on the fact side and `sequence` + `transform` + `explode` on the dimension side.
62. **Q: How are `NULL` keys handled in adaptive Spark salting?**  
    **A:** Both helpers check `col.isNotNull()`, leaving `NULL` keys unsalted and unreplicated.
63. **Q: What actual adaptive factors were used in the `s=2.0` standalone benchmark?**  
    **A:** `8` keys salted with factors ranging `2–8`, top-5: `key_0:8, key_1:4, key_2:3, key_3:2, key_4:2`.
64. **Q: Did adaptive salting beat fixed-8 salting on shuffle bytes?**  
    **A:** **Yes** — across all tested skews (`s=1.0`: `-20.9%` Join, `-19.7%` GroupBy; `s=1.5`: `-13.6%` Join, `-18.3%` GroupBy; `s=2.0`: `-7.5%` Join, `-11.6%` GroupBy).
65. **Q: Did adaptive salting beat Default Spark on wall-clock runtime at `N=200,000`?**  
    **A:** It beat Default at `s=0.5` (by bypassing), but **did not** beat Default at `s=1.0, 1.5, 2.0` (`0.248–0.327 s` vs `0.197–0.254 s` Join). We report this negative result openly.
66. **Q: How do we verify join and group-by correctness?**  
    **A:** GroupBy compares the full `{key: count}` dictionary against Python `Counter(keys)`; Join compares `(count, sum(dim_val))` against the unsalted default join. All `44/44` standalone rows and `44/44` smoke rows passed (`correctness=True`).

---

## Section G: Base Paper (BPAG), AQE & Spark Architecture (Q67–Q80)

67. **Q: What is the base paper for BD-06?**  
    **A:** Yang et al. (2023), *"A Real-Time Partition Generation Mechanism for Data Skew Mitigation in Spark Computing Environment"*, *Journal of Grid Computing*, Vol. 21, Article 62, DOI `10.1007/s10723-023-09700-y`.
68. **Q: What does BPAG stand for and what does it do?**  
    **A:** Balanced Partition Generation / BPAG performs step-size sampling, separates High-Weight Keys (HWK) from Low-Weight Keys (LWK), disperses HWKs via weighted round-robin (HWKP), and hashes LWKs (LWKP).
69. **Q: Did you faithfully reproduce the full BPAG paper?**  
    **A:** **No.** The full Springer PDF is behind a paywall. Our `BPAGPartitioner` is a **partial, documented approximation** built from publicly accessible abstract/metadata.
70. **Q: Which BPAG components could NOT be reproduced?**  
    **A:** Exact internal threshold constants, adaptive monitoring-granularity feedback loop, cluster-resource weighting formula, and Spark `2.4.8` `ShuffleManager` hooks.
71. **Q: How does our project differ from BPAG?**  
    **A:** BPAG uses step-size sampling and Spark `2.4.8` `ShuffleManager` routing. Our project uses probabilistic streaming sketches (CMS + HLL + Algorithm-L Reservoir) + prediction-time adaptive per-key salting on Spark `3.5.4`.
72. **Q: What is Spark AQE (Adaptive Query Execution)?**  
    **A:** A Spark 3.x runtime feature that inspects completed shuffle-stage statistics to coalesce partitions, switch join strategies, and split skewed `SortMergeJoin` partitions.
73. **Q: Why can't AQE solve all skew problems?**  
    **A:** AQE is reactive—it acts *after* the skewed shuffle files are already written—and its skew-join splitter targets `SortMergeJoin`, not `groupBy` aggregations.
74. **Q: Why is the `11×` AQE speedup in `aqe_skew_results.csv` excluded from valid claims?**  
    **A:** Rows 6–7 recorded only `518 B` and `645 B` total shuffle vs `4.05 MB` / `1.56 MB` for Default, indicating a stage-reuse/measurement artifact.
75. **Q: What does our Scala `HeavyKeySketchExtension` actually do?**  
    **A:** It hooks into `SparkSessionExtensions`, registers `HeavyKeyOptimizerRule` (an **observer-only** rule counting `Aggregate`/`Join` nodes—it does **not** rewrite plans), and registers `bd06_salt_key` (currently a **placeholder** returning `Murmur3Hash`). Actual distributed sketching lives in `HeavyKeySketchProfiler.profileColumn()`.
76. **Q: Why did we write the sketches in Scala in addition to Python?**  
    **A:** Python loops incur heavy interpreter/Py4J overhead (hundreds of percent scan overhead), whereas compiled Scala/JVM executes directly inside Spark executors with native arrays and zero Py4J serialization.
77. **Q: What is the difference between `local[*]` and Spark Standalone cluster mode?**  
    **A:** `local[*]` runs all executor threads inside a single driver JVM. Standalone mode runs a Master daemon (`spark://127.0.0.1:7077`) and separate Worker/Executor JVM processes communicating over RPC and file-based shuffle.
78. **Q: Is your Standalone cluster a multi-node physical cluster?**  
    **A:** **No.** It runs 1 Master + 2 Workers (4 executor JVMs) on the same WSL2 Ubuntu host over loopback TCP.
79. **Q: What is the DAG in Spark?**  
    **A:** A Directed Acyclic Graph of RDD/DataFrame transformations split into **stages** at wide-dependency shuffle boundaries.
80. **Q: What does `StageMetricsCollector.scala` measure?**  
    **A:** It implements `SparkListener` to collect `executorRunTime`, `shuffleWriteMetrics.bytesWritten`, and `shuffleReadMetrics.totalBytesRead` from `TaskMetrics` (note: clamps sub-ms tasks to `1 ms`).

---

## Section H: Datasets, Scan Overhead, Limitations & Results (Q81–Q100)

81. **Q: Did you use a real-world dataset?**  
    **A:** **No.** All datasets are generated locally at runtime: synthetic Zipf streams (`ZipfKeyGenerator`) and locally generated DuckDB TPC-DS tables with synthetic Zipf skew injected on `ss_item_sk`.
82. **Q: Were TPC-DS datasets actually used?**  
    **A:** **Yes** — via DuckDB's `tpcds` (`dsdgen`) extension at `SF=0.01` (`28,810` `store_sales` rows) and `SF=0.1` (`288,464` `store_sales` rows, `1,800` items).
83. **Q: Why did we inject Zipf skew into TPC-DS `ss_item_sk`?**  
    **A:** Default `dsdgen` generates relatively uniform item keys; resampling `ss_item_sk` with Zipf $s \in \{0.5, 1.0, 1.5, 2.0\}$ allows controlled skew benchmarking while keeping table row counts and key domain realistic.
84. **Q: Why are `W1_GroupBy` and `W2_TwoWayJoin` imbalance numbers identical in `tpcds_sf01_results.csv`?**  
    **A:** Because `partition_and_measure` simulates hash partitioning on `ss_item_sk` alone in Python. Both workloads share the same join/group key.
85. **Q: What is the formula for scan overhead?**  
    **A:** `((sketch_scan_time - baseline_scan_time) / baseline_scan_time) * 100`.
86. **Q: Did you achieve the `<5%` scan-overhead target?**  
    **A:** **Partially.** In pure-JVM `2M` Parquet FileScan (`jvm_parquet_2m_results.csv`), median overhead was `≤ 5%` in **3 of 8 cells** (`2.33%` at `s=0.5` full stream; `3.40%` at `s=1.5` stride 4; `1.84%` at `s=2.0` stride 4). Full-stream Python **did not** meet `<5%` (`541%–671%` additive vs parse loop).
87. **Q: Why was Python full-stream overhead so high?**  
    **A:** Python function-call dispatch, hashing, and object boxing dominate CPU time compared to a tight `dict.get()` or parse loop.
88. **Q: What happens when you use strided sampling (`stride=64`) in Python to lower overhead?**  
    **A:** Overhead drops to `5.78%–6.72%` (balanced config vs parse loop), **but Recall collapses to `0.2239–0.3398`**. Lower overhead comes at a steep accuracy cost.
89. **Q: What were the exact `s=2.0` Join task-skew results on Spark Standalone?**  
    **A:** Default `7.19`, AQE `5.67`, Fixed-8 `2.05`, Adaptive `2.70` (Oracle `1.78`).
90. **Q: Why is the `2×` faster bypass time at `s=0.5` (`0.173 s` vs `0.366 s`) not claimed as a speedup?**  
    **A:** Because when bypassed, `Predictor-Adaptive` executes the exact same Spark plan and shuffles the exact same `837,646 B` as `Default`. The difference is runtime variance / cache warmth.
91. **Q: How many Python and Scala tests pass?**  
    **A:** On Windows Python `3.12.10`: **100 passed, 3 skipped** (the 3 `TestSparkPerKeySalting` tests require WSL2 worker IPC and were verified `3/3` passed on WSL2 Spark `3.5.4`). Scala Maven (`src/scala`): **5/5 passed**.
92. **Q: Why do `requirements.txt` and `src/scala/pom.xml` both target Spark `3.5.4`?**  
    **A:** To keep the PySpark client dependency, Scala `spark-core`/`spark-sql` provided dependencies, and WSL2 `spark-submit` cluster aligned on the same major/minor/patch version.
93. **Q: Why do we disclose the `math.max(1L, executorRunTime)` clamp in `StageMetricsCollector.scala`?**  
    **A:** Sub-millisecond tasks get rounded up to `1 ms`, which can affect `max/median` ratios on very small, fast stages.
94. **Q: Is there any cold-vs-warm cache asymmetry in `PureJvmScanBenchmark.scala`?**  
    **A:** Yes—within each trial, baseline runs immediately before sketch scan on the same Parquet path, which can benefit the second scan if the OS page cache warms. Warmup trials help mitigate this, and we note it honestly.
95. **Q: What is the biggest limitation of this project?**  
    **A:** Experiments run on a single host (WSL2 Standalone), synthetic/small-scale datasets (`N=200k`, `TPC-DS SF=0.1`), and BPAG is a partial approximation due to the paywall.
96. **Q: What is the actual research contribution of BD-06?**  
    **A:** An honest, reproducible empirical evaluation showing where pre-shuffle streaming sketches + adaptive per-key salting succeed (high accuracy under D1, reduced Join task skew, lower shuffle than fixed-8, `<5%` JVM overhead in specific Parquet cells) and where they do *not* win (Python overhead, small-N wall-time regression).
97. **Q: How would you deploy this in production at terabyte scale?**  
    **A:** Integrate native JVM sketches inside a Catalyst physical-plan rewriting rule (replacing the observer stub), use randomized baseline/sketch trial order, validate on multi-node YARN/Kubernetes clusters with `TPC-DS SF >= 100` or real production traces.
98. **Q: Why is keeping negative results important academically?**  
    **A:** Reporting that salting increased small-N wall time and that Python didn't meet `<5%` demonstrates scientific rigor, honesty, and genuine understanding of distributed-systems trade-offs.
99. **Q: If a faculty member asks "Why is `F1 = 1.00` in Standalone but `0.34` in D2 at `s=2.0`?", what is your one-sentence answer?**  
    **A:** "Standalone uses observed-cardinality ground truth D1 (`α·N/C_obs`), which aligns with the predictor's threshold, whereas D2 uses configured cardinality (`α·N/C_cfg`), creating rare tail keys that miss the reservoir."
100. **Q: Can this project be reproduced cleanly from scratch?**  
     **A:** Yes—follow [docs/REPRODUCIBILITY_GUIDE.md](docs/REPRODUCIBILITY_GUIDE.md) to create `.venv` (Windows) and `.venv-wsl` (WSL2 with Spark `3.5.4` + Maven `3.9.9`), run all tests, and regenerate the CSVs and plots.
