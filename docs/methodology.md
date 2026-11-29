# Methodology — BD-06 Heavy-Key Prediction

## 1. Problem Statement

In distributed joins and group-by operations, a small number of **heavy keys**
(keys with disproportionately high frequency) cause data skew during the shuffle
phase. This leads to straggler tasks, wasted resources, and increased stage time.

**Goal:** Predict heavy keys *during the scan stage* — before the shuffle — using a
lightweight streaming sketch, and mitigate skew by salting predicted keys.

## 2. Sketch Data Structures

We combine three complementary probabilistic data structures, each maintained in a
single streaming pass over the scanned records:

### 2.1 Count-Min Sketch (CMS)

- **Purpose:** Estimate per-key frequency.
- **Parameters:** `w` (width / number of counters per row), `d` (depth / number of hash functions).
- **Error guarantee:** With probability ≥ 1 − δ, the estimate f̂(x) satisfies
  f̂(x) ≤ f(x) + ε·N, where ε = e/w, δ = (1/e)^d, and N = total count.
- **Operation:** For each scanned key, hash with d independent hash functions and
  increment d counters. Query returns the minimum of d counter values.
- **Memory:** O(w × d) counters (typically 4 bytes each).

### 2.2 HyperLogLog (HLL)

- **Purpose:** Estimate the total number of distinct keys (cardinality).
- **Parameters:** `p` (precision bits → m = 2^p registers).
- **Error guarantee:** Standard error ≈ 1.04 / √m.
- **Why needed:** The cardinality estimate lets us set a data-adaptive threshold
  for "heavy." If there are C distinct keys and N total records, the uniform
  average frequency is N/C. Keys significantly above this average are heavy.
- **Memory:** O(2^p) registers (typically 1 byte each).

### 2.3 Reservoir Sampling

- **Purpose:** Maintain a uniform random sample of keys seen so far.
- **Parameters:** `k` (reservoir size).
- **Why needed:** The CMS can estimate the frequency of a *queried* key, but we
  need candidate keys to query. The reservoir provides a representative sample
  of the key space. Heavy keys are over-represented in the sample proportionally
  to their frequency, so they are likely to appear.
- **Memory:** O(k) keys.

## 3. Heavy-Key Prediction Algorithm

After the scan stage completes (or at a configurable checkpoint), the predictor
runs the following steps:

```
Input:  CMS, HLL, Reservoir of size k, total record count N
Output: Set of (key, confidence_score) pairs predicted as heavy

1.  C_hat ← HLL.estimate_cardinality()
2.  avg_freq ← N / C_hat
3.  threshold ← α × avg_freq          # α is a configurable multiplier (e.g., 5.0)
4.  candidates ← unique keys in Reservoir
5.  heavy_keys ← {}
6.  For each key in candidates:
7.      f_hat ← CMS.estimate(key)
8.      if f_hat ≥ threshold:
9.          score ← compute_confidence(f_hat, threshold, N)
10.         heavy_keys[key] ← score
11. Return heavy_keys
```

### 3.1 Confidence Score (Proposed)

The confidence score combines:

- **Frequency ratio:** How far above the threshold the estimated frequency is.
- **CMS overestimation discount:** CMS only overestimates, so high estimates are
  more trustworthy for detecting heavy keys.
- **Sample frequency:** How often the key appeared in the reservoir (corroboration).

Proposed formula:

```
score = min(1.0, (f_hat / threshold) × (reservoir_count(key) / expected_reservoir_count))
```

Where `expected_reservoir_count = k × (threshold / N)`.

> **Note:** This formula is a starting point. It will be tuned experimentally in
> Phase 2–3 and evaluated by precision/recall. The exact formula may change.

## 4. Salting Strategy

For each key predicted as heavy (above a confidence threshold):

1. Assign a **salt factor** `s` (e.g., 8 or 16 partitions).
2. On the **map side**, append a random integer in [0, s) to the key.
3. On the **reduce side**, replicate the smaller table's matching rows across all
   s salted partitions, then join/aggregate.
4. Merge partial results.

Non-heavy keys pass through unsalted.

## 5. Scan Overhead Model

The scan overhead is the additional time spent maintaining the sketch per record:

```
overhead(%) = (T_sketch − T_baseline) / T_baseline × 100
```

Where:
- `T_baseline` = scan time without sketch maintenance
- `T_sketch`   = scan time with CMS update + HLL update + Reservoir update per record

**Target:** < 5%.

The per-record cost is:
- CMS: d hash computations + d counter increments
- HLL: 1 hash + 1 register update
- Reservoir: 1 random number + conditional swap

All O(1) per record. The constant factor depends on hash function choice and
memory access patterns.

## 6. Evaluation Methodology

### 6.1 Ground Truth

For each generated dataset, compute the **exact** key frequencies. Keys with
frequency > α × (N/C) are the true heavy keys.

### 6.2 Metrics

| Metric | Definition |
|--------|-----------|
| Precision | TP / (TP + FP) — fraction of predicted heavy keys that are truly heavy |
| Recall | TP / (TP + FN) — fraction of true heavy keys that were predicted |
| F1 Score | Harmonic mean of precision and recall |
| Top-k Overlap | Jaccard similarity between predicted top-k and true top-k keys |
| Scan Overhead (%) | Time increase from sketch maintenance |
| Stage Time | Wall-clock time for the shuffle/join/group-by stage |
| Shuffle Bytes | Total bytes shuffled across the network |

### 6.3 Controlled Variables

See [experiment_plan.md](experiment_plan.md) for the full factorial design.

## 7. Assumptions and Limitations

1. The prototype assumes a **single-node scan** (no distributed sketch merging).
   Merging is straightforward for CMS (element-wise add) and HLL (register-wise max)
   but is deferred to the Spark integration phase.
2. Reservoir sampling assumes the scan processes records in a single stream. In
   Spark, each partition maintains its own reservoir; merging reservoirs is a
   known algorithm but adds complexity.
3. The confidence score formula is a proposal — it has not been validated yet.
4. CMS overestimates frequencies; it never underestimates. This biases toward
   higher recall at the cost of precision for heavy-key detection.

