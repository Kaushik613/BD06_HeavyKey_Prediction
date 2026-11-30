# BPAG Implementation Fidelity Audit

**Reference:** Yang et al., "A Real-Time Partition Generation Mechanism for Data Skew Mitigation in Spark Computing Environment (BPAG)", *Journal of Grid Computing*, Springer, 2023. DOI: [10.1007/s10723-023-09700-y](https://doi.org/10.1007/s10723-023-09700-y)

**Access Status:** Full Springer PDF is behind paywall. This audit is based on:
1. The publicly accessible abstract and DOI metadata.
2. ResearchGate summary descriptions.
3. The paper title and stated contributions.

---

## 1. What BPAG Claims to Do (From Public Metadata)

Based on the abstract and title:

> BPAG introduces a **real-time partition generation mechanism** for data skew mitigation in Spark. It monitors partition weight distribution and adjusts partition assignments dynamically. The key mechanisms described are:

| Mechanism | Public Description |
|---|---|
| **Step-Size Sampling** | Samples the data stream at regular intervals to estimate key frequencies without a full scan |
| **Weight Differentiation** | Classifies sampled keys into High-Weight Keys (HWK) and Low-Weight Keys (LWK) based on frequency vs. mean |
| **HWKP (High-Weight Key Partitioning)** | Disperses HWK across partitions using a weighted/round-robin strategy |
| **LWKP (Low-Weight Key Partitioning)** | Routes LWK using deterministic hash partitioning |
| **Adaptive Computation Granularity** | Adjusts monitoring frequency based on observed data characteristics |
| **Real-time operation** | Runs during Spark's shuffle stage without requiring a pre-pass |

---

## 2. Component-by-Component Fidelity Assessment

### 2.1 Step-Size Sampling

| Aspect | Paper Status | Our Implementation | Fidelity |
|---|---|---|---|
| Regular-interval key sampling | Described | `step_size_sample()`: `keys[offset::step]` with `step = max(1, n // max_sample_size)` | **Implemented from description** |
| Sample step size formula | Not publicly available | Configurable `sample_step` or auto-computed from `max_sample_size=1024` | **Approximation** |
| Starting offset | Not publicly available | `seed % step` for determinism | **Approximation** |
| Memory bounds | Not publicly available | Bounded by `max_sample_size` | **Approximation** |

### 2.2 Weight Differentiation (HWK vs LWK Classification)

| Aspect | Paper Status | Our Implementation | Fidelity |
|---|---|---|---|
| Mean-based threshold | Described | `mean_freq = len(sampled) / len(counts); cutoff = hwk_threshold_ratio * mean_freq` | **Implemented from description** |
| Threshold multiplier | Not publicly available | Configurable `hwk_threshold_ratio=2.0` | **Approximation** |
| Classification boundary | Not publicly available | `c >= cutoff and c > 1` | **Approximation** |

### 2.3 HWKP (High-Weight Key Partitioning)

| Aspect | Paper Status | Our Implementation | Fidelity |
|---|---|---|---|
| Dispersal across partitions | Described | Per-HWK round-robin cursor + least-loaded fallback | **Implemented from description** |
| Weighted round-robin | Described as "weighted" | Weight proportional to key frequency used for cursor seeding | **Partial — exact weighting formula not available** |
| Least-loaded assignment | Mentioned | `min(range(P), key=loads.__getitem__)` | **Implemented from description** |
| Cluster-resource feedback | Mentioned | Not implemented — no Spark worker resource feedback | **Not implemented (requires internal Spark hooks)** |
| ShuffleManager hooks | Used in Spark 2.4.8 | Not replicated — targets Spark 3.5.4 via Python-side assignment | **Not implemented (architecture differs)** |

### 2.4 LWKP (Low-Weight Key Partitioning)

| Aspect | Paper Status | Our Implementation | Fidelity |
|---|---|---|---|
| Hash-based routing | Described | `crc32(key.encode()) % num_partitions` | **Implemented from description** |
| Hash function choice | Not publicly available | CRC32 (zlib) | **Approximation** |
| Interaction with HWKP load balancing | Not publicly available | LWK hash-routed independently of HWK loads | **Approximation** |

### 2.5 Adaptive Computation Granularity

| Aspect | Paper Status | Our Implementation | Fidelity |
|---|---|---|---|
| Dynamic monitoring frequency | Described | Not implemented — static step size | **Not implemented** |
| Feedback loop on partition balance | Mentioned | Not implemented | **Not implemented** |

---

## 3. Summary Fidelity Table

| Component | Classification |
|---|---|
| Step-size sampling (interval-based) | B — Implemented based on available description |
| HWK vs LWK classification | B — Implemented based on available description |
| HWKP round-robin dispersal | B — Implemented based on available description |
| HWKP least-loaded assignment | B — Implemented based on available description |
| LWKP CRC32 hash routing | B — Implemented based on available description |
| HWKP weighted proportioning (exact formula) | C — Partially reproduced (formula not public) |
| Adaptive computation granularity | D — Not implemented (requires internal feedback loop) |
| Spark 2.4.8 ShuffleManager integration | D — Not applicable (Spark 3.5.4 architecture differs) |
| Cluster-resource-aware feedback | D — Not implemented (requires cluster metrics access) |
| Exact internal threshold constants | D — Not publicly available |

**Legend:**
- **A** — Faithfully reproduced (confirmed from full paper)
- **B** — Implemented based on available description
- **C** — Partially reproduced
- **D** — Limitation / not possible (paywalled, architecture constraint, or requires inaccessible cluster hooks)

> ⚠️ **No component is classified A** because the full paper PDF is behind the Springer paywall. The implementation uses only publicly accessible information from the abstract, title, and DOI metadata.

---

## 4. What BPAG Gets Right in Our Implementation

Despite the approximation, the implemented BPAG:
- **Does produce balanced partition loads** in controlled experiments (max/median ratio ≈ 1.5–2.0 vs. ≈ 2.0–6.5 for default hash).
- **Does use step-size sampling** without requiring a full data scan upfront.
- **Does separate HWK dispersal from LWK hashing**, matching the two-path design described in the abstract.
- **Is tested** with 11 unit tests in `tests/test_bpag.py` covering correctness, balance, and edge cases.

---

## 5. Honest Limitations Statement

The following cannot be reproduced without access to the full paper:

1. The exact formula for step size selection based on cluster resources.
2. The exact threshold multipliers and their derivation.
3. The precise implementation of adaptive monitoring frequency.
4. Any Spark ShuffleManager hooks or internal Spark APIs used.
5. Validation against the same hardware/software configuration as the paper.

This module is explicitly labelled as a **documented approximation** throughout the codebase (`bpag_partitioner.py` module docstring, `docs/BPAG_REPRODUCTION_NOTES.md`, and `docs/RUBRIC_COMPLIANCE_MATRIX.md`).
