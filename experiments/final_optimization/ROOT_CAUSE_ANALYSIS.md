# Root-Cause Analysis of High Python Sketch Scan Overhead

## 1. Observed Baseline vs. Sketch Overhead

Prior benchmarks reported extreme Python scan overhead percentages:
- **Tuning study (`tune_sketches.py`, $N=100{,}000$):** `2,547.84%–2,620.47%` mean overhead
- **Pilot (`run_experiments.py`, $N=100{,}000$):** `2,797.07%` mean overhead
- **TPC-DS (`tpcds_experiment.py`, $N=28{,}810$):** `7,871.69%` mean overhead

## 2. `cProfile` Diagnosis ($N=100{,}000$, Zipf $s=1.0$, default config `w=4096, d=5, p=12, k=1024`)

Profiling the unoptimized sketch loop (`cms.update(k); hll.add(k); res.add(k)`) vs. a baseline `Counter` loop (`0.0203s`) and `dict.get` loop (`0.0139s`) revealed **2,638,569 Python function calls** (`26.4` function calls per record) and a total sketch loop time of **0.884s** (under `cProfile`) / **0.9525s** wall time:

| Component | `cumtime` (s) | Share | Primary Bottleneck |
|---|---:|---:|---|
| `CountMinSketch.update` | 0.431s | 48.8% | 500,000 `self._hash` + `mmh3.hash` calls (`0.177s`) and 500,000 NumPy 2D tuple-indexed updates `self.table[i, j] += count` (`0.254s`) |
| `ReservoirSampler.add` | 0.261s | 29.5% | `self._rng.randint(0, self.count - 1)` -> `randrange` -> `_randbelow_with_getrandbits` called on every record after fill (`98,976` calls, `0.198s`) |
| `HyperLogLog.add` | 0.192s | 21.7% | `mmh3.hash` (`0.033s`), Python `for`-loop `_leading_zeros` (`0.046s`), and NumPy `uint8` scalar indexing + `max()` (`0.096s`) |

## 3. Root Causes Identified

1. **Redundant hashing (6 `mmh3.hash` calls per record):** CMS calls `mmh3.hash` `depth=5` times and HLL calls it a 6th time on the exact same key.
2. **NumPy scalar indexing inside Python per-record loops:** `np.ndarray[i, j]` and `np.ndarray[idx]` box/unbox NumPy scalar objects on every access, making them much slower than native Python `list[int]` or `bytearray` for scalar updates.
3. **Interpreted bit-scan loop in `HyperLogLog._leading_zeros`:** Loops up to 20 times in Python per record instead of using `int.bit_length()` in C.
4. **Per-element `random.randint()` in `ReservoirSampler`:** Algorithm R invokes Python's `randint` -> `randrange` stack on every single item after `reservoir` reaches `size`, whereas Vitter's **Algorithm L** skips geometrically distributed intervals in $O(1)$ without touching the RNG on skipped elements.
5. **Micro-baseline amplification in TPC-DS (`7,872%`):** `tpcds_experiment.py` timed `Counter(skewed_keys)` (a single C call taking ~1.2 ms on 28,810 rows) against an interpreted Python loop (~98 ms), amplifying relative overhead.

