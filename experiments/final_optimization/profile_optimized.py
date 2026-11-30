#!/usr/bin/env python3
"""Profile the optimized sketch implementations to measure improvement.

Runs the same cProfile analysis as the root-cause diagnosis, now against
the optimized CMS (double hashing, native lists), HLL (bytearray, bit_length),
and Reservoir (Algorithm L).

Outputs:
  experiments/final_optimization/profile_optimized_results.txt
"""
from __future__ import annotations

import cProfile
import pstats
import sys
import time
from collections import Counter
from io import StringIO
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler
from src.python.data_gen.zipf_generator import ZipfKeyGenerator

N = 100_000
NUM_DISTINCT = 1000
SKEW = 1.0
SEED = 42

OUT_DIR = Path(__file__).resolve().parent


def main() -> None:
    gen = ZipfKeyGenerator(num_distinct_keys=NUM_DISTINCT, zipf_s=SKEW, seed=SEED)
    keys = gen.generate(N)

    lines = ["Optimized Sketch Profile Results", "=" * 50, ""]

    # --- Counter baseline ---
    t0 = time.perf_counter()
    _ = Counter(keys)
    t_counter = time.perf_counter() - t0
    lines.append(f"Counter(keys) baseline: {t_counter:.6f}s")

    # --- Dict baseline ---
    freq: dict[str, int] = {}
    t0 = time.perf_counter()
    for k in keys:
        freq[k] = freq.get(k, 0) + 1
    t_dict = time.perf_counter() - t0
    lines.append(f"Dict loop baseline:     {t_dict:.6f}s")

    # --- Sketch (individual) ---
    cms = CountMinSketch(seed=SEED)
    hll = HyperLogLog(seed=SEED)
    res = ReservoirSampler(seed=SEED)
    t0 = time.perf_counter()
    for k in keys:
        cms.update(k)
        hll.add(k)
        res.add(k)
    t_sketch = time.perf_counter() - t0
    lines.append(f"Sketch loop (indiv):    {t_sketch:.6f}s")
    if t_dict > 0:
        lines.append(f"  Overhead vs dict:     {(t_sketch-t_dict)/t_dict*100:.1f}%")
    if t_counter > 0:
        lines.append(f"  Overhead vs Counter:  {(t_sketch-t_counter)/t_counter*100:.1f}%")

    # --- Sketch (batch) ---
    cms2 = CountMinSketch(seed=SEED)
    hll2 = HyperLogLog(seed=SEED)
    res2 = ReservoirSampler(seed=SEED)
    t0 = time.perf_counter()
    cms2.update_batch(keys)
    hll2.add_batch(keys)
    res2.add_batch(keys)
    t_batch = time.perf_counter() - t0
    lines.append(f"Sketch loop (batch):    {t_batch:.6f}s")
    if t_dict > 0:
        lines.append(f"  Overhead vs dict:     {(t_batch-t_dict)/t_dict*100:.1f}%")

    # --- cProfile details ---
    lines.extend(["", "--- cProfile (individual loop) ---", ""])
    pr = cProfile.Profile()
    cms3 = CountMinSketch(seed=SEED)
    hll3 = HyperLogLog(seed=SEED)
    res3 = ReservoirSampler(seed=SEED)
    pr.enable()
    for k in keys:
        cms3.update(k)
        hll3.add(k)
        res3.add(k)
    pr.disable()

    s = StringIO()
    ps = pstats.Stats(pr, stream=s)
    ps.sort_stats("cumulative")
    ps.print_stats(30)
    lines.append(s.getvalue())

    # --- Verify correctness ---
    lines.extend(["", "--- Correctness check ---"])
    test_key = keys[0]
    est1 = cms.estimate(test_key)
    est3 = cms3.estimate(test_key)
    true_count = sum(1 for k in keys if k == test_key)
    lines.append(f"Key '{test_key}': true_count={true_count}, est(cms)={est1}, est(cms3)={est3}")
    lines.append(f"  CMS never underestimates: {est1 >= true_count and est3 >= true_count}")
    lines.append(f"HLL cardinality: {hll.estimate_cardinality():.0f} (true: {len(set(keys))})")
    lines.append(f"Reservoir size: {len(res.reservoir)}")

    output = "\n".join(lines)
    out_path = OUT_DIR / "profile_optimized_results.txt"
    with open(out_path, "w") as f:
        f.write(output)
    print(output)
    print(f"\n✓ Saved: {out_path}")


if __name__ == "__main__":
    main()
