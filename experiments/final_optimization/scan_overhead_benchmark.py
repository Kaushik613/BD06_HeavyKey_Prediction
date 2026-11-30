#!/usr/bin/env python3
"""Fair Python scan-overhead benchmark.

Measures the marginal cost of sketch updates (CMS + HLL + Reservoir) compared
to a baseline dict-increment loop over the SAME keys.

Both loops iterate the same pre-generated key list; the only difference is
what happens per key.

Outputs:
  experiments/final_optimization/scan_overhead_results.csv
  experiments/final_optimization/scan_overhead_summary.txt
"""
from __future__ import annotations

import csv
import os
import statistics
import sys
import time
from pathlib import Path

# ---------------------------------------------------------------------------
# Ensure project root is on sys.path
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler
from src.python.data_gen.zipf_generator import ZipfKeyGenerator

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
N = 1_000_000           # records per trial
NUM_DISTINCT = 10_000   # distinct keys
WARMUP_TRIALS = 3
MEASURED_TRIALS = 10
SKEW_LEVELS = [0.5, 1.0, 1.5, 2.0]
SEED = 42

# Sketch config (project defaults)
CMS_WIDTH = 4096
CMS_DEPTH = 5
HLL_PRECISION = 12
RES_SIZE = 1024

OUT_DIR = Path(__file__).resolve().parent
CSV_PATH = OUT_DIR / "scan_overhead_results.csv"
SUMMARY_PATH = OUT_DIR / "scan_overhead_summary.txt"


def generate_keys(skew: float, n: int = N) -> list[str]:
    """Pre-generate a list of string keys with Zipf distribution."""
    gen = ZipfKeyGenerator(num_distinct_keys=NUM_DISTINCT, zipf_s=skew, seed=SEED)
    return gen.generate(n)


def run_baseline(keys: list[str]) -> float:
    """Baseline: iterate keys and increment a plain dict (interpreted loop)."""
    freq: dict[str, int] = {}
    t0 = time.perf_counter_ns()
    for k in keys:
        freq[k] = freq.get(k, 0) + 1
    t1 = time.perf_counter_ns()
    return (t1 - t0) / 1e9


def run_sketch_individual(keys: list[str]) -> float:
    """Sketch path: individual .update/.add calls per key."""
    cms = CountMinSketch(width=CMS_WIDTH, depth=CMS_DEPTH, seed=SEED)
    hll = HyperLogLog(precision=HLL_PRECISION, seed=SEED)
    res = ReservoirSampler(size=RES_SIZE, seed=SEED)
    t0 = time.perf_counter_ns()
    for k in keys:
        cms.update(k)
        hll.add(k)
        res.add(k)
    t1 = time.perf_counter_ns()
    return (t1 - t0) / 1e9


def run_sketch_batch(keys: list[str]) -> float:
    """Sketch path: batch APIs."""
    cms = CountMinSketch(width=CMS_WIDTH, depth=CMS_DEPTH, seed=SEED)
    hll = HyperLogLog(precision=HLL_PRECISION, seed=SEED)
    res = ReservoirSampler(size=RES_SIZE, seed=SEED)
    t0 = time.perf_counter_ns()
    cms.update_batch(keys)
    hll.add_batch(keys)
    res.add_batch(keys)
    t1 = time.perf_counter_ns()
    return (t1 - t0) / 1e9


def benchmark_skew(skew: float) -> dict:
    """Run all trials for one skew level."""
    print(f"\n--- Skew α = {skew} ---")
    keys = generate_keys(skew)
    print(f"  Generated {len(keys):,} keys ({len(set(keys)):,} distinct)")

    # Warmup
    for _ in range(WARMUP_TRIALS):
        run_baseline(keys)
        run_sketch_individual(keys)
        run_sketch_batch(keys)

    baseline_times = []
    sketch_times = []
    batch_times = []
    for t in range(MEASURED_TRIALS):
        b = run_baseline(keys)
        s = run_sketch_individual(keys)
        bt = run_sketch_batch(keys)
        baseline_times.append(b)
        sketch_times.append(s)
        batch_times.append(bt)
        print(f"  Trial {t+1:2d}: base={b:.4f}s  sketch={s:.4f}s  batch={bt:.4f}s")

    b_mean = statistics.mean(baseline_times)
    s_mean = statistics.mean(sketch_times)
    bt_mean = statistics.mean(batch_times)
    s_overhead = ((s_mean - b_mean) / b_mean * 100) if b_mean > 0 else float("inf")
    bt_overhead = ((bt_mean - b_mean) / b_mean * 100) if b_mean > 0 else float("inf")

    return {
        "skew": skew,
        "n_records": N,
        "n_distinct": len(set(keys)),
        "baseline_mean_s": round(b_mean, 6),
        "baseline_stdev_s": round(statistics.stdev(baseline_times), 6),
        "sketch_indiv_mean_s": round(s_mean, 6),
        "sketch_indiv_stdev_s": round(statistics.stdev(sketch_times), 6),
        "sketch_batch_mean_s": round(bt_mean, 6),
        "sketch_batch_stdev_s": round(statistics.stdev(batch_times), 6),
        "overhead_indiv_pct": round(s_overhead, 2),
        "overhead_batch_pct": round(bt_overhead, 2),
    }


def main() -> None:
    print("=" * 60)
    print("Fair Python Scan-Overhead Benchmark")
    print(f"N={N:,}  distinct={NUM_DISTINCT:,}  warmup={WARMUP_TRIALS}  trials={MEASURED_TRIALS}")
    print("=" * 60)

    results = []
    for skew in SKEW_LEVELS:
        r = benchmark_skew(skew)
        results.append(r)

    # Write CSV
    fieldnames = list(results[0].keys())
    with open(CSV_PATH, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)
    print(f"\n✓ CSV saved: {CSV_PATH}")

    # Write summary
    lines = [
        "Fair Python Scan-Overhead Benchmark Summary",
        "=" * 50,
        f"Records per trial: {N:,}",
        f"Distinct keys: {NUM_DISTINCT:,}",
        f"Warmup trials: {WARMUP_TRIALS}  |  Measured trials: {MEASURED_TRIALS}",
        f"Sketch config: CMS w={CMS_WIDTH} d={CMS_DEPTH}, HLL p={HLL_PRECISION}, Res k={RES_SIZE}",
        "",
        f"{'Skew':>6}  {'Baseline(s)':>12}  {'Sketch(s)':>12}  {'Batch(s)':>12}  {'Ovhd(%)':>10}  {'BatchOvhd(%)':>14}",
        "-" * 75,
    ]
    for r in results:
        lines.append(
            f"{r['skew']:6.1f}  {r['baseline_mean_s']:12.4f}  "
            f"{r['sketch_indiv_mean_s']:12.4f}  {r['sketch_batch_mean_s']:12.4f}  "
            f"{r['overhead_indiv_pct']:10.1f}  {r['overhead_batch_pct']:14.1f}"
        )

    overall_indiv = statistics.mean(r["overhead_indiv_pct"] for r in results)
    overall_batch = statistics.mean(r["overhead_batch_pct"] for r in results)
    lines.extend([
        "",
        f"Mean overhead (individual): {overall_indiv:.1f}%",
        f"Mean overhead (batch):      {overall_batch:.1f}%",
        "",
        "Note: baseline is a dict.get() increment loop (interpreted Python),",
        "not collections.Counter (C-optimized). Both loops iterate the same",
        "pre-generated key list in Python.",
    ])

    summary_text = "\n".join(lines)
    with open(SUMMARY_PATH, "w") as f:
        f.write(summary_text)
    print(f"✓ Summary saved: {SUMMARY_PATH}")
    print()
    print(summary_text)


if __name__ == "__main__":
    main()
