#!/usr/bin/env python3
"""Pareto accuracy/memory/overhead trade-off study.

Evaluates multiple sketch configurations across the parameter space:
  CMS width  × CMS depth × HLL precision × Reservoir size

For each configuration, measures:
  - Heavy-key prediction F1 score
  - Memory footprint (bytes)
  - Scan overhead vs dict baseline (%)

Outputs:
  experiments/final_optimization/pareto_results.csv
  experiments/final_optimization/pareto_f1_vs_overhead.png
  experiments/final_optimization/pareto_f1_vs_memory.png
"""
from __future__ import annotations

import csv
import os
import statistics
import sys
import time
from collections import Counter
from itertools import product
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.data_gen.zipf_generator import ZipfKeyGenerator
from src.python.evaluation.metrics import compute_precision_recall

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
N = 200_000
NUM_DISTINCT = 5000
SKEW = 1.0
SEED = 42
TIMING_TRIALS = 3
THRESHOLD_MULT = 5.0

# Parameter grid (5 x 2 x 3 x 2 = 60 configs)
CMS_WIDTHS = [512, 1024, 2048, 4096, 8192]
CMS_DEPTHS = [3, 5]
HLL_PRECISIONS = [10, 12, 14]
RES_SIZES = [256, 1024]

OUT_DIR = Path(__file__).resolve().parent
CSV_PATH = OUT_DIR / "pareto_results.csv"


def run_config(
    cms_w: int, cms_d: int, hll_p: int, res_k: int, keys: list[str], true_heavy: set[str]
) -> dict:
    """Evaluate one configuration."""
    # --- Accuracy ---
    cms = CountMinSketch(width=cms_w, depth=cms_d, seed=SEED)
    hll = HyperLogLog(precision=hll_p, seed=SEED)
    res = ReservoirSampler(size=res_k, seed=SEED)
    for k in keys:
        cms.update(k)
        hll.add(k)
        res.add(k)

    predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=THRESHOLD_MULT)
    predictions = predictor.predict()
    predicted_keys = {r.key for r in predictions}
    m = compute_precision_recall(predicted_keys, true_heavy)
    prec, rec, f1 = m.precision, m.recall, m.f1_score

    mem = cms.memory_bytes() + hll.memory_bytes() + res.memory_bytes()

    # --- Overhead ---
    # Baseline timing
    base_times = []
    for _ in range(TIMING_TRIALS):
        freq: dict[str, int] = {}
        t0 = time.perf_counter_ns()
        for k in keys:
            freq[k] = freq.get(k, 0) + 1
        t1 = time.perf_counter_ns()
        base_times.append((t1 - t0) / 1e9)

    sketch_times = []
    for _ in range(TIMING_TRIALS):
        c = CountMinSketch(width=cms_w, depth=cms_d, seed=SEED)
        h = HyperLogLog(precision=hll_p, seed=SEED)
        r = ReservoirSampler(size=res_k, seed=SEED)
        t0 = time.perf_counter_ns()
        for k in keys:
            c.update(k)
            h.add(k)
            r.add(k)
        t1 = time.perf_counter_ns()
        sketch_times.append((t1 - t0) / 1e9)

    b_mean = statistics.mean(base_times)
    s_mean = statistics.mean(sketch_times)
    overhead = ((s_mean - b_mean) / b_mean * 100) if b_mean > 0 else float("inf")

    return {
        "cms_width": cms_w,
        "cms_depth": cms_d,
        "hll_precision": hll_p,
        "res_size": res_k,
        "precision": round(prec, 4),
        "recall": round(rec, 4),
        "f1": round(f1, 4),
        "memory_bytes": mem,
        "memory_kb": round(mem / 1024, 2),
        "baseline_s": round(b_mean, 4),
        "sketch_s": round(s_mean, 4),
        "overhead_pct": round(overhead, 2),
    }


def make_plots(results: list[dict]) -> None:
    """Generate Pareto plots."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("  matplotlib not available — skipping plots")
        return

    f1s = [r["f1"] for r in results]
    overheads = [r["overhead_pct"] for r in results]
    mems = [r["memory_kb"] for r in results]

    # F1 vs Overhead
    fig, ax = plt.subplots(figsize=(10, 7))
    sc = ax.scatter(overheads, f1s, c=mems, cmap="viridis", s=40, alpha=0.7, edgecolors="k", linewidth=0.3)
    ax.set_xlabel("Scan Overhead (%)", fontsize=12)
    ax.set_ylabel("F1 Score", fontsize=12)
    ax.set_title("Pareto: F1 Score vs Scan Overhead\n(color = memory KB)", fontsize=13)
    cb = plt.colorbar(sc, ax=ax)
    cb.set_label("Memory (KB)")
    ax.grid(True, alpha=0.3)
    fig.tight_layout()
    fig.savefig(OUT_DIR / "pareto_f1_vs_overhead.png", dpi=150)
    plt.close(fig)
    print(f"  ✓ pareto_f1_vs_overhead.png")

    # F1 vs Memory
    fig, ax = plt.subplots(figsize=(10, 7))
    sc = ax.scatter(mems, f1s, c=overheads, cmap="coolwarm", s=40, alpha=0.7, edgecolors="k", linewidth=0.3)
    ax.set_xlabel("Memory (KB)", fontsize=12)
    ax.set_ylabel("F1 Score", fontsize=12)
    ax.set_title("Pareto: F1 Score vs Memory\n(color = overhead %)", fontsize=13)
    cb = plt.colorbar(sc, ax=ax)
    cb.set_label("Overhead (%)")
    ax.grid(True, alpha=0.3)
    fig.tight_layout()
    fig.savefig(OUT_DIR / "pareto_f1_vs_memory.png", dpi=150)
    plt.close(fig)
    print(f"  ✓ pareto_f1_vs_memory.png")


def main() -> None:
    print("=" * 60)
    print("Pareto Accuracy/Memory/Overhead Trade-off Study")
    print(f"N={N:,}  distinct={NUM_DISTINCT:,}  skew={SKEW}")
    print("=" * 60)

    # Generate keys and ground truth
    gen = ZipfKeyGenerator(num_distinct_keys=NUM_DISTINCT, zipf_s=SKEW, seed=SEED)
    keys = gen.generate(N)
    exact = Counter(keys)
    threshold_true = THRESHOLD_MULT * (N / NUM_DISTINCT)
    true_heavy = {k for k, c in exact.items() if c >= threshold_true}
    print(f"Generated {len(keys):,} keys, {len(true_heavy)} true heavy keys")

    # Build parameter grid — full grid would be large, sample representative combos
    configs = list(product(CMS_WIDTHS, CMS_DEPTHS, HLL_PRECISIONS, RES_SIZES))
    print(f"Total configurations: {len(configs)}")

    results = []
    for i, (cw, cd, hp, rk) in enumerate(configs):
        if (i + 1) % 10 == 0 or i == 0:
            print(f"  Config {i+1}/{len(configs)}: w={cw} d={cd} p={hp} k={rk}")
        r = run_config(cw, cd, hp, rk, keys, true_heavy)
        results.append(r)

    # Write CSV
    fieldnames = list(results[0].keys())
    with open(CSV_PATH, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)
    print(f"\n✓ CSV saved: {CSV_PATH}")

    # Make plots
    make_plots(results)

    # Find best balanced config (maximize F1, minimize overhead)
    # Score = F1 - 0.001 * overhead (penalize high overhead mildly)
    scored = [(r, r["f1"] - 0.001 * r["overhead_pct"]) for r in results]
    scored.sort(key=lambda x: x[1], reverse=True)
    best = scored[0][0]
    print(f"\n--- Best balanced config ---")
    for k, v in best.items():
        print(f"  {k}: {v}")

    # Find Pareto frontier
    # A config is Pareto-optimal if no other config has BOTH higher F1 AND lower overhead
    pareto = []
    for r in results:
        dominated = False
        for other in results:
            if other["f1"] > r["f1"] and other["overhead_pct"] < r["overhead_pct"]:
                dominated = True
                break
        if not dominated:
            pareto.append(r)
    pareto.sort(key=lambda x: x["overhead_pct"])
    print(f"\nPareto-optimal configs: {len(pareto)}")
    for p in pareto[:10]:
        print(f"  F1={p['f1']:.3f}  Overhead={p['overhead_pct']:.0f}%  Mem={p['memory_kb']:.0f}KB  "
              f"w={p['cms_width']} d={p['cms_depth']} p={p['hll_precision']} k={p['res_size']}")


if __name__ == "__main__":
    main()
