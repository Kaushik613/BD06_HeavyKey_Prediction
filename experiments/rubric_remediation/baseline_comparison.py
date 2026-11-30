"""Phase 7: Five-Strategy Baseline Comparison on Zipf-Skewed Data.

Strategies compared (all in Python, measuring partition-level metrics):
  1) Default hash partitioning (key hash % num_partitions)
  2) Spark AQE-style split (post-hoc: split any partition > 2x mean)
  3) BPAG approximation (step-size sampling + HWKP/LWKP)
  4) Predictor-driven salting (CMS + HLL + Reservoir)
  5) Oracle salting (ground-truth heavy keys — upper reference)

This script runs entirely in Python to compare partition load balance,
imbalance ratio, and correctness across the five strategies for
Zipf skew levels 0.5, 1.0, 1.5, 2.0.

It then produces:
  - baseline_comparison_results.csv
  - baseline_comparison_plots (bar charts, grouped by strategy)
"""
from __future__ import annotations

import csv
import hashlib
import statistics
import sys
import time
from collections import Counter
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.python.data_gen.zipf_generator import ZipfKeyGenerator
from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.salting.salting_strategy import SaltingStrategy
from src.python.evaluation.metrics import compute_precision_recall, top_k_overlap
from src.python.bpag.bpag_partitioner import BPAGPartitioner

OUT_DIR = ROOT / "experiments" / "rubric_remediation"
OUT_DIR.mkdir(parents=True, exist_ok=True)

# Constants
N_RECORDS = 200_000
N_DISTINCT = 10_000
SKEWS = [0.5, 1.0, 1.5, 2.0]
NUM_PARTITIONS = 8
SALT_FACTOR = 8
ALPHA = 5.0
CMS_WIDTH = 4096
CMS_DEPTH = 5
HLL_PRECISION = 12
RESERVOIR_SIZE = 1024
SEED = 42


def _hash_partition(key: str, num_partitions: int) -> int:
    """Deterministic hash partition mirroring Spark's default."""
    h = int(hashlib.md5(key.encode()).hexdigest(), 16)
    return h % num_partitions


def strategy_default(keys: list[str]) -> list[int]:
    """Default hash partitioning."""
    return [_hash_partition(k, NUM_PARTITIONS) for k in keys]


def strategy_aqe_split(keys: list[str]) -> list[int]:
    """Simulate AQE post-shuffle skew-join split.

    First partitions by hash, then any partition exceeding 2x the mean
    is split into sub-partitions by round-robin over its records.
    This approximates Spark 3's AQE skew join optimization.
    """
    partitions = strategy_default(keys)
    loads = Counter(partitions)
    mean_load = len(keys) / NUM_PARTITIONS
    skew_threshold = 2.0 * mean_load

    # Identify overloaded partitions
    overloaded = {p for p, count in loads.items() if count > skew_threshold}
    if not overloaded:
        return partitions

    # Split overloaded partitions: redistribute their records round-robin
    # across virtual sub-partitions (we keep same total partition count
    # but redistribute within the overloaded ones to simulate the split)
    split_counters: dict[int, int] = {p: 0 for p in overloaded}
    result = list(partitions)
    for i, pid in enumerate(partitions):
        if pid in overloaded:
            # Round-robin across all partitions to spread load
            result[i] = split_counters[pid] % NUM_PARTITIONS
            split_counters[pid] += 1

    return result


def strategy_bpag(keys: list[str], seed: int) -> list[int]:
    """BPAG step-size sampling + HWKP/LWKP."""
    bpag = BPAGPartitioner(
        num_partitions=NUM_PARTITIONS,
        max_sample_size=1024,
        hwk_threshold_ratio=2.0,
        seed=seed,
    )
    assignments, _plan = bpag.partition_records(keys)
    return assignments


def strategy_predictor(keys: list[str], seed: int) -> tuple[list[int], set[str], float]:
    """Predictor-driven salting with CMS + HLL + Reservoir."""
    cms = CountMinSketch(width=CMS_WIDTH, depth=CMS_DEPTH, seed=seed)
    hll = HyperLogLog(precision=HLL_PRECISION, seed=seed)
    res = ReservoirSampler(size=RESERVOIR_SIZE, seed=seed)

    t0 = time.perf_counter()
    for k in keys:
        cms.update(k)
        hll.add(k)
        res.add(k)
    scan_time = time.perf_counter() - t0

    predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=ALPHA)
    preds = predictor.predict()
    pred_set = {p.key for p in preds}

    salter = SaltingStrategy(pred_set, salt_factor=SALT_FACTOR, seed=seed)
    salted_keys = salter.salt_batch(keys)
    partitions = [_hash_partition(sk, NUM_PARTITIONS) for sk in salted_keys]
    return partitions, pred_set, scan_time


def strategy_oracle(keys: list[str], exact: Counter, seed: int) -> list[int]:
    """Oracle salting with exact heavy keys (upper reference)."""
    threshold = ALPHA * (len(keys) / N_DISTINCT)
    true_heavy = {k for k, c in exact.items() if c >= threshold}
    salter = SaltingStrategy(true_heavy, salt_factor=SALT_FACTOR, seed=seed)
    salted_keys = salter.salt_batch(keys)
    return [_hash_partition(sk, NUM_PARTITIONS) for sk in salted_keys]


def compute_metrics(assignments: list[int], n_records: int) -> dict:
    """Compute partition load metrics."""
    loads = [0] * NUM_PARTITIONS
    for p in assignments:
        loads[p] += 1
    max_load = max(loads)
    min_load = min(loads)
    mean_load = n_records / NUM_PARTITIONS
    imbalance = max_load / mean_load if mean_load > 0 else 0.0
    cv = statistics.stdev(loads) / mean_load if mean_load > 0 else 0.0
    return {
        "max_partition_load": max_load,
        "min_partition_load": min_load,
        "mean_partition_load": round(mean_load, 1),
        "imbalance_ratio": round(imbalance, 4),
        "load_cv": round(cv, 4),
        "partition_loads": loads,
    }


def run_correctness_check(keys: list[str], assignments: list[int]) -> bool:
    """Verify every record is accounted for and partition IDs are valid."""
    if len(keys) != len(assignments):
        return False
    if any(p < 0 or p >= NUM_PARTITIONS for p in assignments):
        return False
    return True


def main() -> None:
    rows = []
    all_partition_data = {}  # For stacked bar chart

    print("=" * 70)
    print("FIVE-STRATEGY BASELINE COMPARISON")
    print(f"N={N_RECORDS:,}  distinct={N_DISTINCT:,}  partitions={NUM_PARTITIONS}  "
          f"salt_factor={SALT_FACTOR}  alpha={ALPHA}")
    print("=" * 70)

    for skew in SKEWS:
        seed = SEED + int(skew * 100)
        gen = ZipfKeyGenerator(num_distinct_keys=N_DISTINCT, zipf_s=skew, seed=seed)
        keys = gen.generate(N_RECORDS)
        exact = Counter(keys)
        threshold = ALPHA * (N_RECORDS / N_DISTINCT)
        true_heavy = {k for k, c in exact.items() if c >= threshold}
        true_top100 = [k for k, _ in exact.most_common(100)]

        print(f"\n--- Zipf s={skew} | true_heavy={len(true_heavy)} ---")

        strategies: list[tuple[str, list[int], dict]] = []

        # 1. Default
        t0 = time.perf_counter()
        default_parts = strategy_default(keys)
        default_time = time.perf_counter() - t0
        strategies.append(("Default", default_parts, {"scan_time": default_time}))

        # 2. AQE Split
        t0 = time.perf_counter()
        aqe_parts = strategy_aqe_split(keys)
        aqe_time = time.perf_counter() - t0
        strategies.append(("AQE_Split", aqe_parts, {"scan_time": aqe_time}))

        # 3. BPAG
        t0 = time.perf_counter()
        bpag_parts = strategy_bpag(keys, seed)
        bpag_time = time.perf_counter() - t0
        strategies.append(("BPAG", bpag_parts, {"scan_time": bpag_time}))

        # 4. Predictor
        t0 = time.perf_counter()
        pred_parts, pred_heavy, pred_scan_time = strategy_predictor(keys, seed)
        pred_time = time.perf_counter() - t0
        pred_metrics = compute_precision_recall(pred_heavy, true_heavy)
        strategies.append(("Predictor", pred_parts, {
            "scan_time": pred_time,
            "sketch_scan_time": pred_scan_time,
            "precision": pred_metrics.precision,
            "recall": pred_metrics.recall,
            "f1": pred_metrics.f1_score,
            "tp": pred_metrics.true_positives,
            "fp": pred_metrics.false_positives,
            "fn": pred_metrics.false_negatives,
            "heavy_keys_predicted": len(pred_heavy),
        }))

        # 5. Oracle
        t0 = time.perf_counter()
        oracle_parts = strategy_oracle(keys, exact, seed)
        oracle_time = time.perf_counter() - t0
        strategies.append(("Oracle", oracle_parts, {
            "scan_time": oracle_time,
            "heavy_keys_used": len(true_heavy),
        }))

        for name, parts, extra in strategies:
            m = compute_metrics(parts, N_RECORDS)
            correct = run_correctness_check(keys, parts)
            overhead_pct = ((extra.get("scan_time", 0) - default_time) / default_time * 100
                           if default_time > 0 else 0.0)

            row = {
                "zipf_s": skew,
                "strategy": name,
                "records": N_RECORDS,
                "distinct_keys": N_DISTINCT,
                "true_heavy_count": len(true_heavy),
                "max_partition_load": m["max_partition_load"],
                "min_partition_load": m["min_partition_load"],
                "mean_partition_load": m["mean_partition_load"],
                "imbalance_ratio": m["imbalance_ratio"],
                "load_cv": m["load_cv"],
                "scan_time_sec": round(extra.get("scan_time", 0), 6),
                "overhead_vs_default_pct": round(overhead_pct, 2),
                "correctness": correct,
            }
            # Add predictor-specific fields
            for field in ["precision", "recall", "f1", "tp", "fp", "fn",
                          "heavy_keys_predicted", "sketch_scan_time", "heavy_keys_used"]:
                row[field] = extra.get(field, "")

            rows.append(row)
            all_partition_data[(skew, name)] = m["partition_loads"]

            print(f"  {name:12s}: max_load={m['max_partition_load']:>7,}  "
                  f"imbalance={m['imbalance_ratio']:.3f}  "
                  f"CV={m['load_cv']:.3f}  correct={correct}")

    # Write CSV
    csv_path = OUT_DIR / "baseline_comparison_results.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print(f"\nResults CSV: {csv_path}")

    # ---- Plots ----
    strategy_names = ["Default", "AQE_Split", "BPAG", "Predictor", "Oracle"]
    colors = ["#e74c3c", "#f39c12", "#3498db", "#2ecc71", "#9b59b6"]

    # Plot 1: Imbalance Ratio grouped bar chart
    fig, ax = plt.subplots(figsize=(10, 6))
    x = np.arange(len(SKEWS))
    width = 0.15
    for i, (sname, color) in enumerate(zip(strategy_names, colors)):
        vals = [next(r["imbalance_ratio"] for r in rows
                     if r["zipf_s"] == s and r["strategy"] == sname) for s in SKEWS]
        ax.bar(x + i * width, vals, width, label=sname, color=color, edgecolor="white")
    ax.set_xlabel("Zipf Skew (s)")
    ax.set_ylabel("Imbalance Ratio (max/mean)")
    ax.set_title("Partition Imbalance: Five Strategies Compared")
    ax.set_xticks(x + width * 2)
    ax.set_xticklabels([str(s) for s in SKEWS])
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUT_DIR / "baseline_imbalance_comparison.png", dpi=180)
    plt.close()

    # Plot 2: Max Partition Load
    fig, ax = plt.subplots(figsize=(10, 6))
    for i, (sname, color) in enumerate(zip(strategy_names, colors)):
        vals = [next(r["max_partition_load"] for r in rows
                     if r["zipf_s"] == s and r["strategy"] == sname) for s in SKEWS]
        ax.bar(x + i * width, vals, width, label=sname, color=color, edgecolor="white")
    ax.set_xlabel("Zipf Skew (s)")
    ax.set_ylabel("Maximum Partition Load (records)")
    ax.set_title("Maximum Partition Load: Five Strategies Compared")
    ax.set_xticks(x + width * 2)
    ax.set_xticklabels([str(s) for s in SKEWS])
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUT_DIR / "baseline_max_load_comparison.png", dpi=180)
    plt.close()

    # Plot 3: Load CV (coefficient of variation)
    fig, ax = plt.subplots(figsize=(10, 6))
    for i, (sname, color) in enumerate(zip(strategy_names, colors)):
        vals = [next(r["load_cv"] for r in rows
                     if r["zipf_s"] == s and r["strategy"] == sname) for s in SKEWS]
        ax.bar(x + i * width, vals, width, label=sname, color=color, edgecolor="white")
    ax.set_xlabel("Zipf Skew (s)")
    ax.set_ylabel("Coefficient of Variation (Load)")
    ax.set_title("Partition Load Variability (CV): Five Strategies Compared")
    ax.set_xticks(x + width * 2)
    ax.set_xticklabels([str(s) for s in SKEWS])
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUT_DIR / "baseline_load_cv_comparison.png", dpi=180)
    plt.close()

    # Plot 4: Scan overhead percentage vs default
    fig, ax = plt.subplots(figsize=(10, 6))
    for i, (sname, color) in enumerate(zip(strategy_names, colors)):
        vals = [next(r["overhead_vs_default_pct"] for r in rows
                     if r["zipf_s"] == s and r["strategy"] == sname) for s in SKEWS]
        ax.bar(x + i * width, vals, width, label=sname, color=color, edgecolor="white")
    ax.set_xlabel("Zipf Skew (s)")
    ax.set_ylabel("Scan Overhead vs Default (%)")
    ax.set_title("Scan-Stage Overhead Relative to Default Hash Partitioning")
    ax.set_xticks(x + width * 2)
    ax.set_xticklabels([str(s) for s in SKEWS])
    ax.axhline(y=5.0, color="red", linestyle="--", linewidth=0.8, label="5% target")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUT_DIR / "baseline_scan_overhead.png", dpi=180)
    plt.close()

    print(f"Plots saved to {OUT_DIR}")
    print("BASELINE COMPARISON COMPLETE.")


if __name__ == "__main__":
    main()

