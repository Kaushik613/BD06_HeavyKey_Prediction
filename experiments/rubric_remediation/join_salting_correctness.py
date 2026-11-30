"""Phase 9: Join Salting Correctness and FP/FN Impact Analysis.

Verifies that:
  1. Salted group-by aggregation produces exact same counts as unsalted.
  2. Salted join produces exact same result set as unsalted join.
  3. Documents the impact of false positives (over-salting) and false
     negatives (missed heavy keys) on partition balance.

This is a pure-Python correctness test (no Spark required).
"""
from __future__ import annotations

import csv
import hashlib
import statistics
import sys
from collections import Counter, defaultdict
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
from src.python.evaluation.metrics import compute_precision_recall

OUT_DIR = ROOT / "experiments" / "rubric_remediation"
OUT_DIR.mkdir(parents=True, exist_ok=True)

NUM_PARTITIONS = 8
SALT_FACTOR = 8
ALPHA = 5.0
N_RECORDS = 100_000
N_DISTINCT = 5_000
SEED = 42


def _hash_partition(key: str, num_partitions: int) -> int:
    h = int(hashlib.md5(key.encode()).hexdigest(), 16)
    return h % num_partitions


def test_groupby_correctness(keys: list[str], heavy_set: set[str], label: str) -> dict:
    """Verify group-by aggregation correctness after salting.

    Steps:
      1. Compute exact counts from original keys.
      2. Salt keys, compute counts on salted keys.
      3. Un-salt by stripping suffix, re-aggregate.
      4. Compare with original.
    """
    # Ground truth
    exact_counts = Counter(keys)

    # Salt
    salter = SaltingStrategy(heavy_set, salt_factor=SALT_FACTOR, seed=SEED)
    salted_keys = salter.salt_batch(keys)

    # Partial aggregation on salted keys
    salted_counts = Counter(salted_keys)

    # Un-salt: strip _salt_X suffix and re-aggregate
    unsalted_counts: Counter[str] = Counter()
    for sk, count in salted_counts.items():
        # Find original key by stripping salt suffix
        if "_salt_" in sk:
            original = sk.rsplit("_salt_", 1)[0]
        else:
            original = sk
        unsalted_counts[original] += count

    match = (unsalted_counts == exact_counts)
    return {
        "test": f"GroupBy_{label}",
        "correct": match,
        "original_distinct": len(exact_counts),
        "salted_distinct": len(salted_counts),
        "unsalted_distinct": len(unsalted_counts),
        "original_total": sum(exact_counts.values()),
        "unsalted_total": sum(unsalted_counts.values()),
    }


def test_join_correctness(
    left_keys: list[str],
    right_keys: list[str],
    heavy_set: set[str],
    label: str,
) -> dict:
    """Verify join correctness after salting one side.

    For a salted equi-join:
      - Left (large) side: salt heavy keys → key becomes key_salt_i
      - Right (small) side: replicate heavy-key rows across all salt variants
      - Join on salted key
      - Result must match unsalted join exactly.
    """
    # Ground truth: unsalted hash-join
    right_index: dict[str, list[int]] = defaultdict(list)
    for i, rk in enumerate(right_keys):
        right_index[rk].append(i)

    gt_pairs: set[tuple[int, int]] = set()
    for li, lk in enumerate(left_keys):
        if lk in right_index:
            for ri in right_index[lk]:
                gt_pairs.add((li, ri))

    # Salted join
    salter = SaltingStrategy(heavy_set, salt_factor=SALT_FACTOR, seed=SEED)

    # Left side: salt keys
    left_salted = salter.salt_batch(left_keys)

    # Right side: replicate heavy-key rows
    right_salted_index: dict[str, list[int]] = defaultdict(list)
    for ri, rk in enumerate(right_keys):
        variants = salter.get_unsalt_keys(rk)
        for v in variants:
            right_salted_index[v].append(ri)

    salted_pairs: set[tuple[int, int]] = set()
    for li, lsk in enumerate(left_salted):
        if lsk in right_salted_index:
            for ri in right_salted_index[lsk]:
                salted_pairs.add((li, ri))

    match = (gt_pairs == salted_pairs)
    return {
        "test": f"Join_{label}",
        "correct": match,
        "gt_join_pairs": len(gt_pairs),
        "salted_join_pairs": len(salted_pairs),
        "missing_pairs": len(gt_pairs - salted_pairs),
        "extra_pairs": len(salted_pairs - gt_pairs),
    }


def analyze_fp_fn_impact(
    keys: list[str],
    true_heavy: set[str],
    pred_heavy: set[str],
) -> dict:
    """Analyze partition balance impact of FP and FN keys."""
    fp_keys = pred_heavy - true_heavy
    fn_keys = true_heavy - pred_heavy

    # Measure imbalance with different sets
    scenarios = {
        "No_Salting": set(),
        "Oracle": true_heavy,
        "Predictor": pred_heavy,
        "Oracle_minus_FN": true_heavy - fn_keys,  # Same as oracle, just explicit
        "Only_FP_salted": fp_keys,  # Over-salting: only FPs salted
    }

    results = {}
    for name, hset in scenarios.items():
        salter = SaltingStrategy(hset, salt_factor=SALT_FACTOR, seed=SEED)
        salted = salter.salt_batch(keys)
        parts = [_hash_partition(k, NUM_PARTITIONS) for k in salted]
        loads = [0] * NUM_PARTITIONS
        for p in parts:
            loads[p] += 1
        max_load = max(loads)
        mean_load = len(keys) / NUM_PARTITIONS
        results[name] = {
            "max_load": max_load,
            "imbalance": round(max_load / mean_load, 4) if mean_load > 0 else 0,
            "cv": round(statistics.stdev(loads) / mean_load, 4) if mean_load > 0 else 0,
        }

    return {
        "fp_count": len(fp_keys),
        "fn_count": len(fn_keys),
        "scenarios": results,
    }


def main() -> None:
    print("=" * 70)
    print("JOIN SALTING CORRECTNESS AND FP/FN IMPACT ANALYSIS")
    print("=" * 70)

    skews = [0.5, 1.0, 1.5, 2.0]
    all_results = []
    fp_fn_rows = []

    for skew in skews:
        seed = SEED + int(skew * 100)
        gen = ZipfKeyGenerator(num_distinct_keys=N_DISTINCT, zipf_s=skew, seed=seed)
        keys = gen.generate(N_RECORDS)
        exact = Counter(keys)
        threshold = ALPHA * (N_RECORDS / N_DISTINCT)
        true_heavy = {k for k, c in exact.items() if c >= threshold}

        # Predict
        cms = CountMinSketch(width=4096, depth=5, seed=seed)
        hll = HyperLogLog(precision=12, seed=seed)
        res = ReservoirSampler(size=1024, seed=seed)
        for k in keys:
            cms.update(k)
            hll.add(k)
            res.add(k)
        predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=ALPHA)
        preds = predictor.predict()
        pred_set = {p.key for p in preds}
        pred_metrics = compute_precision_recall(pred_set, true_heavy)

        print(f"\n--- Zipf s={skew} | true_heavy={len(true_heavy)} | "
              f"predicted={len(pred_set)} | P={pred_metrics.precision:.3f} "
              f"R={pred_metrics.recall:.3f} ---")

        # Test 1: Group-By correctness with oracle
        r1 = test_groupby_correctness(keys, true_heavy, f"oracle_s{skew}")
        print(f"  GroupBy Oracle: {'PASS' if r1['correct'] else 'FAIL'}")
        all_results.append(r1)

        # Test 2: Group-By correctness with predictor
        r2 = test_groupby_correctness(keys, pred_set, f"predictor_s{skew}")
        print(f"  GroupBy Predictor: {'PASS' if r2['correct'] else 'FAIL'}")
        all_results.append(r2)

        # Test 3: Join correctness — build a right table from unique keys
        right_keys = list(set(keys))[:min(len(set(keys)), 2000)]

        r3 = test_join_correctness(keys, right_keys, true_heavy, f"oracle_s{skew}")
        print(f"  Join Oracle: {'PASS' if r3['correct'] else 'FAIL'} "
              f"(pairs: {r3['gt_join_pairs']:,} → {r3['salted_join_pairs']:,})")
        all_results.append(r3)

        r4 = test_join_correctness(keys, right_keys, pred_set, f"predictor_s{skew}")
        print(f"  Join Predictor: {'PASS' if r4['correct'] else 'FAIL'} "
              f"(pairs: {r4['gt_join_pairs']:,} → {r4['salted_join_pairs']:,})")
        all_results.append(r4)

        # FP/FN impact analysis
        impact = analyze_fp_fn_impact(keys, true_heavy, pred_set)
        print(f"  FP={impact['fp_count']}  FN={impact['fn_count']}")
        for scenario, metrics in impact["scenarios"].items():
            print(f"    {scenario:20s}: max_load={metrics['max_load']:>6,}  "
                  f"imbalance={metrics['imbalance']:.3f}")
            fp_fn_rows.append({
                "zipf_s": skew,
                "scenario": scenario,
                "fp_count": impact["fp_count"],
                "fn_count": impact["fn_count"],
                "max_load": metrics["max_load"],
                "imbalance": metrics["imbalance"],
                "load_cv": metrics["cv"],
            })

    # Verify all correctness tests passed
    all_pass = all(r.get("correct", True) for r in all_results)
    print(f"\n{'='*70}")
    print(f"OVERALL CORRECTNESS: {'ALL PASSED' if all_pass else 'SOME FAILED'}")
    print(f"{'='*70}")

    # Write correctness CSV (union of GroupBy and Join fieldnames)
    correctness_path = OUT_DIR / "join_salting_correctness.csv"
    all_fields: list[str] = []
    for r in all_results:
        for k in r.keys():
            if k not in all_fields:
                all_fields.append(k)
    with correctness_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=all_fields, restval="")
        writer.writeheader()
        writer.writerows(all_results)

    # Write FP/FN impact CSV
    fpfn_path = OUT_DIR / "fp_fn_impact_analysis.csv"
    with fpfn_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(fp_fn_rows[0].keys()))
        writer.writeheader()
        writer.writerows(fp_fn_rows)

    # Plot: FP/FN impact on imbalance
    fig, ax = plt.subplots(figsize=(10, 6))
    scenarios = ["No_Salting", "Only_FP_salted", "Predictor", "Oracle"]
    colors = ["#e74c3c", "#f39c12", "#2ecc71", "#9b59b6"]
    x = np.arange(len(skews))
    width = 0.2
    for i, (sc, color) in enumerate(zip(scenarios, colors)):
        vals = [next(r["imbalance"] for r in fp_fn_rows
                     if r["zipf_s"] == s and r["scenario"] == sc) for s in skews]
        ax.bar(x + i * width, vals, width, label=sc, color=color, edgecolor="white")
    ax.set_xlabel("Zipf Skew (s)")
    ax.set_ylabel("Imbalance Ratio (max/mean)")
    ax.set_title("Impact of False Positives and False Negatives on Partition Balance")
    ax.set_xticks(x + width * 1.5)
    ax.set_xticklabels([str(s) for s in skews])
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUT_DIR / "fp_fn_impact_analysis.png", dpi=180)
    plt.close()

    print(f"\nCSVs: {correctness_path}, {fpfn_path}")
    print(f"Plot: {OUT_DIR / 'fp_fn_impact_analysis.png'}")

    if not all_pass:
        raise RuntimeError("Some correctness tests FAILED!")
    print("\nALL CORRECTNESS TESTS PASSED.")


if __name__ == "__main__":
    main()

