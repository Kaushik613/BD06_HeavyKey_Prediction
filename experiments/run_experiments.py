"""
Reproducible Python experiment pipeline for BD-06 Heavy-Key Prediction.
This is a Python-only evaluation; Spark baselines are not included.
"""
from __future__ import annotations

import argparse
import csv
import time
from collections import Counter
from pathlib import Path
import statistics
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from src.python.data_gen.zipf_generator import ZipfKeyGenerator
from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.salting.salting_strategy import SaltingStrategy
from src.python.evaluation.metrics import compute_precision_recall, top_k_overlap


RESULTS = ROOT / "experiments" / "results"
OUTPUTS = ROOT / "results" / "pilot_figures"
DEFAULTS = dict(width=4096, depth=5, precision=12, reservoir_size=1024, alpha=5.0, salt_factor=8)


def run_one(n: int, distinct: int, skew: float, seed: int, params: dict) -> dict:
    gen = ZipfKeyGenerator(num_distinct_keys=distinct, zipf_s=skew, seed=seed)
    keys = gen.generate(n)
    exact = Counter(keys)
    threshold_true = params["alpha"] * (n / distinct)
    true_heavy = {key for key, count in exact.items() if count >= threshold_true}
    true_top100 = [k for k, _ in exact.most_common(100)]

    # Baseline scan timing (simple counter) and sketch-maintenance scan timing.
    t0 = time.perf_counter()
    baseline_counter = Counter()
    for key in keys:
        baseline_counter[key] += 1
    baseline_seconds = time.perf_counter() - t0

    cms = CountMinSketch(width=params["width"], depth=params["depth"], seed=seed)
    hll = HyperLogLog(precision=params["precision"], seed=seed)
    reservoir = ReservoirSampler(size=params["reservoir_size"], seed=seed)
    t1 = time.perf_counter()
    for key in keys:
        cms.update(key)
        hll.add(key)
        reservoir.add(key)
    sketch_seconds = time.perf_counter() - t1

    predictor = HeavyKeyPredictor(cms, hll, reservoir, threshold_multiplier=params["alpha"])
    predictions = predictor.predict()
    predicted = {r.key for r in predictions}
    metrics = compute_precision_recall(predicted, true_heavy)
    pred_top100 = [r.key for r in sorted(predictions, key=lambda r: r.estimated_frequency, reverse=True)[:100]]
    overlap = top_k_overlap(pred_top100, true_top100)
    salter = SaltingStrategy(predicted, salt_factor=params["salt_factor"], seed=seed)
    salted_counts = Counter(salter.salt_batch(keys))
    heavy_salted = [salted_counts[k] for k in salted_counts if "_salt_" in k]
    max_salt_load = max(heavy_salted, default=0)
    unsalted_heavy_max = max((exact[k] for k in true_heavy), default=0)
    return {
        "records": n, "distinct_keys": distinct, "zipf_s": skew, "seed": seed,
        "width": params["width"], "depth": params["depth"],
        "hll_precision": params["precision"],
        "reservoir_size": params["reservoir_size"],
        "alpha": params["alpha"], "salt_factor": params["salt_factor"],
        "true_heavy_count": len(true_heavy), "predicted_heavy_count": len(predicted),
        "precision": metrics.precision, "recall": metrics.recall, "f1": metrics.f1_score,
        "tp": metrics.true_positives, "fp": metrics.false_positives, "fn": metrics.false_negatives,
        "top100_jaccard": overlap, "baseline_scan_seconds": round(baseline_seconds, 6),
        "sketch_scan_seconds": round(sketch_seconds, 6),
        "scan_overhead_pct": round((sketch_seconds-baseline_seconds)/baseline_seconds*100, 2) if baseline_seconds else 0,
        "cms_memory_bytes": cms.memory_bytes(), "hll_memory_bytes": hll.memory_bytes(),
        "reservoir_memory_estimate_bytes": reservoir.memory_bytes(),
        "total_sketch_memory_estimate_bytes": cms.memory_bytes()+hll.memory_bytes()+reservoir.memory_bytes(),
        "hll_cardinality_estimate": round(hll.estimate_cardinality(), 2),
        "max_predicted_heavy_salted_bucket": max_salt_load,
        "max_true_heavy_unsalted_frequency": unsalted_heavy_max,
    }


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def plot_results(rows: list[dict]) -> None:
    OUTPUTS.mkdir(parents=True, exist_ok=True)
    # Accuracy vs skew
    grouped = {}
    for r in rows:
        grouped.setdefault(r["zipf_s"], []).append(r)
    skews = sorted(grouped)
    for metric in ("precision", "recall", "f1", "top100_jaccard"):
        means = [statistics.mean(x[metric] for x in grouped[s]) for s in skews]
        stds = [statistics.stdev(x[metric] for x in grouped[s]) if len(grouped[s]) > 1 else 0 for s in skews]
        plt.figure()
        plt.errorbar(skews, means, yerr=stds, marker="o", capsize=4)
        plt.xlabel("Zipf skew (s)")
        plt.ylabel(metric.replace("_", " ").title())
        plt.title(f"{metric.replace('_', ' ').title()} vs Zipf Skew")
        plt.grid(True, alpha=0.3)
        plt.tight_layout()
        plt.savefig(OUTPUTS / f"{metric}_vs_skew.png", dpi=160)
        plt.close()

    plt.figure()
    means = [statistics.mean(r["scan_overhead_pct"] for r in grouped[s]) for s in skews]
    plt.plot(skews, means, marker="o")
    plt.axhline(5, linestyle="--", label="5% target")
    plt.xlabel("Zipf skew (s)")
    plt.ylabel("Scan overhead (%)")
    plt.title("Sketch Scan Overhead vs Zipf Skew")
    plt.legend()
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUTPUTS / "scan_overhead_vs_skew.png", dpi=160)
    plt.close()

    plt.figure()
    means = [statistics.mean(r["total_sketch_memory_estimate_bytes"] for r in grouped[s]) / 1024 for s in skews]
    plt.bar([str(s) for s in skews], means)
    plt.xlabel("Zipf skew (s)")
    plt.ylabel("Estimated sketch memory (KiB)")
    plt.title("Sketch Memory Estimate by Skew")
    plt.tight_layout()
    plt.savefig(OUTPUTS / "sketch_memory_by_skew.png", dpi=160)
    plt.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--records", type=int, default=200_000, help="Records per run (fast default; override for scale)")
    ap.add_argument("--distinct", type=int, default=10_000)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--skews", type=float, nargs="+", default=[0.5, 1.0, 1.5, 2.0])
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    RESULTS.mkdir(parents=True, exist_ok=True)
    rows = []
    for skew in args.skews:
        for rep in range(args.repeats):
            seed = args.seed + rep
            print(f"Running N={args.records:,}, C={args.distinct:,}, skew={skew}, rep={rep+1}/{args.repeats}, seed={seed}", flush=True)
            row = run_one(args.records, args.distinct, skew, seed, DEFAULTS.copy())
            rows.append(row)
    raw_path = RESULTS / "python_pipeline_results.csv"
    write_csv(raw_path, rows)

    # Aggregate mean/std for key metrics
    aggregate = []
    for skew in sorted(set(r["zipf_s"] for r in rows)):
        subset = [r for r in rows if r["zipf_s"] == skew]
        out = {"records": args.records, "distinct_keys": args.distinct, "zipf_s": skew, "runs": len(subset)}
        for metric in ["precision", "recall", "f1", "top100_jaccard", "scan_overhead_pct", "total_sketch_memory_estimate_bytes"]:
            values = [r[metric] for r in subset]
            out[f"{metric}_mean"] = round(statistics.mean(values), 4)
            out[f"{metric}_std"] = round(statistics.stdev(values), 4) if len(values) > 1 else 0.0
        aggregate.append(out)
    write_csv(RESULTS / "python_pipeline_summary.csv", aggregate)
    plot_results(rows)
    print(f"\nCompleted. Raw: {raw_path}")
    print(f"Summary: {RESULTS / 'python_pipeline_summary.csv'}")
    print(f"Plots: {OUTPUTS}")


if __name__ == "__main__":
    main()
