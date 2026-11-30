"""Phase 4: Reproducible Sketch Size vs. Accuracy Tuning Study.

Uses a clean validation/test split (distinct seeds and streams) so that the
best sketch configuration is selected on validation runs and then evaluated
on held-out test runs without selection bias.
"""
from __future__ import annotations

import csv
import statistics
import sys
import time
from collections import Counter
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.python.data_gen.zipf_generator import ZipfKeyGenerator
from src.python.evaluation.metrics import compute_precision_recall, top_k_overlap
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler

OUT_DIR = ROOT / "experiments" / "rubric_remediation"
OUT_DIR.mkdir(parents=True, exist_ok=True)


def evaluate_config(
    n: int,
    distinct: int,
    skew: float,
    seed: int,
    width: int,
    depth: int,
    precision: int,
    reservoir_size: int,
    alpha: float,
) -> dict:
    gen = ZipfKeyGenerator(num_distinct_keys=distinct, zipf_s=skew, seed=seed)
    keys = gen.generate(n)
    exact = Counter(keys)
    threshold_true = alpha * (n / distinct)
    true_heavy = {k for k, c in exact.items() if c >= threshold_true}
    true_top100 = [k for k, _ in exact.most_common(100)]

    t0 = time.perf_counter()
    base_cnt = Counter()
    for k in keys:
        base_cnt[k] += 1
    base_s = time.perf_counter() - t0

    cms = CountMinSketch(width=width, depth=depth, seed=seed)
    hll = HyperLogLog(precision=precision, seed=seed)
    res = ReservoirSampler(size=reservoir_size, seed=seed)

    t1 = time.perf_counter()
    for k in keys:
        cms.update(k)
        hll.add(k)
        res.add(k)
    sketch_s = time.perf_counter() - t1

    t2 = time.perf_counter()
    predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=alpha)
    preds = predictor.predict()
    pred_ms = (time.perf_counter() - t2) * 1000.0

    pred_set = {p.key for p in preds}
    m = compute_precision_recall(pred_set, true_heavy)
    pred_top100 = [p.key for p in sorted(preds, key=lambda r: r.estimated_frequency, reverse=True)[:100]]
    jaccard = top_k_overlap(pred_top100, true_top100)

    # Mean relative error on true heavy keys
    if true_heavy:
        rel_errs = [abs(cms.estimate(k) - exact[k]) / exact[k] for k in true_heavy]
        mre = round(statistics.mean(rel_errs), 4)
    else:
        mre = 0.0

    mem_bytes = cms.memory_bytes() + hll.memory_bytes() + res.memory_bytes()
    overhead_pct = ((sketch_s - base_s) / base_s * 100.0) if base_s > 0 else 0.0

    return {
        "records": n,
        "distinct_keys": distinct,
        "zipf_s": skew,
        "seed": seed,
        "width": width,
        "depth": depth,
        "hll_precision": precision,
        "reservoir_size": reservoir_size,
        "alpha": alpha,
        "precision": m.precision,
        "recall": m.recall,
        "f1": m.f1_score,
        "tp": m.true_positives,
        "fp": m.false_positives,
        "fn": m.false_negatives,
        "top100_jaccard": jaccard,
        "heavy_key_mre": mre,
        "memory_bytes": mem_bytes,
        "memory_kib": round(mem_bytes / 1024.0, 2),
        "prediction_time_ms": round(pred_ms, 3),
        "baseline_scan_sec": round(base_s, 6),
        "sketch_scan_sec": round(sketch_s, 6),
        "scan_overhead_pct": round(overhead_pct, 2),
    }


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main() -> None:
    n = 100_000
    distinct = 10_000
    skews = [0.5, 1.0, 1.5, 2.0]

    # One-factor-at-a-time + grid configs around default (w=4096, d=5, p=12, k=1024, alpha=5.0)
    configs = [
        (1024, 5, 12, 1024, 5.0),
        (4096, 5, 12, 1024, 5.0),
        (16384, 5, 12, 1024, 5.0),
        (4096, 3, 12, 1024, 5.0),
        (4096, 7, 12, 1024, 5.0),
        (4096, 5, 10, 1024, 5.0),
        (4096, 5, 14, 1024, 5.0),
        (4096, 5, 12, 256, 5.0),
        (4096, 5, 12, 4096, 5.0),
        (16384, 5, 12, 4096, 5.0),
        (4096, 5, 12, 1024, 2.0),
        (4096, 5, 12, 1024, 10.0),
    ]

    val_rows = []
    for (w, d, p, k, alpha) in configs:
        for s in skews:
            row = evaluate_config(n, distinct, s, seed=100 + int(s * 10), width=w, depth=d, precision=p, reservoir_size=k, alpha=alpha)
            row["split"] = "validation"
            val_rows.append(row)

    write_csv(OUT_DIR / "tuning_validation_results.csv", val_rows)

    # Select best alpha=5.0 config on validation mean F1 across all skews
    alpha5_configs = [c for c in configs if c[4] == 5.0]
    best_cfg = None
    best_f1 = -1.0
    for cfg in alpha5_configs:
        w, d, p, k, alpha = cfg
        sub = [r for r in val_rows if (r["width"], r["depth"], r["hll_precision"], r["reservoir_size"], r["alpha"]) == cfg]
        mean_f1 = statistics.mean(r["f1"] for r in sub)
        if mean_f1 > best_f1:
            best_f1 = mean_f1
            best_cfg = cfg

    # Evaluate selected config AND default config on held-out test seeds (200..202)
    test_rows = []
    eval_cfgs = [("default", (4096, 5, 12, 1024, 5.0))]
    if best_cfg and best_cfg != (4096, 5, 12, 1024, 5.0):
        eval_cfgs.append(("selected_best_val", best_cfg))

    for label, (w, d, p, k, alpha) in eval_cfgs:
        for s in skews:
            for rep in range(3):
                row = evaluate_config(n, distinct, s, seed=200 + rep, width=w, depth=d, precision=p, reservoir_size=k, alpha=alpha)
                row["split"] = f"test_{label}"
                test_rows.append(row)

    write_csv(OUT_DIR / "tuning_test_selected.csv", test_rows)

    # Plot 1: Memory vs Mean F1 (alpha=5.0 validation configs)
    pts = []
    for cfg in alpha5_configs:
        sub = [r for r in val_rows if (r["width"], r["depth"], r["hll_precision"], r["reservoir_size"], r["alpha"]) == cfg]
        pts.append((sub[0]["memory_kib"], statistics.mean(r["f1"] for r in sub), f"w={cfg[0]},d={cfg[1]},k={cfg[3]}"))
    pts.sort(key=lambda x: x[0])

    plt.figure(figsize=(9, 5))
    plt.plot([x[0] for x in pts], [x[1] for x in pts], marker="o")
    for mem, f1v, lbl in pts:
        plt.annotate(lbl, (mem, f1v), fontsize=7, xytext=(4, 4), textcoords="offset points")
    plt.xlabel("Sketch Memory (KiB)")
    plt.ylabel("Mean F1-Score (across Zipf s=0.5..2.0)")
    plt.title("Sketch Memory vs. Mean Prediction F1 (Validation)")
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUT_DIR / "tuning_memory_vs_f1.png", dpi=180)
    plt.close()

    # Plot 2: Reservoir size impact on Recall across skews
    plt.figure(figsize=(9, 5))
    for k_val in [256, 1024, 4096]:
        sub = sorted([r for r in val_rows if r["width"] == 4096 and r["depth"] == 5 and r["hll_precision"] == 12 and r["alpha"] == 5.0 and r["reservoir_size"] == k_val], key=lambda r: r["zipf_s"])
        plt.plot([r["zipf_s"] for r in sub], [r["recall"] for r in sub], marker="o", label=f"Reservoir k={k_val}")
    plt.xlabel("Zipf skew (s)")
    plt.ylabel("Recall")
    plt.title("Effect of Reservoir Size on Heavy-Key Recall")
    plt.ylim(0, 1.05)
    plt.legend()
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUT_DIR / "tuning_reservoir_recall.png", dpi=180)
    plt.close()

    print(f"Best validation config (alpha=5.0): {best_cfg} with mean F1={best_f1:.4f}")
    print(f"Saved tuning CSVs and plots to {OUT_DIR}")


if __name__ == "__main__":
    main()

