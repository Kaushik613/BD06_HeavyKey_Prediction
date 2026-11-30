"""
BD06: Predictor-driven heavy-key salting integration experiment.

Strategies compared:
  1) Baseline: no salting
  2) Oracle: exact ground-truth heavy keys
  3) Predicted: HeavyKeyPredictor (CMS + HLL + Reservoir)

Runs Spark in local mode. Results are an experimental prototype, not cluster benchmarks.
"""
from __future__ import annotations

import os
import sys
import time
import csv
import statistics
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.evaluation.metrics import compute_precision_recall

RESULTS = ROOT / "experiments" / "results"
OUTPUTS = ROOT / "experiments" / "outputs"
RESULTS.mkdir(parents=True, exist_ok=True)
OUTPUTS.mkdir(parents=True, exist_ok=True)

N_RECORDS = 150_000
N_KEYS = 5_000
PARTITIONS = 8
SALT_FACTOR = 8
REPEATS = 3
SKEWS = [0.5, 1.0, 1.5, 2.0]
ALPHA = 5.0
CMS_WIDTH = 4096
CMS_DEPTH = 5
HLL_PRECISION = 12
RESERVOIR_SIZE = 1024

def generate_keys(skew: float, seed: int = 42):
    rng = np.random.default_rng(seed)
    ranks = np.arange(1, N_KEYS + 1, dtype=np.float64)
    probs = ranks ** (-skew)
    probs /= probs.sum()
    sampled = rng.choice(N_KEYS, size=N_RECORDS, p=probs)
    keys = [f"key_{int(i):05d}" for i in sampled]
    return keys, Counter(keys)

def predict_heavy_keys(keys: list[str], seed: int):
    cms = CountMinSketch(width=CMS_WIDTH, depth=CMS_DEPTH, seed=seed)
    hll = HyperLogLog(precision=HLL_PRECISION, seed=seed)
    reservoir = ReservoirSampler(size=RESERVOIR_SIZE, seed=seed)
    start = time.perf_counter()
    for key in keys:
        cms.update(key)
        hll.add(key)
        reservoir.add(key)
    scan_seconds = time.perf_counter() - start
    predictor = HeavyKeyPredictor(cms, hll, reservoir, threshold_multiplier=ALPHA)
    predicted_results = predictor.predict()
    predicted = {r.key for r in predicted_results}
    return predicted, scan_seconds, predictor.get_threshold(), hll.estimate_cardinality()

def get_partition_loads(df, key_col, partitions):
    from pyspark.sql import functions as F
    partitioned = df.repartition(partitions, F.col(key_col))
    return partitioned.rdd.mapPartitions(lambda it: [sum(1 for _ in it)]).collect()

def aggregate_counts(df, group_col):
    from pyspark.sql import functions as F
    rows = df.groupBy(group_col).agg(F.count("*").alias("n")).collect()
    return {str(row[group_col]): int(row["n"]) for row in rows}

def run_timed(fn, repeats):
    samples = []
    result = None
    # One warm-up action is intentionally excluded from measured averages.
    result = fn()
    for _ in range(repeats):
        t0 = time.perf_counter()
        result = fn()
        samples.append(time.perf_counter() - t0)
    return result, statistics.mean(samples), samples

def salt_df(df, heavy_set, salt_factor, id_col="_row_id", key_col="key", salted_col="salted_key"):
    from pyspark.sql import functions as F
    if heavy_set:
        # Deterministic row-based salts; repeated rows of a heavy key spread across salt buckets.
        return df.withColumn(
            salted_col,
            F.when(
                F.col(key_col).isin(sorted(heavy_set)),
                F.concat(
                    F.col(key_col), F.lit("__salt_"),
                    F.pmod(F.col(id_col), F.lit(salt_factor)).cast("string")
                )
            ).otherwise(F.col(key_col))
        )
    return df.withColumn(salted_col, F.col(key_col))

def main():
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (SparkSession.builder
        .appName("BD06-Predictor-Driven-Spark-Integration")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", str(PARTITIONS))
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    rows_out = []
    print("\n=== PREDICTOR-DRIVEN SPARK INTEGRATION ===")
    print(f"N={N_RECORDS:,}; keys={N_KEYS:,}; partitions={PARTITIONS}; salt={SALT_FACTOR}; repeats={REPEATS}")
    print(f"Skews={SKEWS}; alpha={ALPHA}; reservoir={RESERVOIR_SIZE}\n")

    try:
        for skew in SKEWS:
            seed = 42 + int(skew * 100)
            print(f"\n--- Skew {skew} ---", flush=True)
            keys, exact = generate_keys(skew, seed)
            threshold = ALPHA * (N_RECORDS / N_KEYS)
            true_heavy = {k for k, n in exact.items() if n >= threshold}
            predicted, scan_time, predictor_threshold, hll_est = predict_heavy_keys(keys, seed)
            prediction_metrics = compute_precision_recall(predicted, true_heavy)
            oracle = set(true_heavy)

            print(f"True heavy: {len(true_heavy)} | predicted: {len(predicted)} | precision={prediction_metrics.precision:.3f} recall={prediction_metrics.recall:.3f} F1={prediction_metrics.f1_score:.3f}")
            print(f"Sketch scan: {scan_time:.3f}s | predictor threshold={predictor_threshold:.2f} | HLL cardinality={hll_est:.0f}")

            # Use stable row IDs so the salt assignment is deterministic.
            df = spark.createDataFrame([(i, k) for i, k in enumerate(keys)], ["_row_id", "key"]).cache()
            df.count()

            baseline_loads = get_partition_loads(df, "key", PARTITIONS)
            baseline_counts, baseline_runtime, baseline_samples = run_timed(
                lambda: aggregate_counts(df, "key"), REPEATS
            )

            strategy_specs = [
                ("oracle", oracle),
                ("predicted", predicted),
            ]
            for strategy_name, heavy_set in strategy_specs:
                salted = salt_df(df, heavy_set, SALT_FACTOR).cache()
                salted.count()
                loads = get_partition_loads(salted, "salted_key", PARTITIONS)

                def salted_aggregate():
                    # Partial aggregation on salted keys, then merge back by original key.
                    partial = salted.groupBy("key", "salted_key").count()
                    merged = partial.groupBy("key").agg(F.sum("count").alias("count")).collect()
                    return {str(r["key"]): int(r["count"]) for r in merged}

                salted_counts, runtime, samples = run_timed(salted_aggregate, REPEATS)
                correct = (baseline_counts == salted_counts == dict(exact))
                max_base, max_salted = max(baseline_loads), max(loads)
                mean_load = N_RECORDS / PARTITIONS
                imbalance_base = max_base / mean_load
                imbalance_salted = max_salted / mean_load
                runtime_gain = (baseline_runtime - runtime) / baseline_runtime * 100 if baseline_runtime else 0
                load_reduction = (max_base - max_salted) / max_base * 100 if max_base else 0

                row = {
                    "skew": skew,
                    "strategy": strategy_name,
                    "records": N_RECORDS,
                    "configured_distinct_keys": N_KEYS,
                    "actual_distinct_keys": len(exact),
                    "true_heavy_count": len(true_heavy),
                    "predicted_heavy_count": len(predicted),
                    "heavy_keys_used": len(heavy_set),
                    "precision": prediction_metrics.precision,
                    "recall": prediction_metrics.recall,
                    "f1": prediction_metrics.f1_score,
                    "tp": prediction_metrics.true_positives,
                    "fp": prediction_metrics.false_positives,
                    "fn": prediction_metrics.false_negatives,
                    "sketch_scan_seconds": scan_time,
                    "hll_cardinality_estimate": hll_est,
                    "predictor_threshold": predictor_threshold,
                    "salt_factor": SALT_FACTOR,
                    "partitions": PARTITIONS,
                    "baseline_runtime_sec": baseline_runtime,
                    "salted_runtime_sec": runtime,
                    "runtime_improvement_pct": runtime_gain,
                    "baseline_max_partition_load": max_base,
                    "salted_max_partition_load": max_salted,
                    "partition_load_reduction_pct": load_reduction,
                    "baseline_imbalance_ratio": imbalance_base,
                    "salted_imbalance_ratio": imbalance_salted,
                    "correctness_pass": bool(correct),
                }
                rows_out.append(row)
                print(f"{strategy_name:9s}: runtime {runtime:.3f}s ({runtime_gain:+.2f}% vs baseline); max-load {max_base:,}->{max_salted:,} ({load_reduction:.1f}% reduction); imbalance {imbalance_base:.2f}->{imbalance_salted:.2f}; correctness={'PASS' if correct else 'FAIL'}")
                salted.unpersist()

            df.unpersist()

        results = pd.DataFrame(rows_out)
        raw_path = RESULTS / "spark_predictor_integration_results.csv"
        results.to_csv(raw_path, index=False)
        summary_cols = [
            "skew", "strategy", "precision", "recall", "f1",
            "heavy_keys_used", "baseline_runtime_sec", "salted_runtime_sec",
            "runtime_improvement_pct", "baseline_max_partition_load",
            "salted_max_partition_load", "partition_load_reduction_pct",
            "baseline_imbalance_ratio", "salted_imbalance_ratio", "correctness_pass",
        ]
        summary = results[summary_cols]
        summary_path = RESULTS / "spark_predictor_integration_summary.csv"
        summary.to_csv(summary_path, index=False)

        # Visualization: runtime, partition load, imbalance, and predictor quality.
        for metric, ylabel, title, filename in [
            ("baseline_runtime_sec", "Runtime (s)", "Baseline Spark Runtime by Skew", "predictor_spark_baseline_runtime.png"),
            ("salted_runtime_sec", "Runtime (s)", "Salted Spark Runtime: Oracle vs Predictor", "predictor_spark_salted_runtime.png"),
            ("salted_max_partition_load", "Maximum partition records", "Maximum Partition Load: Baseline vs Salting Strategies", "predictor_spark_partition_load.png"),
            ("salted_imbalance_ratio", "Max / mean load", "Partition Imbalance After Salting", "predictor_spark_imbalance.png"),
            ("runtime_improvement_pct", "Runtime improvement (%)", "Runtime Improvement from Salting", "predictor_spark_runtime_improvement.png"),
            ("partition_load_reduction_pct", "Max-load reduction (%)", "Partition Load Reduction from Salting", "predictor_spark_load_reduction.png"),
        ]:
            plt.figure(figsize=(9, 5))
            if metric == "baseline_runtime_sec":
                b = results[results.strategy == "oracle"].sort_values("skew")
                plt.plot(b["skew"], b[metric], marker="o", label="Baseline")
            else:
                for strategy in ["oracle", "predicted"]:
                    sub = results[results.strategy == strategy].sort_values("skew")
                    plt.plot(sub["skew"], sub[metric], marker="o", label=strategy.capitalize())
                if metric in ("salted_max_partition_load", "salted_imbalance_ratio"):
                    base = results[results.strategy == "oracle"].sort_values("skew")
                    base_col = "baseline_max_partition_load" if metric == "salted_max_partition_load" else "baseline_imbalance_ratio"
                    plt.plot(base["skew"], base[base_col], marker="x", linestyle="--", label="Baseline")
            plt.xlabel("Zipf skew")
            plt.ylabel(ylabel)
            plt.title(title)
            plt.grid(True, alpha=0.3)
            plt.legend()
            plt.tight_layout()
            plt.savefig(OUTPUTS / filename, dpi=180)
            plt.close()

        # Predictor quality plot
        quality = results[results.strategy == "predicted"].sort_values("skew")
        plt.figure(figsize=(9, 5))
        for metric in ["precision", "recall", "f1"]:
            plt.plot(quality.skew, quality[metric], marker="o", label=metric.upper())
        plt.xlabel("Zipf skew")
        plt.ylabel("Score")
        plt.ylim(0, 1.05)
        plt.title("Heavy-Key Prediction Quality")
        plt.grid(True, alpha=0.3)
        plt.legend()
        plt.tight_layout()
        plt.savefig(OUTPUTS / "predictor_quality_vs_skew.png", dpi=180)
        plt.close()

        print("\n=== SUMMARY ===")
        print(summary.to_string(index=False))
        print(f"\nRaw CSV: {raw_path}")
        print(f"Summary CSV: {summary_path}")
        print(f"Plots: {OUTPUTS}")
        if not results.correctness_pass.all():
            raise RuntimeError("At least one Spark aggregation correctness validation failed.")
        print("\nALL INTEGRATION CORRECTNESS CHECKS PASSED.")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()

