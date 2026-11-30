#!/usr/bin/env python3
"""Adaptive Salting Benchmark: smoke test + standalone cluster benchmark.

Compares Default, AQE, BPAG, Predictor-Fixed, and Predictor-Adaptive strategies
on GroupBy and Join workloads across all 4 Zipf skews.

Design follows BENCHMARK_DESIGN_REVIEW.md:
- Identical input data for all strategies.
- 1 warm-up call + REPEATS timed calls per strategy.
- StageMetricsCollector for task-level metrics.
- Correctness verified for every strategy.
- No Oracle information fed to predictor.
- Adaptive bypass decision based only on sketch data.

Outputs:
  experiments/final_optimization/smoke_test_results.csv      (N=10,000)
  experiments/final_optimization/adaptive_benchmark_results.csv  (N=200,000)
"""
from __future__ import annotations

import csv
import statistics
import sys
import time
from collections import Counter
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from src.python.bpag.bpag_partitioner import BPAGPartitioner
from src.python.data_gen.zipf_generator import ZipfKeyGenerator
from src.python.evaluation.metrics import compute_precision_recall, get_top_k_keys, top_k_overlap
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.salting.adaptive_salting import (
    AdaptiveSaltingPolicy,
    build_adaptive_replicated_dim_df,
    build_adaptive_salted_df,
)
from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler

OUT_DIR = Path(__file__).resolve().parent
JAR_PATH = "/mnt/d/BD06_HeavyKey_Prediction/src/scala/target/heavy-key-sketch-extension-1.0.0.jar"
MASTER_URL = "spark://127.0.0.1:7077"

SKEWS = [0.5, 1.0, 1.5, 2.0]
ALPHA = 5.0
SEED = 42
SALT_FACTOR = 8          # fixed factor for Predictor-Fixed strategy


def build_session(aqe_enabled: bool, master: str = MASTER_URL):
    from pyspark.sql import SparkSession
    b = (
        SparkSession.builder
        .appName(f"BD06-Adaptive-{'AQE' if aqe_enabled else 'Static'}")
        .master(master)
        .config("spark.jars", JAR_PATH)
        .config("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.executor.cores", "2")
        .config("spark.executor.memory", "1g")
        .config("spark.cores.max", "4")
        .config("spark.driver.memory", "1g")
        .config("spark.ui.enabled", "false")
    )
    if aqe_enabled:
        b = (
            b.config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")
            .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "16KB")
            .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64KB")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
        )
    else:
        b = b.config("spark.sql.adaptive.enabled", "false")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def run_measured(collector, fn, repeats: int = 3):
    fn()   # warm-up
    times, ratios, sw, sr, st = [], [], [], [], []
    for _ in range(repeats):
        collector.reset()
        t0 = time.perf_counter()
        res = fn()
        times.append(time.perf_counter() - t0)
        ratios.append(float(collector.getMaxMedianRatio()))
        sw.append(int(collector.getShuffleBytesWritten()))
        sr.append(int(collector.getShuffleBytesRead()))
        st.append(int(collector.getTotalShuffleBytes()))
    return {
        "result": res,
        "wall_sec": round(statistics.mean(times), 4),
        "wall_sec_std": round(statistics.stdev(times) if len(times) > 1 else 0.0, 4),
        "max_median_task_ratio": round(statistics.mean(ratios), 3),
        "shuffle_bytes_written": int(statistics.mean(sw)),
        "shuffle_bytes_read": int(statistics.mean(sr)),
        "total_shuffle_bytes": int(statistics.mean(st)),
    }


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    print(f"✓ Saved: {path}")


def run_benchmark(n_records: int, n_distinct: int, repeats: int, label: str) -> list[dict]:
    """Run the full benchmark for one dataset scale. Returns rows for CSV."""
    from pyspark.sql import functions as F

    rows: list[dict] = []

    spark = build_session(aqe_enabled=False)
    collector = spark._jvm.com.bd06.spark.StageMetricsCollector()
    spark.sparkContext._jsc.sc().addSparkListener(collector)
    print(f"[{label}] Connected to {spark.sparkContext.master} (Spark {spark.version})")

    spark_aqe = build_session(aqe_enabled=True)
    collector_aqe = spark_aqe._jvm.com.bd06.spark.StageMetricsCollector()
    spark_aqe.sparkContext._jsc.sc().addSparkListener(collector_aqe)

    try:
        for skew in SKEWS:
            seed = SEED + int(skew * 100)
            print(f"\n  [{label}] Zipf s={skew} (N={n_records:,}, distinct={n_distinct:,})")

            # ---- Build key data (identical for all strategies) ----
            gen = ZipfKeyGenerator(num_distinct_keys=n_distinct, zipf_s=skew, seed=seed)
            keys = gen.generate(n_records)
            exact = Counter(keys)
            threshold = ALPHA * (n_records / len(exact))
            true_heavy = {k for k, c in exact.items() if c >= threshold}
            true_top50 = get_top_k_keys(exact, 50)

            # ---- Sketch computation (not timed) ----
            cms = CountMinSketch(width=4096, depth=5, seed=seed)
            hll = HyperLogLog(precision=12, seed=seed)
            res = ReservoirSampler(size=1024, seed=seed)
            cms.update_batch(keys)
            hll.add_batch(keys)
            res.add_batch(keys)
            predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=ALPHA)
            preds = predictor.predict()
            pred_set = {p.key for p in preds}
            pm = compute_precision_recall(pred_set, true_heavy)
            pred_top50 = [p.key for p in sorted(preds, key=lambda x: x.estimated_frequency, reverse=True)[:50]]
            jac50 = top_k_overlap(pred_top50, true_top50)

            # ---- Adaptive salting decision ----
            policy = AdaptiveSaltingPolicy(
                predictor,
                min_confidence=0.40,
                min_skew_score=0.15,
                max_keys_to_salt=20,
                base_salt_factor=SALT_FACTOR,
            )
            decision = policy.decide()

            # ---- BPAG ----
            bpag = BPAGPartitioner(num_partitions=8, max_sample_size=1024, hwk_threshold_ratio=2.0, seed=seed)
            bpag_assigns, _ = bpag.partition_records(keys)

            # ---- Create DataFrames (cached before timing) ----
            df = spark.createDataFrame(
                [(i, keys[i], bpag_assigns[i]) for i in range(n_records)],
                ["_row_id", "key", "_bpag_part"],
            ).repartition(8).cache()
            df.count()

            df_aqe = spark_aqe.createDataFrame(
                [(i, keys[i]) for i in range(n_records)],
                ["_row_id", "key"],
            ).repartition(8).cache()
            df_aqe.count()

            dim_keys = sorted(exact.keys())
            dim_df = spark.createDataFrame(
                [(k, i % 10 + 1) for i, k in enumerate(dim_keys)],
                ["dim_key", "dim_val"],
            ).repartition(8).cache()
            dim_df.count()

            dim_df_aqe = spark_aqe.createDataFrame(
                [(k, i % 10 + 1) for i, k in enumerate(dim_keys)],
                ["dim_key", "dim_val"],
            ).repartition(8).cache()
            dim_df_aqe.count()

            # ==================================================
            # GroupBy strategies
            # ==================================================
            gt_gb = dict(exact)

            def run_default_gb():
                r = df.groupBy("key").agg(F.count("*").alias("cnt")).collect()
                return {row["key"]: int(row["cnt"]) for row in r}

            def run_bpag_gb():
                partial = df.groupBy("key", "_bpag_part").agg(F.count("*").alias("cnt"))
                r = partial.groupBy("key").agg(F.sum("cnt").alias("cnt")).collect()
                return {row["key"]: int(row["cnt"]) for row in r}

            def run_aqe_gb():
                r = df_aqe.groupBy("key").agg(F.count("*").alias("cnt")).collect()
                return {row["key"]: int(row["cnt"]) for row in r}

            def make_salted_gb(heavy_set: set):
                if heavy_set:
                    sdf = df.withColumn(
                        "salted_key",
                        F.when(
                            F.col("key").isin(sorted(heavy_set)),
                            F.concat(F.col("key"), F.lit("_salt_"), F.pmod(F.col("_row_id"), F.lit(SALT_FACTOR)).cast("string")),
                        ).otherwise(F.col("key")),
                    )
                else:
                    sdf = df.withColumn("salted_key", F.col("key"))

                def _run():
                    partial = sdf.groupBy("key", "salted_key").agg(F.count("*").alias("cnt"))
                    r = partial.groupBy("key").agg(F.sum("cnt").alias("cnt")).collect()
                    return {row["key"]: int(row["cnt"]) for row in r}
                return _run

            def make_adaptive_gb(dec):
                """Adaptive GroupBy: bypass if no salting needed, else per-key proportional salt."""
                if dec.bypass or not dec.heavy_keys:
                    def _bypass():
                        r = df.groupBy("key").agg(F.count("*").alias("cnt")).collect()
                        return {row["key"]: int(row["cnt"]) for row in r}
                    return _bypass, True
                else:
                    sdf = build_adaptive_salted_df(df, "key", dec, row_id_col="_row_id", out_col="salted_key")

                    def _salted():
                        partial = sdf.groupBy("key", "salted_key").agg(F.count("*").alias("cnt"))
                        r = partial.groupBy("key").agg(F.sum("cnt").alias("cnt")).collect()
                        return {row["key"]: int(row["cnt"]) for row in r}
                    return _salted, False

            adaptive_gb_fn, adaptive_bypassed = make_adaptive_gb(decision)
            top_factors_str = ";".join(
                f"{k}:{v}" for k, v in list(decision.heavy_keys.items())[:5]
            )
            factor_vals = list(decision.heavy_keys.values())
            factor_range_str = (
                f"{min(factor_vals)}-{max(factor_vals)}" if factor_vals else "0"
            )

            common_pred = {
                "precision": pm.precision, "recall": pm.recall, "f1": pm.f1_score,
                "top50_jaccard": jac50,
                "true_heavy_count": len(true_heavy),
                "predicted_heavy_count": len(pred_set),
            }

            # Run all GroupBy strategies
            for sname, fn, coll, extra in [
                ("Default", run_default_gb, collector, {}),
                ("BPAG", run_bpag_gb, collector, {}),
                ("AQE", run_aqe_gb, collector_aqe, {}),
                ("Predictor-Fixed", make_salted_gb(pred_set), collector, common_pred),
                ("Predictor-Adaptive", adaptive_gb_fn, collector,
                 {**common_pred, "adaptive_bypass": adaptive_bypassed,
                  "n_keys_salted": decision.total_keys_salted,
                  "skew_score": round(decision.skew_score, 4),
                  "adaptive_factor_range": factor_range_str,
                  "adaptive_top5_factors": top_factors_str}),
                ("Oracle", make_salted_gb(true_heavy), collector, {}),
            ]:
                m = run_measured(coll, fn, repeats)
                ok = (m["result"] == gt_gb)
                row = {
                    "label": label, "spark_version": spark.version, "master": MASTER_URL,
                    "zipf_s": skew, "workload": "GroupBy",
                    "strategy": sname, "n_records": n_records,
                    "wall_sec": m["wall_sec"], "wall_sec_std": m["wall_sec_std"],
                    "max_median_task_ratio": m["max_median_task_ratio"],
                    "shuffle_bytes_written": m["shuffle_bytes_written"],
                    "shuffle_bytes_read": m["shuffle_bytes_read"],
                    "total_shuffle_bytes": m["total_shuffle_bytes"],
                    "correctness": ok,
                    "precision": extra.get("precision", ""),
                    "recall": extra.get("recall", ""),
                    "f1": extra.get("f1", ""),
                    "top50_jaccard": extra.get("top50_jaccard", ""),
                    "true_heavy_count": extra.get("true_heavy_count", ""),
                    "predicted_heavy_count": extra.get("predicted_heavy_count", ""),
                    "adaptive_bypass": extra.get("adaptive_bypass", ""),
                    "n_keys_salted": extra.get("n_keys_salted", ""),
                    "skew_score": extra.get("skew_score", ""),
                    "adaptive_factor_range": extra.get("adaptive_factor_range", ""),
                    "adaptive_top5_factors": extra.get("adaptive_top5_factors", ""),
                }
                rows.append(row)
                print(
                    f"    [GB] {sname:20s}: {m['wall_sec']:.3f}s ±{m['wall_sec_std']:.3f} "
                    f"| skew={m['max_median_task_ratio']:.2f} | shuf={m['total_shuffle_bytes']:,}B | ok={ok}"
                )

            # ==================================================
            # Join strategies
            # ==================================================
            gt_join = None

            def run_default_join():
                r = df.join(dim_df, df["key"] == dim_df["dim_key"], "inner").agg(
                    F.count("*").alias("c"), F.sum("dim_val").alias("s")
                ).collect()[0]
                return (int(r["c"]), int(r["s"]))

            def run_aqe_join():
                r = df_aqe.join(dim_df_aqe, df_aqe["key"] == dim_df_aqe["dim_key"], "inner").agg(
                    F.count("*").alias("c"), F.sum("dim_val").alias("s")
                ).collect()[0]
                return (int(r["c"]), int(r["s"]))

            def make_salted_join(heavy_set: set):
                if heavy_set:
                    hlist = sorted(heavy_set)
                    left_s = df.withColumn(
                        "salted_key",
                        F.when(
                            F.col("key").isin(hlist),
                            F.concat(F.col("key"), F.lit("_salt_"), F.pmod(F.col("_row_id"), F.lit(SALT_FACTOR)).cast("string")),
                        ).otherwise(F.col("key")),
                    )
                    salts_arr = F.array([F.lit(i) for i in range(SALT_FACTOR)])
                    right_s = (
                        dim_df.withColumn(
                            "_salt_arr",
                            F.when(
                                F.col("dim_key").isin(hlist),
                                F.transform(salts_arr, lambda i: F.concat(F.col("dim_key"), F.lit("_salt_"), i.cast("string"))),
                            ).otherwise(F.array(F.col("dim_key"))),
                        )
                        .withColumn("salted_key", F.explode(F.col("_salt_arr")))
                        .drop("_salt_arr")
                    )
                else:
                    left_s = df.withColumn("salted_key", F.col("key"))
                    right_s = dim_df.withColumn("salted_key", F.col("dim_key"))

                def _run():
                    r = left_s.join(right_s, left_s["salted_key"] == right_s["salted_key"], "inner").agg(
                        F.count("*").alias("c"), F.sum("dim_val").alias("s")
                    ).collect()[0]
                    return (int(r["c"]), int(r["s"]))
                return _run

            def make_adaptive_join(dec):
                """Adaptive join: bypass when no salting benefit expected, else per-key proportional salt+replicate."""
                if dec.bypass or not dec.heavy_keys:
                    def _bypass():
                        r = df.join(dim_df, df["key"] == dim_df["dim_key"], "inner").agg(
                            F.count("*").alias("c"), F.sum("dim_val").alias("s")
                        ).collect()[0]
                        return (int(r["c"]), int(r["s"]))
                    return _bypass, True
                else:
                    left_s = build_adaptive_salted_df(df, "key", dec, row_id_col="_row_id", out_col="salted_key")
                    right_s = build_adaptive_replicated_dim_df(dim_df, "dim_key", dec, out_col="salted_key")

                    def _salted():
                        r = left_s.join(right_s, left_s["salted_key"] == right_s["salted_key"], "inner").agg(
                            F.count("*").alias("c"), F.sum("dim_val").alias("s")
                        ).collect()[0]
                        return (int(r["c"]), int(r["s"]))
                    return _salted, False

            adaptive_join_fn, adaptive_join_bypassed = make_adaptive_join(decision)

            for sname, fn, coll, extra in [
                ("Default", run_default_join, collector, {}),
                ("AQE", run_aqe_join, collector_aqe, {}),
                ("Predictor-Fixed", make_salted_join(pred_set), collector, common_pred),
                ("Predictor-Adaptive", adaptive_join_fn, collector,
                 {**common_pred, "adaptive_bypass": adaptive_join_bypassed,
                  "n_keys_salted": decision.total_keys_salted,
                  "skew_score": round(decision.skew_score, 4),
                  "adaptive_factor_range": factor_range_str,
                  "adaptive_top5_factors": top_factors_str}),
                ("Oracle", make_salted_join(true_heavy), collector, {}),
            ]:
                m = run_measured(coll, fn, repeats)
                if gt_join is None:
                    gt_join = m["result"]
                ok = (m["result"] == gt_join)
                row = {
                    "label": label, "spark_version": spark.version, "master": MASTER_URL,
                    "zipf_s": skew, "workload": "Join",
                    "strategy": sname, "n_records": n_records,
                    "wall_sec": m["wall_sec"], "wall_sec_std": m["wall_sec_std"],
                    "max_median_task_ratio": m["max_median_task_ratio"],
                    "shuffle_bytes_written": m["shuffle_bytes_written"],
                    "shuffle_bytes_read": m["shuffle_bytes_read"],
                    "total_shuffle_bytes": m["total_shuffle_bytes"],
                    "correctness": ok,
                    "precision": extra.get("precision", ""),
                    "recall": extra.get("recall", ""),
                    "f1": extra.get("f1", ""),
                    "top50_jaccard": extra.get("top50_jaccard", ""),
                    "true_heavy_count": extra.get("true_heavy_count", ""),
                    "predicted_heavy_count": extra.get("predicted_heavy_count", ""),
                    "adaptive_bypass": extra.get("adaptive_bypass", ""),
                    "n_keys_salted": extra.get("n_keys_salted", ""),
                    "skew_score": extra.get("skew_score", ""),
                    "adaptive_factor_range": extra.get("adaptive_factor_range", ""),
                    "adaptive_top5_factors": extra.get("adaptive_top5_factors", ""),
                }
                rows.append(row)
                print(
                    f"    [Jn] {sname:20s}: {m['wall_sec']:.3f}s ±{m['wall_sec_std']:.3f} "
                    f"| skew={m['max_median_task_ratio']:.2f} | shuf={m['total_shuffle_bytes']:,}B | ok={ok}"
                )

            df.unpersist()
            df_aqe.unpersist()
            dim_df.unpersist()
            dim_df_aqe.unpersist()

    finally:
        spark.stop()
        spark_aqe.stop()

    return rows


def main() -> None:
    print("=" * 70)
    print("PHASE A: Smoke test (N=10,000, 500 distinct keys, 1 repeat)")
    print("=" * 70)
    smoke_rows = run_benchmark(n_records=10_000, n_distinct=500, repeats=1, label="smoke")
    write_csv(OUT_DIR / "remediation_smoke_results.csv", smoke_rows)

    # Verify correctness of all smoke rows
    failed = [r for r in smoke_rows if r["correctness"] is not True]
    if failed:
        print(f"\n⚠️  {len(failed)} smoke test correctness failures!")
        for r in failed:
            print(f"  s={r['zipf_s']} {r['workload']} {r['strategy']}")
        sys.exit(1)
    else:
        print(f"\n✓ All {len(smoke_rows)} smoke test rows correct.\n")

    print("=" * 70)
    print("PHASE B: Standard benchmark (N=200,000, 5,000 distinct keys, 3 repeats)")
    print("=" * 70)
    std_rows = run_benchmark(n_records=200_000, n_distinct=5_000, repeats=3, label="standard")
    write_csv(OUT_DIR / "remediation_adaptive_benchmark_results.csv", std_rows)

    correct = sum(1 for r in std_rows if r["correctness"] is True)
    total = len(std_rows)
    print(f"\n✓ Standard benchmark complete: {correct}/{total} rows correct.")


if __name__ == "__main__":
    main()
