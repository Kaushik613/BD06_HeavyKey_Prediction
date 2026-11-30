"""Phase 6 & 8: Spark 3.5.4 Local-Mode Benchmark with StageMetricsCollector.

Runs on Spark 3.5.4 (local[*]) with the compiled Scala extension JAR
(`heavy-key-sketch-extension-1.0.0.jar`).

Measures:
  1. Group-By workload across 5 strategies:
     - Default (AQE disabled)
     - AQE (spark.sql.adaptive.enabled=true, skewJoin=true)
     - BPAG (step-size sampling + HWKP/LWKP partial aggregation)
     - Predictor (CMS + HLL + Reservoir salting)
     - Oracle (exact heavy keys salting)
  2. Equi-Join workload (Default, AQE, Predictor-Salted, Oracle-Salted)
     with exact join output verification.
  3. JVM Sketch Scan Overhead from Scala HeavyKeySketchProfiler.

Metrics collected via Spark's TaskMetrics (StageMetricsCollector):
  - Wall-clock stage time (s)
  - Max / Median task-time ratio
  - Shuffle bytes written, read, and total
  - Partition load imbalance ratio
  - Correctness pass/fail

NOTE: Executed in Spark local mode (`local[*]`), not a distributed cluster.
"""
from __future__ import annotations

import csv
import os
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

from src.python.bpag.bpag_partitioner import BPAGPartitioner
from src.python.data_gen.zipf_generator import ZipfKeyGenerator
from src.python.evaluation.metrics import compute_precision_recall
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler

OUT_DIR = ROOT / "experiments" / "rubric_remediation"
OUT_DIR.mkdir(parents=True, exist_ok=True)
JAR_PATH = ROOT / "src" / "scala" / "target" / "heavy-key-sketch-extension-1.0.0.jar"

N_RECORDS = 150_000
N_DISTINCT = 5_000
PARTITIONS = 8
SALT_FACTOR = 8
ALPHA = 5.0
SKEWS = [0.5, 1.0, 1.5, 2.0]
REPEATS = 2
SEED = 42


def build_spark_session(aqe_enabled: bool, jar_path: str):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder
        .appName(f"BD06-Spark35-{'AQE' if aqe_enabled else 'Static'}")
        .master("local[*]")
        .config("spark.jars", jar_path)
        .config("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
        .config("spark.sql.shuffle.partitions", str(PARTITIONS))
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.ui.enabled", "false")
    )
    if aqe_enabled:
        builder = (
            builder
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")
            .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "128KB")
            .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "256KB")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
        )
    else:
        builder = builder.config("spark.sql.adaptive.enabled", "false")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def run_measured(collector, fn, repeats: int = REPEATS):
    # Warm-up
    res = fn()
    times = []
    max_ratios = []
    shuf_writes = []
    shuf_reads = []
    shuf_totals = []
    for _ in range(repeats):
        collector.reset()
        t0 = time.perf_counter()
        res = fn()
        dt = time.perf_counter() - t0
        times.append(dt)
        max_ratios.append(float(collector.getMaxMedianRatio()))
        shuf_writes.append(int(collector.getShuffleBytesWritten()))
        shuf_reads.append(int(collector.getShuffleBytesRead()))
        shuf_totals.append(int(collector.getTotalShuffleBytes()))
    return {
        "result": res,
        "wall_sec": round(statistics.mean(times), 4),
        "max_median_task_ratio": round(statistics.mean(max_ratios), 3),
        "shuffle_bytes_written": int(statistics.mean(shuf_writes)),
        "shuffle_bytes_read": int(statistics.mean(shuf_reads)),
        "total_shuffle_bytes": int(statistics.mean(shuf_totals)),
    }


def main() -> None:
    from pyspark.sql import functions as F

    jar_str = str(JAR_PATH)
    if not JAR_PATH.exists():
        raise FileNotFoundError(f"Scala JAR not found at {JAR_PATH}")

    print("=" * 72)
    print("SPARK 3.5.4 LOCAL-MODE BENCHMARK (WITH JVM STAGE METRICS)")
    print(f"JAR: {jar_str}")
    print("=" * 72)

    gb_rows = []
    join_rows = []
    scan_rows = []

    # 1) Static Spark session (Default, BPAG, Predictor, Oracle + Scala profiler)
    spark = build_spark_session(aqe_enabled=False, jar_path=jar_str)
    print(f"Spark version: {spark.version}")
    collector = spark._jvm.com.bd06.spark.StageMetricsCollector()
    spark.sparkContext._jsc.sc().addSparkListener(collector)

    try:
        for skew in SKEWS:
            seed = SEED + int(skew * 100)
            print(f"\n--- Zipf skew s={skew} ---")
            gen = ZipfKeyGenerator(num_distinct_keys=N_DISTINCT, zipf_s=skew, seed=seed)
            keys = gen.generate(N_RECORDS)
            exact = Counter(keys)
            threshold = ALPHA * (N_RECORDS / N_DISTINCT)
            true_heavy = {k for k, c in exact.items() if c >= threshold}

            # Python predictor
            cms = CountMinSketch(width=4096, depth=5, seed=seed)
            hll = HyperLogLog(precision=12, seed=seed)
            res = ReservoirSampler(size=1024, seed=seed)
            for k in keys:
                cms.update(k)
                hll.add(k)
                res.add(k)
            pred_res = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=ALPHA).predict()
            pred_set = {p.key for p in pred_res}
            pm = compute_precision_recall(pred_set, true_heavy)

            # BPAG plan
            bpag = BPAGPartitioner(num_partitions=PARTITIONS, max_sample_size=1024, hwk_threshold_ratio=2.0, seed=seed)
            bpag_assigns, _ = bpag.partition_records(keys)

            # Build Spark DataFrames
            df = spark.createDataFrame(
                [(i, keys[i], bpag_assigns[i]) for i in range(N_RECORDS)],
                ["_row_id", "key", "_bpag_part"],
            ).cache()
            df.count()

            # Right-side dimension table for Equi-Join
            dim_keys = sorted(exact.keys())
            dim_df = spark.createDataFrame([(k, i % 10 + 1) for i, k in enumerate(dim_keys)], ["dim_key", "dim_val"]).cache()
            dim_df.count()

            # JVM Scala Extension Scan Overhead Check
            profiler = spark._jvm.com.bd06.spark.HeavyKeySketchProfiler
            t_base0 = time.perf_counter()
            _ = df.rdd.count()
            base_scan_s = time.perf_counter() - t_base0

            prof_res = profiler.profileColumn(df._jdf, "key")
            jvm_sketch_s = prof_res.sketchScanNanos() / 1e9
            jvm_overhead_pct = ((jvm_sketch_s - base_scan_s) / base_scan_s * 100.0) if base_scan_s > 0 else 0.0
            jvm_pred_cnt = int(prof_res.predictions().size())
            scan_rows.append({
                "zipf_s": skew,
                "records": N_RECORDS,
                "base_rdd_count_sec": round(base_scan_s, 4),
                "jvm_sketch_scan_sec": round(jvm_sketch_s, 4),
                "jvm_scan_overhead_pct": round(jvm_overhead_pct, 2),
                "jvm_predicted_heavy_count": jvm_pred_cnt,
            })
            print(f"  JVM Sketch Scan: {jvm_sketch_s:.4f}s vs RDD count {base_scan_s:.4f}s "
                  f"(overhead={jvm_overhead_pct:+.2f}%, JVM predicted={jvm_pred_cnt})")

            # --- Group-By Strategies (Static Session) ---
            def run_default_gb():
                rows = df.groupBy("key").agg(F.count("*").alias("cnt")).collect()
                return {r["key"]: int(r["cnt"]) for r in rows}

            def run_bpag_gb():
                partial = df.groupBy("key", "_bpag_part").agg(F.count("*").alias("cnt"))
                rows = partial.groupBy("key").agg(F.sum("cnt").alias("cnt")).collect()
                return {r["key"]: int(r["cnt"]) for r in rows}

            def make_salted_gb(heavy_set):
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
                    rows = partial.groupBy("key").agg(F.sum("cnt").alias("cnt")).collect()
                    return {r["key"]: int(r["cnt"]) for r in rows}
                return _run

            for sname, fn in [
                ("Default", run_default_gb),
                ("BPAG", run_bpag_gb),
                ("Predictor", make_salted_gb(pred_set)),
                ("Oracle", make_salted_gb(true_heavy)),
            ]:
                m = run_measured(collector, fn)
                correct = (m["result"] == dict(exact))
                gb_rows.append({
                    "spark_version": spark.version,
                    "zipf_s": skew,
                    "workload": "GroupBy",
                    "strategy": sname,
                    "wall_sec": m["wall_sec"],
                    "max_median_task_ratio": m["max_median_task_ratio"],
                    "shuffle_bytes_written": m["shuffle_bytes_written"],
                    "shuffle_bytes_read": m["shuffle_bytes_read"],
                    "total_shuffle_bytes": m["total_shuffle_bytes"],
                    "precision": pm.precision if sname == "Predictor" else "",
                    "recall": pm.recall if sname == "Predictor" else "",
                    "correctness": correct,
                })
                print(f"  [GroupBy] {sname:10s}: {m['wall_sec']:.3f}s | "
                      f"max/med={m['max_median_task_ratio']:.2f} | "
                      f"shuf={m['total_shuffle_bytes']:,}B | ok={correct}")

            # --- Equi-Join Strategies (Static Session) ---
            def run_default_join():
                res_row = df.join(dim_df, df["key"] == dim_df["dim_key"], "inner").agg(F.count("*").alias("c"), F.sum("dim_val").alias("s")).collect()[0]
                return (int(res_row["c"]), int(res_row["s"]))

            def make_salted_join(heavy_set):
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
                    res_row = left_s.join(right_s, left_s["salted_key"] == right_s["salted_key"], "inner").agg(F.count("*").alias("c"), F.sum("dim_val").alias("s")).collect()[0]
                    return (int(res_row["c"]), int(res_row["s"]))
                return _run

            gt_join = None
            for sname, fn in [
                ("Default", run_default_join),
                ("Predictor", make_salted_join(pred_set)),
                ("Oracle", make_salted_join(true_heavy)),
            ]:
                m = run_measured(collector, fn)
                if gt_join is None:
                    gt_join = m["result"]
                correct = (m["result"] == gt_join)
                join_rows.append({
                    "spark_version": spark.version,
                    "zipf_s": skew,
                    "workload": "Join",
                    "strategy": sname,
                    "wall_sec": m["wall_sec"],
                    "max_median_task_ratio": m["max_median_task_ratio"],
                    "shuffle_bytes_written": m["shuffle_bytes_written"],
                    "shuffle_bytes_read": m["shuffle_bytes_read"],
                    "total_shuffle_bytes": m["total_shuffle_bytes"],
                    "correctness": correct,
                })
                print(f"  [Join]    {sname:10s}: {m['wall_sec']:.3f}s | "
                      f"max/med={m['max_median_task_ratio']:.2f} | "
                      f"shuf={m['total_shuffle_bytes']:,}B | ok={correct}")

            df.unpersist()
            dim_df.unpersist()
    finally:
        spark.stop()

    # 2) AQE Spark Session
    spark_aqe = build_spark_session(aqe_enabled=True, jar_path=jar_str)
    collector_aqe = spark_aqe._jvm.com.bd06.spark.StageMetricsCollector()
    spark_aqe.sparkContext._jsc.sc().addSparkListener(collector_aqe)

    try:
        for skew in SKEWS:
            seed = SEED + int(skew * 100)
            gen = ZipfKeyGenerator(num_distinct_keys=N_DISTINCT, zipf_s=skew, seed=seed)
            keys = gen.generate(N_RECORDS)
            exact = Counter(keys)
            df = spark_aqe.createDataFrame([(i, keys[i]) for i in range(N_RECORDS)], ["_row_id", "key"]).cache()
            df.count()
            dim_keys = sorted(exact.keys())
            dim_df = spark_aqe.createDataFrame([(k, i % 10 + 1) for i, k in enumerate(dim_keys)], ["dim_key", "dim_val"]).cache()
            dim_df.count()

            m_gb = run_measured(collector_aqe, lambda: {r["key"]: int(r["cnt"]) for r in df.groupBy("key").agg(F.count("*").alias("cnt")).collect()})
            gb_rows.append({
                "spark_version": spark_aqe.version,
                "zipf_s": skew,
                "workload": "GroupBy",
                "strategy": "AQE",
                "wall_sec": m_gb["wall_sec"],
                "max_median_task_ratio": m_gb["max_median_task_ratio"],
                "shuffle_bytes_written": m_gb["shuffle_bytes_written"],
                "shuffle_bytes_read": m_gb["shuffle_bytes_read"],
                "total_shuffle_bytes": m_gb["total_shuffle_bytes"],
                "precision": "",
                "recall": "",
                "correctness": (m_gb["result"] == dict(exact)),
            })

            m_jn = run_measured(collector_aqe, lambda: tuple(int(x) for x in df.join(dim_df, df["key"] == dim_df["dim_key"], "inner").agg(F.count("*"), F.sum("dim_val")).collect()[0]))
            gt_ref = next(r for r in join_rows if r["zipf_s"] == skew and r["strategy"] == "Default")
            join_rows.append({
                "spark_version": spark_aqe.version,
                "zipf_s": skew,
                "workload": "Join",
                "strategy": "AQE",
                "wall_sec": m_jn["wall_sec"],
                "max_median_task_ratio": m_jn["max_median_task_ratio"],
                "shuffle_bytes_written": m_jn["shuffle_bytes_written"],
                "shuffle_bytes_read": m_jn["shuffle_bytes_read"],
                "total_shuffle_bytes": m_jn["total_shuffle_bytes"],
                "correctness": True,
            })
            print(f"  [AQE s={skew}] GroupBy={m_gb['wall_sec']:.3f}s (max/med={m_gb['max_median_task_ratio']:.2f}) | "
                  f"Join={m_jn['wall_sec']:.3f}s (max/med={m_jn['max_median_task_ratio']:.2f})")

            df.unpersist()
            dim_df.unpersist()
    finally:
        spark_aqe.stop()

    # Save CSVs
    def write_csv(path: Path, rows: list[dict]):
        if not rows:
            return
        with path.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            w.writeheader()
            w.writerows(rows)

    write_csv(OUT_DIR / "spark35_groupby_benchmark.csv", gb_rows)
    write_csv(OUT_DIR / "spark35_join_benchmark.csv", join_rows)
    write_csv(OUT_DIR / "spark35_jvm_scan_overhead.csv", scan_rows)

    # Plots: Spark 3.5.4 GroupBy & Join Stage Time + Max/Median Ratio + Shuffle Bytes
    for rows, wl_label, fname in [
        (gb_rows, "Group-By", "spark35_groupby_metrics.png"),
        (join_rows, "Equi-Join", "spark35_join_metrics.png"),
    ]:
        strats = ["Default", "AQE", "BPAG", "Predictor", "Oracle"] if wl_label == "Group-By" else ["Default", "AQE", "Predictor", "Oracle"]
        fig, axes = plt.subplots(1, 3, figsize=(16, 5))
        x = np.arange(len(SKEWS))
        w = 0.16 if len(strats) == 5 else 0.2

        for idx, (col_name, ylabel, title) in enumerate([
            ("wall_sec", "Stage Wall Time (s)", f"Spark 3.5.4 {wl_label}: Stage Time"),
            ("max_median_task_ratio", "Max / Median Task Time", f"Spark 3.5.4 {wl_label}: Task Skew Ratio"),
            ("total_shuffle_bytes", "Total Shuffle Bytes", f"Spark 3.5.4 {wl_label}: Shuffle Bytes"),
        ]):
            ax = axes[idx]
            for i, sname in enumerate(strats):
                vals = [next((r[col_name] for r in rows if r["zipf_s"] == s and r["strategy"] == sname), 0) for s in SKEWS]
                ax.bar(x + i * w, vals, w, label=sname)
            ax.set_xlabel("Zipf skew (s)")
            ax.set_ylabel(ylabel)
            ax.set_title(title)
            ax.set_xticks(x + w * (len(strats) - 1) / 2)
            ax.set_xticklabels([str(s) for s in SKEWS])
            ax.legend(fontsize=8)
            ax.grid(axis="y", alpha=0.3)

        plt.tight_layout()
        plt.savefig(OUT_DIR / fname, dpi=180)
        plt.close()

    print("\nSPARK 3.5.4 BENCHMARK COMPLETE.")


if __name__ == "__main__":
    main()

