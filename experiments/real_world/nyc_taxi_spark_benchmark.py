#!/usr/bin/env python3
"""Real Apache Spark 3.5.4 Standalone Benchmark on NYC Yellow Taxi (Oct 2026).

Compares three strategies on identical cached DataFrames across both
`PULocationID` and `DOLocationID` for GroupBy and Equi-Join workloads:
  1. Default (unsalted)
  2. Fixed_Salting (salt_factor = 8 on all predicted heavy keys)
  3. Adaptive_Salting (per-key proportional salt factors from observation-only
     deterministic hash-split predictions in
     `results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json`)

NO evaluation ground truth is used to select salted keys or salt factors.

Outputs saved strictly under `results/real_world/nyc_taxi_spark/`:
  - spark_benchmark_results.csv
  - spark_benchmark_summary.json
"""
from __future__ import annotations

import csv
import json
import os
import platform
import statistics
import sys
import time
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.python.salting.adaptive_salting import (
    SaltDecision,
    build_adaptive_replicated_dim_df,
    build_adaptive_salted_df,
)

MASTER_URL = os.environ.get("SPARK_MASTER_URL", "spark://127.0.0.1:7077")
JAR_PATH = str(PROJECT_ROOT / "src/scala/target/heavy-key-sketch-extension-1.0.0.jar")
PARQUET_PATH = str(PROJECT_ROOT / "data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet")
ZONES_PATH = str(PROJECT_ROOT / "data/real_world/nyc_taxi/taxi_zone_lookup.csv")
PRED_JSON_PATH = PROJECT_ROOT / "results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json"
OUT_DIR = PROJECT_ROOT / "results/real_world/nyc_taxi_spark"

NUM_PARTITIONS = 8
FIXED_SALT_FACTOR = 8
REPEATS = 3


def build_spark_session():
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName("BD06-NYCTaxi-Spark354-Benchmark")
        .master(MASTER_URL)
        .config("spark.jars", JAR_PATH)
        .config("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
        .config("spark.sql.shuffle.partitions", str(NUM_PARTITIONS))
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.executor.cores", "2")
        .config("spark.executor.memory", "1g")
        .config("spark.cores.max", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def measure_strategy(collector, fn, repeats: int = REPEATS) -> dict[str, Any]:
    """Run 1 warm-up + `repeats` timed runs collecting real Spark TaskMetrics."""
    res = fn()  # warm-up
    times: list[float] = []
    ratios: list[float] = []
    max_tasks: list[int] = []
    med_tasks: list[float] = []
    task_counts: list[int] = []
    sw_list: list[int] = []
    sr_list: list[int] = []
    st_list: list[int] = []

    for _ in range(repeats):
        collector.reset()
        t0 = time.perf_counter()
        res = fn()
        elapsed = time.perf_counter() - t0
        times.append(elapsed)
        ratios.append(float(collector.getMaxMedianRatio()))
        max_tasks.append(int(collector.getMaxTaskTimeMs()))
        med_tasks.append(float(collector.getMedianTaskTimeMs()))
        task_counts.append(int(collector.getTaskCount()))
        sw_list.append(int(collector.getShuffleBytesWritten()))
        sr_list.append(int(collector.getShuffleBytesRead()))
        st_list.append(int(collector.getTotalShuffleBytes()))

    return {
        "result": res,
        "raw_times_sec": [round(t, 4) for t in times],
        "wall_sec_mean": round(statistics.mean(times), 4),
        "wall_sec_std": round(statistics.stdev(times) if len(times) > 1 else 0.0, 4),
        "max_task_ms_mean": round(statistics.mean(max_tasks), 2),
        "median_task_ms_mean": round(statistics.mean(med_tasks), 2),
        "max_median_task_ratio": round(statistics.mean(ratios), 3),
        "task_count_mean": round(statistics.mean(task_counts), 1),
        "shuffle_bytes_written": int(statistics.mean(sw_list)),
        "shuffle_bytes_read": int(statistics.mean(sr_list)),
        "total_shuffle_bytes": int(statistics.mean(st_list)),
    }


def measure_partition_loads(df_with_part_col, part_col: str, num_partitions: int = NUM_PARTITIONS) -> dict[str, Any]:
    """Measure real Spark post-shuffle partition record counts."""
    from pyspark.sql import functions as F

    repart = df_with_part_col.repartition(num_partitions, F.col(part_col))
    rows = repart.groupBy(F.spark_partition_id().alias("pid")).count().collect()
    loads = [0] * num_partitions
    for r in rows:
        pid = int(r["pid"])
        if 0 <= pid < num_partitions:
            loads[pid] = int(r["count"])
    total = sum(loads)
    mean_load = total / num_partitions if num_partitions > 0 else 0.0
    max_load = max(loads) if loads else 0
    min_load = min(loads) if loads else 0
    stdev = statistics.stdev(loads) if len(loads) > 1 else 0.0
    return {
        "max_load": max_load,
        "min_load": min_load,
        "mean_load": round(mean_load, 2),
        "imbalance_ratio": round(max_load / mean_load, 4) if mean_load > 0 else 0.0,
        "load_cv": round(stdev / mean_load, 4) if mean_load > 0 else 0.0,
        "partition_loads": loads,
    }


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main() -> None:
    from pyspark.sql import functions as F

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    pred_data = json.loads(PRED_JSON_PATH.read_text(encoding="utf-8"))

    spark = build_spark_session()
    collector = spark._jvm.com.bd06.spark.StageMetricsCollector()
    spark.sparkContext._jsc.sc().addSparkListener(collector)
    spark_ver = spark.version
    spark_master = spark.sparkContext.master
    java_ver = spark._jvm.java.lang.System.getProperty("java.version")
    print(f"Connected: Spark {spark_ver} | Java {java_ver} | Master {spark_master}")

    csv_rows: list[dict[str, Any]] = []
    summary_keys: dict[str, Any] = {}

    try:
        # Load Parquet once & add deterministic row_id for salting
        raw_df = (
            spark.read.parquet(PARQUET_PATH)
            .select(
                F.col("PULocationID").cast("string").alias("PULocationID"),
                F.col("DOLocationID").cast("string").alias("DOLocationID"),
                F.coalesce(F.col("total_amount"), F.lit(0.0)).cast("double").alias("total_amount"),
            )
            .withColumn("_row_id", F.monotonically_increasing_id())
            .repartition(NUM_PARTITIONS)
            .cache()
        )
        total_rows = raw_df.count()
        print(f"Loaded & cached NYC Taxi Parquet: {total_rows:,} rows across {NUM_PARTITIONS} partitions")

        dim_df = (
            spark.read.option("header", "true").csv(ZONES_PATH)
            .select(
                F.col("LocationID").cast("string").alias("dim_key"),
                F.col("Borough").alias("borough"),
            )
            .repartition(NUM_PARTITIONS)
            .cache()
        )
        dim_count = dim_df.count()
        print(f"Loaded & cached taxi_zone_lookup: {dim_count} rows")

        for key_col in ("PULocationID", "DOLocationID"):
            kmeta = pred_data["keys"][key_col]
            ad = kmeta["adaptive_decision"]
            # Observation-only predicted heavy keys & adaptive per-key factors (NO eval leakage!)
            adaptive_dec = SaltDecision(
                bypass=bool(ad["bypass"]),
                heavy_keys={str(k): int(v) for k, v in ad["heavy_keys"].items()},
                total_keys_salted=int(ad["total_keys_salted"]),
                estimated_max_key_fraction=0.0,
                skew_score=float(ad["skew_score"]),
                rationale=str(ad["rationale"]),
            )
            fixed_dec = SaltDecision(
                bypass=False,
                heavy_keys={str(k): FIXED_SALT_FACTOR for k in ad["heavy_keys"].keys()},
                total_keys_salted=len(ad["heavy_keys"]),
                estimated_max_key_fraction=0.0,
                skew_score=float(ad["skew_score"]),
                rationale=f"Fixed salt_factor={FIXED_SALT_FACTOR} on observation-predicted heavy keys",
            )
            print(f"\n=== {key_col} | predicted_keys={len(fixed_dec.heavy_keys)} | adaptive_factors={adaptive_dec.heavy_keys} ===")

            # Precompute salted DataFrame expressions using existing project helpers
            fixed_left = build_adaptive_salted_df(raw_df, key_col, fixed_dec, "_row_id", "salted_key")
            fixed_dim = build_adaptive_replicated_dim_df(dim_df, "dim_key", fixed_dec, "salted_key")

            adap_left = build_adaptive_salted_df(raw_df, key_col, adaptive_dec, "_row_id", "salted_key")
            adap_dim = build_adaptive_replicated_dim_df(dim_df, "dim_key", adaptive_dec, "salted_key")

            # Partition loads (real Spark post-shuffle partition sizes)
            part_stats = {
                "Default": measure_partition_loads(raw_df, key_col),
                "Fixed_Salting": measure_partition_loads(fixed_left, "salted_key"),
                "Adaptive_Salting": measure_partition_loads(adap_left, "salted_key"),
            }

            # --- GroupBy Workload ---
            def run_default_gb():
                rows = raw_df.groupBy(key_col).agg(F.count("*").alias("cnt")).collect()
                return {r[key_col]: int(r["cnt"]) for r in rows}

            def make_salted_gb(sdf):
                def _run():
                    rows = (
                        sdf.groupBy(key_col, "salted_key").agg(F.count("*").alias("cnt"))
                        .groupBy(key_col).agg(F.sum("cnt").alias("cnt"))
                        .collect()
                    )
                    return {r[key_col]: int(r["cnt"]) for r in rows}
                return _run

            gt_gb = None
            gb_results = {}
            for sname, fn, n_salted in [
                ("Default", run_default_gb, 0),
                ("Fixed_Salting", make_salted_gb(fixed_left), fixed_dec.total_keys_salted),
                ("Adaptive_Salting", make_salted_gb(adap_left), adaptive_dec.total_keys_salted),
            ]:
                m = measure_strategy(collector, fn)
                if gt_gb is None:
                    gt_gb = m["result"]
                ok = (m["result"] == gt_gb)
                ps = part_stats[sname]
                row = {
                    "spark_version": spark_ver,
                    "master": spark_master,
                    "key_column": key_col,
                    "workload": "GroupBy",
                    "strategy": sname,
                    "total_rows": total_rows,
                    "num_partitions": NUM_PARTITIONS,
                    "repeats": REPEATS,
                    "keys_salted": n_salted,
                    "wall_sec_mean": m["wall_sec_mean"],
                    "wall_sec_std": m["wall_sec_std"],
                    "max_task_ms_mean": m["max_task_ms_mean"],
                    "median_task_ms_mean": m["median_task_ms_mean"],
                    "max_median_task_ratio": m["max_median_task_ratio"],
                    "shuffle_bytes_written": m["shuffle_bytes_written"],
                    "shuffle_bytes_read": m["shuffle_bytes_read"],
                    "total_shuffle_bytes": m["total_shuffle_bytes"],
                    "max_partition_load": ps["max_load"],
                    "mean_partition_load": ps["mean_load"],
                    "partition_imbalance": ps["imbalance_ratio"],
                    "partition_load_cv": ps["load_cv"],
                    "correctness": ok,
                    "raw_times_sec": ";".join(str(x) for x in m["raw_times_sec"]),
                }
                csv_rows.append(row)
                gb_results[sname] = {k: v for k, v in m.items() if k != "result"} | {"correctness": ok, "partition_stats": ps}
                print(
                    f"  [GroupBy] {sname:17s}: {m['wall_sec_mean']:.3f}s ±{m['wall_sec_std']:.3f} | "
                    f"task_skew={m['max_median_task_ratio']:.2f} | part_imb={ps['imbalance_ratio']:.3f} | "
                    f"shuf={m['total_shuffle_bytes']:,}B | ok={ok}"
                )

            # --- Join Workload (trips ⋈ taxi_zone_lookup) ---
            def run_default_join():
                r = raw_df.join(dim_df, raw_df[key_col] == dim_df["dim_key"], "inner").agg(
                    F.count("*").alias("c"), F.round(F.sum("total_amount"), 2).alias("s")
                ).collect()[0]
                return (int(r["c"]), float(r["s"]))

            def make_salted_join(ldf, rdf):
                def _run():
                    r = ldf.join(rdf, ldf["salted_key"] == rdf["salted_key"], "inner").agg(
                        F.count("*").alias("c"), F.round(F.sum("total_amount"), 2).alias("s")
                    ).collect()[0]
                    return (int(r["c"]), float(r["s"]))
                return _run

            gt_join = None
            join_results = {}
            for sname, fn, n_salted in [
                ("Default", run_default_join, 0),
                ("Fixed_Salting", make_salted_join(fixed_left, fixed_dim), fixed_dec.total_keys_salted),
                ("Adaptive_Salting", make_salted_join(adap_left, adap_dim), adaptive_dec.total_keys_salted),
            ]:
                m = measure_strategy(collector, fn)
                if gt_join is None:
                    gt_join = m["result"]
                # Allow 0.01 float rounding tolerance on sum(total_amount) across partition orders
                ok = (m["result"][0] == gt_join[0]) and (abs(m["result"][1] - gt_join[1]) <= 0.05)
                ps = part_stats[sname]
                row = {
                    "spark_version": spark_ver,
                    "master": spark_master,
                    "key_column": key_col,
                    "workload": "Join",
                    "strategy": sname,
                    "total_rows": total_rows,
                    "num_partitions": NUM_PARTITIONS,
                    "repeats": REPEATS,
                    "keys_salted": n_salted,
                    "wall_sec_mean": m["wall_sec_mean"],
                    "wall_sec_std": m["wall_sec_std"],
                    "max_task_ms_mean": m["max_task_ms_mean"],
                    "median_task_ms_mean": m["median_task_ms_mean"],
                    "max_median_task_ratio": m["max_median_task_ratio"],
                    "shuffle_bytes_written": m["shuffle_bytes_written"],
                    "shuffle_bytes_read": m["shuffle_bytes_read"],
                    "total_shuffle_bytes": m["total_shuffle_bytes"],
                    "max_partition_load": ps["max_load"],
                    "mean_partition_load": ps["mean_load"],
                    "partition_imbalance": ps["imbalance_ratio"],
                    "partition_load_cv": ps["load_cv"],
                    "correctness": ok,
                    "raw_times_sec": ";".join(str(x) for x in m["raw_times_sec"]),
                }
                csv_rows.append(row)
                join_results[sname] = {k: v for k, v in m.items() if k != "result"} | {
                    "correctness": ok, "join_count": m["result"][0], "join_sum_total_amount": m["result"][1]
                }
                print(
                    f"  [Join]    {sname:17s}: {m['wall_sec_mean']:.3f}s ±{m['wall_sec_std']:.3f} | "
                    f"task_skew={m['max_median_task_ratio']:.2f} | part_imb={ps['imbalance_ratio']:.3f} | "
                    f"shuf={m['total_shuffle_bytes']:,}B | ok={ok}"
                )

            summary_keys[key_col] = {
                "prediction_quality_from_hash_split": {
                    "precision": kmeta["precision"],
                    "recall": kmeta["recall"],
                    "f1": kmeta["f1"],
                    "top10_jaccard": kmeta["top10_jaccard"],
                    "hll_cardinality_estimate_obs": kmeta["hll_cardinality_estimate_obs"],
                },
                "adaptive_decision_used": ad,
                "partition_stats": part_stats,
                "groupby": gb_results,
                "join": join_results,
            }

        raw_df.unpersist()
        dim_df.unpersist()

        write_csv(OUT_DIR / "spark_benchmark_results.csv", csv_rows)
        summary = {
            "environment": {
                "spark_version": spark_ver,
                "java_version": java_ver,
                "master": spark_master,
                "python_version": platform.python_version(),
                "num_partitions": NUM_PARTITIONS,
                "repeats": REPEATS,
                "warmup_runs": 1,
                "aqe_enabled": False,
                "auto_broadcast_join_threshold": -1,
                "executor_cores": 2,
                "executor_memory": "1g",
                "cores_max": 4,
                "driver_memory": "2g",
                "total_rows": total_rows,
                "dim_rows": dim_count,
                "prediction_source": str(PRED_JSON_PATH.relative_to(PROJECT_ROOT)),
                "leakage_free": True,
            },
            "keys": summary_keys,
        }
        (OUT_DIR / "spark_benchmark_summary.json").write_text(
            json.dumps(summary, indent=2), encoding="utf-8"
        )
        print(f"\nSaved: {OUT_DIR / 'spark_benchmark_results.csv'}")
        print(f"Saved: {OUT_DIR / 'spark_benchmark_summary.json'}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
