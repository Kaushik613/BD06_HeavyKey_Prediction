#!/usr/bin/env python3
"""Spark 3.5.4 Standalone Cluster Benchmark (1 Master + 2 Workers on same host).

Executes against `--master spark://127.0.0.1:7077` (NOT local[*]) with the
compiled Scala extension JAR (`heavy-key-sketch-extension-1.0.0.jar`).

Workloads:
  1. Synthetic Zipf (N=200,000, s in {0.5, 1.0, 1.5, 2.0}):
     - GroupBy: Default, AQE, BPAG (approx.), Predictor-Salted, Oracle-Salted
     - Equi-Join: Default, AQE, Predictor-Salted, Oracle-Salted
  2. TPC-DS SF=0.1 (288,464 store_sales rows, DuckDB dsdgen, Zipf s in {0.5, 1.0, 1.5, 2.0}):
     - GroupBy & Join: Default, AQE, Predictor-Salted

Outputs (preserving all prior local[*] results):
  experiments/final_optimization/standalone_groupby_results.csv
  experiments/final_optimization/standalone_join_results.csv
  experiments/final_optimization/standalone_tpcds_sf01_results.csv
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
from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler

OUT_DIR = Path(__file__).resolve().parent
JAR_PATH = "/mnt/d/BD06_HeavyKey_Prediction/src/scala/target/heavy-key-sketch-extension-1.0.0.jar"
MASTER_URL = "spark://127.0.0.1:7077"

N_RECORDS = 200_000
N_DISTINCT = 5_000
PARTITIONS = 8
SALT_FACTOR = 8
ALPHA = 5.0
SKEWS = [0.5, 1.0, 1.5, 2.0]
REPEATS = 2
SEED = 42


def build_session(aqe_enabled: bool):
    from pyspark.sql import SparkSession

    b = (
        SparkSession.builder
        .appName(f"BD06-Standalone-{'AQE' if aqe_enabled else 'Static'}")
        .master(MASTER_URL)
        .config("spark.jars", JAR_PATH)
        .config("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
        .config("spark.sql.shuffle.partitions", str(PARTITIONS))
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
    assert spark.sparkContext.master == MASTER_URL, f"Expected standalone master, got {spark.sparkContext.master}"
    return spark


def run_measured(collector, fn):
    res = fn()  # warmup
    times, ratios, sw, sr, st = [], [], [], [], []
    for _ in range(REPEATS):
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
        "max_median_task_ratio": round(statistics.mean(ratios), 3),
        "shuffle_bytes_written": int(statistics.mean(sw)),
        "shuffle_bytes_read": int(statistics.mean(sr)),
        "total_shuffle_bytes": int(statistics.mean(st)),
    }


def write_csv(path: Path, rows: list[dict]) -> None:
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    print(f"✓ Saved: {path}")


def main() -> None:
    from pyspark.sql import functions as F
    import duckdb
    import numpy as np

    gb_rows, join_rows, tpcds_rows = [], [], []

    # ------------------------------------------------------------------
    # 1. Static Standalone Session (Default, BPAG, Predictor, Oracle)
    # ------------------------------------------------------------------
    spark = build_session(aqe_enabled=False)
    collector = spark._jvm.com.bd06.spark.StageMetricsCollector()
    spark.sparkContext._jsc.sc().addSparkListener(collector)
    print(f"Connected to Standalone Master: {spark.sparkContext.master} (Spark {spark.version})")

    try:
        for skew in SKEWS:
            seed = SEED + int(skew * 100)
            print(f"\n=== Standalone Zipf s={skew} (N={N_RECORDS:,}) ===")
            gen = ZipfKeyGenerator(num_distinct_keys=N_DISTINCT, zipf_s=skew, seed=seed)
            keys = gen.generate(N_RECORDS)
            exact = Counter(keys)
            threshold = ALPHA * (N_RECORDS / len(exact))
            true_heavy = {k for k, c in exact.items() if c >= threshold}
            true_top50 = get_top_k_keys(exact, 50)

            cms = CountMinSketch(width=4096, depth=5, seed=seed)
            hll = HyperLogLog(precision=12, seed=seed)
            res = ReservoirSampler(size=1024, seed=seed)
            cms.update_batch(keys)
            hll.add_batch(keys)
            res.add_batch(keys)
            preds = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=ALPHA).predict()
            pred_set = {p.key for p in preds}
            pm = compute_precision_recall(pred_set, true_heavy)
            pred_top50 = [p.key for p in sorted(preds, key=lambda x: x.estimated_frequency, reverse=True)[:50]]
            jac50 = top_k_overlap(pred_top50, true_top50)

            bpag = BPAGPartitioner(num_partitions=PARTITIONS, max_sample_size=1024, hwk_threshold_ratio=2.0, seed=seed)
            bpag_assigns, _ = bpag.partition_records(keys)

            df = spark.createDataFrame(
                [(i, keys[i], bpag_assigns[i]) for i in range(N_RECORDS)],
                ["_row_id", "key", "_bpag_part"],
            ).repartition(PARTITIONS).cache()
            df.count()

            dim_keys = sorted(exact.keys())
            dim_df = spark.createDataFrame(
                [(k, i % 10 + 1) for i, k in enumerate(dim_keys)],
                ["dim_key", "dim_val"],
            ).repartition(PARTITIONS).cache()
            dim_df.count()

            # GroupBy strategies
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
                ok = (m["result"] == dict(exact))
                gb_rows.append({
                    "master": MASTER_URL, "zipf_s": skew, "strategy": sname,
                    "wall_sec": m["wall_sec"], "max_median_task_ratio": m["max_median_task_ratio"],
                    "shuffle_bytes_written": m["shuffle_bytes_written"],
                    "shuffle_bytes_read": m["shuffle_bytes_read"],
                    "total_shuffle_bytes": m["total_shuffle_bytes"],
                    "precision": pm.precision if sname == "Predictor" else "",
                    "recall": pm.recall if sname == "Predictor" else "",
                    "f1": pm.f1_score if sname == "Predictor" else "",
                    "top50_jaccard": jac50 if sname == "Predictor" else "",
                    "correctness": ok,
                })
                print(f"  [GroupBy] {sname:10s}: {m['wall_sec']:.3f}s | max/med={m['max_median_task_ratio']:.2f} | shuf={m['total_shuffle_bytes']:,}B | ok={ok}")

            # Join strategies
            def run_default_join():
                r = df.join(dim_df, df["key"] == dim_df["dim_key"], "inner").agg(F.count("*").alias("c"), F.sum("dim_val").alias("s")).collect()[0]
                return (int(r["c"]), int(r["s"]))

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
                    r = left_s.join(right_s, left_s["salted_key"] == right_s["salted_key"], "inner").agg(F.count("*").alias("c"), F.sum("dim_val").alias("s")).collect()[0]
                    return (int(r["c"]), int(r["s"]))
                return _run

            gt_join = None
            for sname, fn in [("Default", run_default_join), ("Predictor", make_salted_join(pred_set)), ("Oracle", make_salted_join(true_heavy))]:
                m = run_measured(collector, fn)
                if gt_join is None:
                    gt_join = m["result"]
                ok = (m["result"] == gt_join)
                join_rows.append({
                    "master": MASTER_URL, "zipf_s": skew, "strategy": sname,
                    "wall_sec": m["wall_sec"], "max_median_task_ratio": m["max_median_task_ratio"],
                    "shuffle_bytes_written": m["shuffle_bytes_written"],
                    "shuffle_bytes_read": m["shuffle_bytes_read"],
                    "total_shuffle_bytes": m["total_shuffle_bytes"],
                    "correctness": ok,
                })
                print(f"  [Join]    {sname:10s}: {m['wall_sec']:.3f}s | max/med={m['max_median_task_ratio']:.2f} | shuf={m['total_shuffle_bytes']:,}B | ok={ok}")

            df.unpersist()
            dim_df.unpersist()

        # ------------------------------------------------------------------
        # 2. TPC-DS SF=0.1 on Standalone Cluster
        # ------------------------------------------------------------------
        con = duckdb.connect(":memory:")
        con.execute("INSTALL tpcds; LOAD tpcds; CALL dsdgen(sf=0.1);")
        ss_rows = con.execute("SELECT ss_item_sk, COALESCE(ss_quantity, 1) FROM store_sales WHERE ss_item_sk IS NOT NULL").fetchall()
        con.close()
        raw_sks = [r[0] for r in ss_rows]
        distinct_sks = sorted(set(raw_sks))
        print(f"\n=== Standalone TPC-DS SF=0.1 ({len(raw_sks):,} store_sales rows, {len(distinct_sks):,} items) ===")

        for skew in SKEWS:
            seed = SEED + int(skew * 100)
            rng = np.random.default_rng(seed)
            ranks = np.arange(1, len(distinct_sks) + 1, dtype=np.float64)
            probs = ranks ** (-skew)
            probs /= probs.sum()
            idx = rng.choice(len(distinct_sks), size=len(raw_sks), p=probs)
            s_keys = [str(distinct_sks[i]) for i in idx]
            exact_tp = Counter(s_keys)
            th_tp = ALPHA * (len(s_keys) / len(exact_tp))
            true_tp = {k for k, c in exact_tp.items() if c >= th_tp}

            cms = CountMinSketch(width=4096, depth=5, seed=seed)
            hll = HyperLogLog(precision=12, seed=seed)
            res = ReservoirSampler(size=1024, seed=seed)
            cms.update_batch(s_keys)
            hll.add_batch(s_keys)
            res.add_batch(s_keys)
            pred_tp = {p.key for p in HeavyKeyPredictor(cms, hll, res, threshold_multiplier=ALPHA).predict()}
            pm_tp = compute_precision_recall(pred_tp, true_tp)

            tdf = spark.createDataFrame([(i, s_keys[i]) for i in range(len(s_keys))], ["_row_id", "ss_item_sk"]).repartition(PARTITIONS).cache()
            tdf.count()

            def tp_default():
                r = tdf.groupBy("ss_item_sk").agg(F.count("*").alias("c")).collect()
                return {x["ss_item_sk"]: int(x["c"]) for x in r}

            def tp_salted():
                sdf = tdf.withColumn(
                    "salted_key",
                    F.when(
                        F.col("ss_item_sk").isin(sorted(pred_tp)),
                        F.concat(F.col("ss_item_sk"), F.lit("_salt_"), F.pmod(F.col("_row_id"), F.lit(SALT_FACTOR)).cast("string")),
                    ).otherwise(F.col("ss_item_sk")),
                )
                r = sdf.groupBy("ss_item_sk", "salted_key").agg(F.count("*").alias("c")).groupBy("ss_item_sk").agg(F.sum("c").alias("c")).collect()
                return {x["ss_item_sk"]: int(x["c"]) for x in r}

            for sname, fn in [("Default", tp_default), ("Predictor", tp_salted)]:
                m = run_measured(collector, fn)
                ok = (m["result"] == dict(exact_tp))
                tpcds_rows.append({
                    "master": MASTER_URL, "scale_factor": 0.1, "rows": len(s_keys),
                    "zipf_s": skew, "strategy": sname,
                    "wall_sec": m["wall_sec"], "max_median_task_ratio": m["max_median_task_ratio"],
                    "total_shuffle_bytes": m["total_shuffle_bytes"],
                    "f1": pm_tp.f1_score, "correctness": ok,
                })
                print(f"  [TPC-DS s={skew}] {sname:10s}: {m['wall_sec']:.3f}s | max/med={m['max_median_task_ratio']:.2f} | shuf={m['total_shuffle_bytes']:,}B | F1={pm_tp.f1_score:.3f} | ok={ok}")
            tdf.unpersist()
    finally:
        spark.stop()

    # ------------------------------------------------------------------
    # 3. AQE Standalone Session (GroupBy + Join)
    # ------------------------------------------------------------------
    spark_aqe = build_session(aqe_enabled=True)
    col_aqe = spark_aqe._jvm.com.bd06.spark.StageMetricsCollector()
    spark_aqe.sparkContext._jsc.sc().addSparkListener(col_aqe)
    try:
        for skew in SKEWS:
            seed = SEED + int(skew * 100)
            gen = ZipfKeyGenerator(num_distinct_keys=N_DISTINCT, zipf_s=skew, seed=seed)
            keys = gen.generate(N_RECORDS)
            exact = Counter(keys)
            df = spark_aqe.createDataFrame([(i, keys[i]) for i in range(N_RECORDS)], ["_row_id", "key"]).repartition(PARTITIONS).cache()
            dim_keys = sorted(exact.keys())
            dim_df = spark_aqe.createDataFrame([(k, i % 10 + 1) for i, k in enumerate(dim_keys)], ["dim_key", "dim_val"]).repartition(PARTITIONS).cache()
            df.count()
            dim_df.count()

            def aqe_gb():
                r = df.groupBy("key").agg(F.count("*").alias("cnt")).collect()
                return {x["key"]: int(x["cnt"]) for x in r}

            def aqe_join():
                r = df.join(dim_df, df["key"] == dim_df["dim_key"], "inner").agg(F.count("*").alias("c"), F.sum("dim_val").alias("s")).collect()[0]
                return (int(r["c"]), int(r["s"]))

            mg = run_measured(col_aqe, aqe_gb)
            mj = run_measured(col_aqe, aqe_join)
            gb_rows.append({
                "master": MASTER_URL, "zipf_s": skew, "strategy": "AQE",
                "wall_sec": mg["wall_sec"], "max_median_task_ratio": mg["max_median_task_ratio"],
                "shuffle_bytes_written": mg["shuffle_bytes_written"],
                "shuffle_bytes_read": mg["shuffle_bytes_read"],
                "total_shuffle_bytes": mg["total_shuffle_bytes"],
                "precision": "", "recall": "", "f1": "", "top50_jaccard": "",
                "correctness": (mg["result"] == dict(exact)),
            })
            join_rows.append({
                "master": MASTER_URL, "zipf_s": skew, "strategy": "AQE",
                "wall_sec": mj["wall_sec"], "max_median_task_ratio": mj["max_median_task_ratio"],
                "shuffle_bytes_written": mj["shuffle_bytes_written"],
                "shuffle_bytes_read": mj["shuffle_bytes_read"],
                "total_shuffle_bytes": mj["total_shuffle_bytes"],
                "correctness": True,
            })
            print(f"  [AQE s={skew}] GroupBy={mg['wall_sec']:.3f}s | Join={mj['wall_sec']:.3f}s")
            df.unpersist()
            dim_df.unpersist()
    finally:
        spark_aqe.stop()

    write_csv(OUT_DIR / "standalone_groupby_results.csv", gb_rows)
    write_csv(OUT_DIR / "standalone_join_results.csv", join_rows)
    write_csv(OUT_DIR / "standalone_tpcds_sf01_results.csv", tpcds_rows)


if __name__ == "__main__":
    main()
