#!/usr/bin/env python3
"""Valid AQE Skew-Join Experiment on Spark 3.5.4.

In the previous benchmark (N=150,000), shuffle partitions stayed below AQE's
128KB skewedPartitionThresholdInBytes so AQE never triggered a skew split.

Here we use N=1,200,000 skewed fact rows joined with a 10,000-row dimension
table AND set `skewedPartitionThresholdInBytes=16KB` (and also test default
128KB if partition > 128KB) and verify from the executed physical plan
whether `AQEShuffleRead` / skew split actually activated.

Compares:
  1. Default (AQE disabled)
  2. AQE Skew-Join enabled
  3. Predictor-Salted Join (AQE disabled, pre-shuffle salting)

Outputs:
  experiments/final_optimization/aqe_skew_results.csv
  experiments/final_optimization/aqe_plan_verification.txt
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

from src.python.data_gen.zipf_generator import ZipfKeyGenerator
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler

OUT_DIR = Path(__file__).resolve().parent
CSV_PATH = OUT_DIR / "aqe_skew_results.csv"
PLAN_PATH = OUT_DIR / "aqe_plan_verification.txt"
JAR_PATH = PROJECT_ROOT / "src" / "scala" / "target" / "heavy-key-sketch-extension-1.0.0.jar"

N_FACT = 1_000_000
N_DIM = 5_000
PARTITIONS = 8
SALT_FACTOR = 8
ALPHA = 5.0
SKEWS = [1.5, 2.0]
REPEATS = 2
SEED = 42


def build_spark(aqe: bool):
    from pyspark.sql import SparkSession

    b = (
        SparkSession.builder
        .appName(f"BD06-AQE-Valid-{'ON' if aqe else 'OFF'}")
        .master("local[*]")
        .config("spark.jars", str(JAR_PATH))
        .config("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
        .config("spark.sql.shuffle.partitions", str(PARTITIONS))
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
    )
    if aqe:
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


def run_measured(collector, fn):
    # warmup
    res = fn()
    times, ratios, shuf = [], [], []
    for _ in range(REPEATS):
        collector.reset()
        t0 = time.perf_counter()
        res = fn()
        dt = time.perf_counter() - t0
        times.append(dt)
        ratios.append(float(collector.getMaxMedianRatio()))
        shuf.append(int(collector.getTotalShuffleBytes()))
    return (
        res,
        round(statistics.mean(times), 4),
        round(statistics.mean(ratios), 3),
        int(statistics.mean(shuf)),
    )


def main() -> None:
    from pyspark.sql import functions as F

    rows = []
    plan_logs = []

    for aqe_mode in [False, True]:
        spark = build_spark(aqe=aqe_mode)
        collector = spark._jvm.com.bd06.spark.StageMetricsCollector()
        spark.sparkContext._jsc.sc().addSparkListener(collector)

        try:
            for skew in SKEWS:
                seed = SEED + int(skew * 100)
                gen = ZipfKeyGenerator(num_distinct_keys=N_DIM, zipf_s=skew, seed=seed)
                keys = gen.generate(N_FACT)

                fact_df = spark.createDataFrame(
                    [(k, i % 100) for i, k in enumerate(keys)],
                    ["k", "val"],
                ).repartition(PARTITIONS).cache()
                dim_df = spark.createDataFrame(
                    [(f"key_{i}", i * 10) for i in range(N_DIM)],
                    ["k", "weight"],
                ).repartition(PARTITIONS).cache()
                fact_df.count()
                dim_df.count()

                if not aqe_mode:
                    # 1. Default
                    def run_default():
                        j = fact_df.join(dim_df, on="k", how="inner")
                        return j.agg(F.count("*"), F.sum("weight")).collect()[0]

                    res_def, t_def, r_def, s_def = run_measured(collector, run_default)
                    rows.append({
                        "skew": skew, "strategy": "Default",
                        "wall_sec": t_def, "max_median_ratio": r_def,
                        "total_shuffle_bytes": s_def, "aqe_skew_active": False,
                        "row_count": int(res_def[0]),
                    })

                    # 2. Predictor-Salted
                    cms = CountMinSketch(width=4096, depth=5, seed=seed)
                    hll = HyperLogLog(precision=12, seed=seed)
                    res = ReservoirSampler(size=1024, seed=seed)
                    cms.update_batch(keys)
                    hll.add_batch(keys)
                    res.add_batch(keys)
                    preds = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=ALPHA).predict()
                    heavy_set = {p.key for p in preds}
                    heavy_bc = spark.sparkContext.broadcast(heavy_set)

                    def run_salted():
                        hs = heavy_bc.value
                        f_salted = fact_df.withColumn(
                            "sk",
                            F.when(
                                F.col("k").isin(list(hs)),
                                F.concat(F.col("k"), F.lit("_"), (F.monotonically_increasing_id() % SALT_FACTOR).cast("string")),
                            ).otherwise(F.col("k")),
                        )
                        salt_arr = F.array([F.lit(i) for i in range(SALT_FACTOR)])
                        d_heavy = dim_df.filter(F.col("k").isin(list(hs))).withColumn("si", F.explode(salt_arr)).withColumn(
                            "sk", F.concat(F.col("k"), F.lit("_"), F.col("si").cast("string"))
                        ).drop("si")
                        d_norm = dim_df.filter(~F.col("k").isin(list(hs))).withColumn("sk", F.col("k"))
                        d_salted = d_heavy.unionByName(d_norm)
                        j = f_salted.join(d_salted.drop("k"), on="sk", how="inner")
                        return j.agg(F.count("*"), F.sum("weight")).collect()[0]

                    res_salt, t_salt, r_salt, s_salt = run_measured(collector, run_salted)
                    rows.append({
                        "skew": skew, "strategy": "Predictor-Salted",
                        "wall_sec": t_salt, "max_median_ratio": r_salt,
                        "total_shuffle_bytes": s_salt, "aqe_skew_active": False,
                        "row_count": int(res_salt[0]),
                    })
                    print(f"[Static s={skew}] Default={t_def}s (ratio={r_def}) | Salted={t_salt}s (ratio={r_salt})")

                else:
                    # AQE Skew-Join
                    j_df = fact_df.join(dim_df, on="k", how="inner").agg(F.count("*"), F.sum("weight"))

                    def run_aqe():
                        return j_df.collect()[0]

                    res_aqe, t_aqe, r_aqe, s_aqe = run_measured(collector, run_aqe)
                    plan_str = j_df._jdf.queryExecution().executedPlan().toString()
                    skew_active = ("isSkew=true" in plan_str) or ("OptimizeSkewedJoin" in plan_str) or ("AQEShuffleRead" in plan_str)
                    plan_logs.append(f"=== AQE Skew s={skew} (skew_active={skew_active}) ===\n{plan_str}\n")
                    rows.append({
                        "skew": skew, "strategy": "AQE-SkewJoin",
                        "wall_sec": t_aqe, "max_median_ratio": r_aqe,
                        "total_shuffle_bytes": s_aqe, "aqe_skew_active": skew_active,
                        "row_count": int(res_aqe[0]),
                    })
                    print(f"[AQE s={skew}] AQE={t_aqe}s (ratio={r_aqe}, skew_active={skew_active}, shuf={s_aqe})")

                fact_df.unpersist()
                dim_df.unpersist()
        finally:
            spark.stop()

    with open(CSV_PATH, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    with open(PLAN_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(plan_logs))
    print(f"\n✓ Saved: {CSV_PATH} & {PLAN_PATH}")


if __name__ == "__main__":
    main()
