import os
import time
import argparse
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, rand, when, lit, concat, pmod, hash as spark_hash
)

def make_data(n_records, n_keys, skew, seed):
    rng = np.random.default_rng(seed)
    ranks = np.arange(1, n_keys + 1, dtype=np.float64)
    probabilities = ranks ** (-skew)
    probabilities /= probabilities.sum()
    sampled = rng.choice(n_keys, size=n_records, p=probabilities)
    return [(f"key_{int(x)}",) for x in sampled]

def partition_loads(df, key_col, n_partitions):
    loads = (
        df.withColumn(
            "_partition",
            pmod(spark_hash(col(key_col)), lit(n_partitions))
        )
        .groupBy("_partition")
        .agg(count("*").alias("load"))
        .collect()
    )
    values = [int(row["load"]) for row in loads]
    values += [0] * max(0, n_partitions - len(values))
    mean_load = sum(values) / n_partitions if n_partitions else 0
    max_load = max(values) if values else 0
    return max_load, mean_load, (max_load / mean_load if mean_load else 0)

def run_benchmark(n_records, n_keys, skews, repeats, salt_factor, partitions):
    spark = (
        SparkSession.builder
        .appName("BD06-HeavyKey-Spark-Benchmark")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    results = []
    print("Spark:", spark.version)
    print("Records:", n_records, "Keys:", n_keys)
    print("Partitions:", partitions, "Salt factor:", salt_factor)

    for skew in skews:
        print(f"\n===== SKEW {skew} =====")
        raw = make_data(n_records, n_keys, skew, seed=1234 + int(skew * 100))
        df = spark.createDataFrame(raw, ["key"]).cache()
        df.count()  # Materialize/cache input before timing

        # Heavy keys: top 10 from the actual generated data.
        top_rows = (
            df.groupBy("key").count()
            .orderBy(col("count").desc())
            .limit(10)
            .collect()
        )
        heavy_keys = [r["key"] for r in top_rows]
        heavy_set = set(heavy_keys)

        # Baseline: standard groupBy
        base_times = []
        baseline_result = None
        for rep in range(repeats):
            start = time.perf_counter()
            baseline_result = df.groupBy("key").count().cache()
            baseline_result.count()
            elapsed = time.perf_counter() - start
            base_times.append(elapsed)
            baseline_result.unpersist()
            print(f"Baseline run {rep + 1}: {elapsed:.3f}s")

        baseline_avg = float(np.mean(base_times))

        # Salt only top 10 keys. Randomized salt distributes each heavy key.
        salted_df = df.withColumn(
            "salt",
            when(
                col("key").isin(heavy_keys),
                (rand(seed=777) * salt_factor).cast("int")
            ).otherwise(lit(0))
        ).withColumn(
            "salted_key", concat(col("key"), lit("_salt_"), col("salt"))
        ).cache()
        salted_df.count()

        salt_times = []
        for rep in range(repeats):
            start = time.perf_counter()

            partial = salted_df.groupBy("key", "salt").count()
            salted_result = partial.groupBy("key").agg(
                # Merge counts after salting
                __import__("pyspark").sql.functions.sum("count").alias("count")
            ).cache()

            salted_result.count()
            elapsed = time.perf_counter() - start
            salt_times.append(elapsed)
            salted_result.unpersist()
            print(f"Salted run {rep + 1}: {elapsed:.3f}s")

        salted_avg = float(np.mean(salt_times))

        # Partition skew estimation using hash-based partition assignment.
        base_max, base_mean, base_ratio = partition_loads(
            df, "key", partitions
        )

        salted_partition_df = salted_df.withColumn(
            "_partition",
            pmod(spark_hash(col("salted_key")), lit(partitions))
        )
        salted_load_rows = (
            salted_partition_df.groupBy("_partition")
            .count()
            .collect()
        )
        salted_loads = [int(x["count"]) for x in salted_load_rows]
        salted_loads += [0] * max(0, partitions - len(salted_loads))
        salt_max = max(salted_loads) if salted_loads else 0
        salt_mean = sum(salted_loads) / partitions
        salt_ratio = salt_max / salt_mean if salt_mean else 0

        # Verify baseline and salted aggregation give identical results.
        baseline_counts = {
            row["key"]: row["count"]
            for row in df.groupBy("key").count().collect()
        }
        salted_counts = {
            row["key"]: row["count"]
            for row in salted_df.groupBy("key", "salt").count()
            .groupBy("key").agg(
                __import__("pyspark").sql.functions.sum("count").alias("count")
            ).collect()
        }
        correct = baseline_counts == salted_counts

        speedup = baseline_avg / salted_avg if salted_avg else 0

        result = {
            "skew": skew,
            "records": n_records,
            "distinct_keys": len(baseline_counts),
            "heavy_keys": len(heavy_set),
            "salt_factor": salt_factor,
            "baseline_time_sec": baseline_avg,
            "salted_time_sec": salted_avg,
            "speedup": speedup,
            "baseline_max_partition_load": base_max,
            "salted_max_partition_load": salt_max,
            "baseline_partition_skew_ratio": base_ratio,
            "salted_partition_skew_ratio": salt_ratio,
            "partition_skew_reduction_pct": (
                (base_ratio - salt_ratio) / base_ratio * 100
                if base_ratio else 0
            ),
            "correctness": correct,
        }
        results.append(result)

        print("Baseline average:", round(baseline_avg, 3), "seconds")
        print("Salted average:", round(salted_avg, 3), "seconds")
        print("Speedup:", round(speedup, 3), "x")
        print("Baseline partition skew:", round(base_ratio, 3))
        print("Salted partition skew:", round(salt_ratio, 3))
        print("Correctness:", correct)

        salted_df.unpersist()
        df.unpersist()

    spark.stop()
    return pd.DataFrame(results)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--records", type=int, default=200000)
    parser.add_argument("--keys", type=int, default=5000)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--salt-factor", type=int, default=8)
    parser.add_argument("--partitions", type=int, default=8)
    args = parser.parse_args()

    skews = [0.5, 1.0, 1.5, 2.0]

    os.makedirs("experiments/results", exist_ok=True)
    os.makedirs("experiments/outputs", exist_ok=True)

    results = run_benchmark(
        args.records,
        args.keys,
        skews,
        args.repeats,
        args.salt_factor,
        args.partitions,
    )

    csv_path = "experiments/results/spark_heavy_key_results.csv"
    results.to_csv(csv_path, index=False)

    print("\n===== FINAL RESULTS =====")
    print(results.to_string(index=False))
    print("\nSaved:", csv_path)

    # Graph 1: Execution time
    plt.figure()
    plt.plot(results["skew"], results["baseline_time_sec"], marker="o",
             label="Baseline")
    plt.plot(results["skew"], results["salted_time_sec"], marker="o",
             label="Salted")
    plt.xlabel("Skew parameter")
    plt.ylabel("Execution time (seconds)")
    plt.title("Spark Aggregation Runtime vs Skew")
    plt.legend()
    plt.grid(True)
    plt.savefig("experiments/outputs/spark_runtime_vs_skew.png",
                dpi=200, bbox_inches="tight")
    plt.close()

    # Graph 2: Speedup
    plt.figure()
    plt.plot(results["skew"], results["speedup"], marker="o")
    plt.axhline(1.0, linestyle="--")
    plt.xlabel("Skew parameter")
    plt.ylabel("Speedup (baseline / salted)")
    plt.title("Salting Speedup vs Skew")
    plt.grid(True)
    plt.savefig("experiments/outputs/spark_speedup_vs_skew.png",
                dpi=200, bbox_inches="tight")
    plt.close()

    # Graph 3: Partition skew
    plt.figure()
    plt.plot(results["skew"], results["baseline_partition_skew_ratio"],
             marker="o", label="Baseline")
    plt.plot(results["skew"], results["salted_partition_skew_ratio"],
             marker="o", label="Salted")
    plt.xlabel("Skew parameter")
    plt.ylabel("Maximum / average partition load")
    plt.title("Partition Load Imbalance vs Skew")
    plt.legend()
    plt.grid(True)
    plt.savefig("experiments/outputs/spark_partition_skew.png",
                dpi=200, bbox_inches="tight")
    plt.close()

    print("\nGraphs saved to experiments/outputs/")
    print("All correctness checks passed:", bool(results["correctness"].all()))

if __name__ == "__main__":
    main()
