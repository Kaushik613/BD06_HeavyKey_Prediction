import os
import time
import csv
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

from collections import Counter
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, concat, lit, pmod, monotonically_increasing_id,
    count, sum as spark_sum
)

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
RESULTS = os.path.join(ROOT, "experiments", "results")
OUTPUTS = os.path.join(ROOT, "experiments", "outputs")

os.makedirs(RESULTS, exist_ok=True)
os.makedirs(OUTPUTS, exist_ok=True)

N_RECORDS = 150_000
N_KEYS = 5_000
N_PARTITIONS = 8
SALT_FACTOR = 8
REPEATS = 2
SKEWS = [0.5, 1.0, 1.5, 2.0]

spark = (
    SparkSession.builder
    .appName("BD06-HeavyKey-SparkBenchmark")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", str(N_PARTITIONS))
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

def generate_data(skew, seed=42):
    rng = np.random.default_rng(seed)
    ranks = np.arange(1, N_KEYS + 1, dtype=np.float64)
    probabilities = ranks ** (-skew)
    probabilities /= probabilities.sum()

    sampled = rng.choice(N_KEYS, size=N_RECORDS, p=probabilities)
    keys = [f"key_{int(k):05d}" for k in sampled]

    frequencies = Counter(keys)
    heavy_keys = set(k for k, _ in frequencies.most_common(10))

    rows = [(k,) for k in keys]
    return rows, heavy_keys, frequencies

def get_partition_loads(df, partition_col):
    partitioned = df.repartition(N_PARTITIONS, col(partition_col))
    loads = partitioned.rdd.mapPartitions(
        lambda iterator: [sum(1 for _ in iterator)]
    ).collect()
    return loads

def run_aggregation(df, group_col):
    result = df.groupBy(group_col).agg(count("*").alias("frequency"))
    total = result.agg(spark_sum("frequency")).first()[0]
    number_groups = result.count()
    return total, number_groups

all_results = []

print("\n========== SPARK HEAVY-KEY BENCHMARK ==========")
print(f"Records: {N_RECORDS:,} | Keys: {N_KEYS:,}")
print(f"Partitions: {N_PARTITIONS} | Salt factor: {SALT_FACTOR}")
print(f"Skews: {SKEWS}\n")

for skew in SKEWS:
    print(f"\n----- Skew {skew} -----")
    rows, heavy_keys, frequencies = generate_data(skew)

    base_df = spark.createDataFrame(rows, ["key"]).cache()
    base_df.count()

    # Baseline: normal key aggregation
    baseline_df = base_df.repartition(N_PARTITIONS, col("key"))
    baseline_loads = get_partition_loads(base_df, "key")

    baseline_times = []
    baseline_total = None
    baseline_groups = None

    for repeat in range(REPEATS):
        start = time.perf_counter()
        baseline_total, baseline_groups = run_aggregation(
            baseline_df, "key"
        )
        baseline_times.append(time.perf_counter() - start)

    # Salt only the top 10 known heavy keys.
    # This is an ORACLE-heavy-key benchmark, not predicted keys yet.
    indexed = base_df.withColumn(
        "_row_id", monotonically_increasing_id()
    )

    salted_df = indexed.withColumn(
        "salted_key",
        when(
            col("key").isin(list(heavy_keys)),
            concat(
                col("key"),
                lit("_salt_"),
                pmod(col("_row_id"), lit(SALT_FACTOR)).cast("string")
            )
        ).otherwise(col("key"))
    ).drop("_row_id").cache()

    salted_df.count()

    salted_partitioned = salted_df.repartition(
        N_PARTITIONS, col("salted_key")
    )
    salted_loads = get_partition_loads(salted_df, "salted_key")

    salted_times = []
    salted_total = None
    salted_groups = None

    for repeat in range(REPEATS):
        start = time.perf_counter()
        salted_total, salted_groups = run_aggregation(
            salted_partitioned, "salted_key"
        )
        salted_times.append(time.perf_counter() - start)

    # Correctness validation: salting must preserve record count.
    assert baseline_total == N_RECORDS, (
        f"Baseline count incorrect for skew {skew}"
    )
    assert salted_total == N_RECORDS, (
        f"Salted count incorrect for skew {skew}"
    )

    baseline_runtime = float(np.mean(baseline_times))
    salted_runtime = float(np.mean(salted_times))

    baseline_max_load = max(baseline_loads)
    salted_max_load = max(salted_loads)

    baseline_imbalance = (
        baseline_max_load / (N_RECORDS / N_PARTITIONS)
    )
    salted_imbalance = (
        salted_max_load / (N_RECORDS / N_PARTITIONS)
    )

    runtime_improvement = (
        (baseline_runtime - salted_runtime) / baseline_runtime * 100
        if baseline_runtime > 0 else 0
    )

    load_reduction = (
        (baseline_max_load - salted_max_load) / baseline_max_load * 100
        if baseline_max_load > 0 else 0
    )

    record = {
        "skew": skew,
        "records": N_RECORDS,
        "distinct_keys": len(frequencies),
        "heavy_keys_used": len(heavy_keys),
        "salt_factor": SALT_FACTOR,
        "partitions": N_PARTITIONS,
        "baseline_runtime_sec": baseline_runtime,
        "salted_runtime_sec": salted_runtime,
        "runtime_improvement_pct": runtime_improvement,
        "baseline_max_partition_load": baseline_max_load,
        "salted_max_partition_load": salted_max_load,
        "partition_load_reduction_pct": load_reduction,
        "baseline_imbalance_ratio": baseline_imbalance,
        "salted_imbalance_ratio": salted_imbalance,
        "baseline_groups": baseline_groups,
        "salted_groups": salted_groups,
        "baseline_total": baseline_total,
        "salted_total": salted_total,
        "correctness_pass": baseline_total == salted_total == N_RECORDS,
    }

    all_results.append(record)

    print(f"Baseline runtime: {baseline_runtime:.3f}s")
    print(f"Salted runtime:  {salted_runtime:.3f}s")
    print(f"Runtime improvement: {runtime_improvement:.2f}%")
    print(f"Baseline max partition: {baseline_max_load:,}")
    print(f"Salted max partition:  {salted_max_load:,}")
    print(f"Partition load reduction: {load_reduction:.2f}%")
    print(f"Correctness: PASS")

    salted_df.unpersist()
    base_df.unpersist()

# ============================================================
# 4. SAVE RESULTS
# ============================================================
results_df = pd.DataFrame(all_results)

csv_path = os.path.join(RESULTS, "spark_salt_benchmark.csv")
results_df.to_csv(csv_path, index=False)

summary_path = os.path.join(RESULTS, "spark_salt_summary.csv")
summary = results_df[
    [
        "skew",
        "baseline_runtime_sec",
        "salted_runtime_sec",
        "runtime_improvement_pct",
        "baseline_max_partition_load",
        "salted_max_partition_load",
        "partition_load_reduction_pct",
        "baseline_imbalance_ratio",
        "salted_imbalance_ratio",
        "correctness_pass",
    ]
]
summary.to_csv(summary_path, index=False)

# ============================================================
# 5. PLOTS
# ============================================================
def plot_metric(x, y1, y2, label1, label2, ylabel, title, filename):
    plt.figure(figsize=(9, 5))
    plt.plot(x, y1, marker="o", label=label1)
    plt.plot(x, y2, marker="o", label=label2)
    plt.xlabel("Zipf Skew")
    plt.ylabel(ylabel)
    plt.title(title)
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUTS, filename), dpi=200)
    plt.close()

plot_metric(
    results_df["skew"],
    results_df["baseline_runtime_sec"],
    results_df["salted_runtime_sec"],
    "Baseline",
    "Salted",
    "Runtime (seconds)",
    "Spark Aggregation Runtime: Baseline vs Salted",
    "spark_runtime_comparison.png",
)

plot_metric(
    results_df["skew"],
    results_df["baseline_max_partition_load"],
    results_df["salted_max_partition_load"],
    "Baseline",
    "Salted",
    "Maximum partition records",
    "Partition Load: Baseline vs Salted",
    "spark_partition_load_comparison.png",
)

plot_metric(
    results_df["skew"],
    results_df["baseline_imbalance_ratio"],
    results_df["salted_imbalance_ratio"],
    "Baseline",
    "Salted",
    "Imbalance ratio",
    "Partition Imbalance: Baseline vs Salted",
    "spark_imbalance_comparison.png",
)

plt.figure(figsize=(9, 5))
plt.plot(
    results_df["skew"],
    results_df["runtime_improvement_pct"],
    marker="o"
)
plt.axhline(0, linestyle="--")
plt.xlabel("Zipf Skew")
plt.ylabel("Runtime improvement (%)")
plt.title("Runtime Improvement from Salting")
plt.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig(os.path.join(OUTPUTS, "spark_runtime_improvement.png"), dpi=200)
plt.close()

plt.figure(figsize=(9, 5))
plt.plot(
    results_df["skew"],
    results_df["partition_load_reduction_pct"],
    marker="o"
)
plt.axhline(0, linestyle="--")
plt.xlabel("Zipf Skew")
plt.ylabel("Maximum partition load reduction (%)")
plt.title("Partition Load Reduction from Salting")
plt.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig(os.path.join(OUTPUTS, "spark_load_reduction.png"), dpi=200)
plt.close()

print("\n========== RESULTS ==========")
print(summary.to_string(index=False))
print(f"\nCSV: {csv_path}")
print(f"Plots: {OUTPUTS}")
print("\nAll Spark benchmarks completed.")

spark.stop()
