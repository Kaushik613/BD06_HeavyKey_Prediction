#!/usr/bin/env python3
"""Fair Pure-JVM Scan-Overhead Benchmark on Spark 3.5.4.

Invokes `com.bd06.spark.PureJvmScanBenchmark.runTrial` inside Spark 3.5.4
where both the baseline scan (iterating cached Spark partitions and reading
string keys) and the sketch scan (CMS + HLL + Reservoir + merge) are timed
purely inside the JVM with `System.nanoTime()` and zero Py4J overhead.

Outputs:
  experiments/final_optimization/jvm_scan_overhead_results.csv
"""
from __future__ import annotations

import csv
import statistics
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from src.python.data_gen.zipf_generator import ZipfKeyGenerator

OUT_DIR = Path(__file__).resolve().parent
CSV_PATH = OUT_DIR / "jvm_scan_overhead_results.csv"
JAR_PATH = PROJECT_ROOT / "src" / "scala" / "target" / "heavy-key-sketch-extension-1.0.0.jar"

N_RECORDS = 500_000
N_DISTINCT = 5_000
PARTITIONS = 8
SKEWS = [0.5, 1.0, 1.5, 2.0]
WARMUP = 2
TRIALS = 5
SEED = 42


def main() -> None:
    from pyspark.sql import SparkSession

    if not JAR_PATH.exists():
        raise FileNotFoundError(f"JAR not found: {JAR_PATH}")

    spark = (
        SparkSession.builder
        .appName("BD06-PureJVM-ScanOverhead")
        .master("local[*]")
        .config("spark.jars", str(JAR_PATH))
        .config("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    bench = spark._jvm.com.bd06.spark.PureJvmScanBenchmark

    rows = []
    try:
        for skew in SKEWS:
            print(f"\n--- Skew s={skew} (N={N_RECORDS:,}) ---")
            gen = ZipfKeyGenerator(num_distinct_keys=N_DISTINCT, zipf_s=skew, seed=SEED)
            keys = gen.generate(N_RECORDS)
            df = spark.createDataFrame([(k,) for k in keys], ["key"]).repartition(PARTITIONS).cache()
            df.count()

            # Warmup JIT
            for _ in range(WARMUP):
                bench.runTrial(df._jdf, "key", float(skew))

            base_ms_list = []
            sketch_ms_list = []
            ovhd_list = []
            pred_cnt = 0
            est_card = 0.0
            for t in range(TRIALS):
                res = bench.runTrial(df._jdf, "key", float(skew))
                b_ms = res.baselineNanos() / 1e6
                s_ms = res.sketchNanos() / 1e6
                ov = float(res.overheadPct())
                pred_cnt = int(res.predictedHeavyCount())
                est_card = float(res.estimatedCardinality())
                base_ms_list.append(b_ms)
                sketch_ms_list.append(s_ms)
                ovhd_list.append(ov)
                print(f"  Trial {t+1}: base={b_ms:.2f}ms  sketch={s_ms:.2f}ms  overhead={ov:.2f}%")

            df.unpersist()
            rows.append({
                "skew": skew,
                "n_records": N_RECORDS,
                "baseline_mean_ms": round(statistics.mean(base_ms_list), 2),
                "baseline_median_ms": round(statistics.median(base_ms_list), 2),
                "sketch_mean_ms": round(statistics.mean(sketch_ms_list), 2),
                "sketch_median_ms": round(statistics.median(sketch_ms_list), 2),
                "overhead_mean_pct": round(statistics.mean(ovhd_list), 2),
                "overhead_median_pct": round(statistics.median(ovhd_list), 2),
                "predicted_heavy_keys": pred_cnt,
                "estimated_cardinality": round(est_card, 1),
            })
    finally:
        spark.stop()

    with open(CSV_PATH, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print(f"\n✓ Saved: {CSV_PATH}")


if __name__ == "__main__":
    main()
