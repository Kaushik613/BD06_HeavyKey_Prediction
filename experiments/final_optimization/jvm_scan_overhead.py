#!/usr/bin/env python3
"""Fair Pure-JVM Scan-Overhead Benchmark on Spark 3.5.4 (Fused + Strided + Parquet).

Tests the optimized Scala sketches (flat 1-D CMS, single MurmurHash3.stringHash
fused across CMS + HLL, Algorithm-L Reservoir) across:
  1. Cached RDD scan (stride = 1 full stream, and stride = 2, 4, 8)
  2. Realistic Parquet FileScan stage (stride = 1 full stream, and stride = 4)

Outputs:
  experiments/final_optimization/jvm_scan_overhead_v2_results.csv
"""
from __future__ import annotations

import csv
import shutil
import statistics
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from src.python.data_gen.zipf_generator import ZipfKeyGenerator

OUT_DIR = Path(__file__).resolve().parent
CSV_PATH = OUT_DIR / "jvm_scan_overhead_v2_results.csv"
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

    spark = (
        SparkSession.builder
        .appName("BD06-PureJVM-ScanOverhead-V2")
        .master("local[*]")
        .config("spark.jars", str(JAR_PATH))
        .config("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    bench = spark._jvm.com.bd06.spark.PureJvmScanBenchmark
    jspark = spark._jsparkSession

    rows = []
    tmpdir = Path(tempfile.mkdtemp(prefix="bd06_parquet_"))
    try:
        for skew in SKEWS:
            print(f"\n=== Skew s={skew} (N={N_RECORDS:,}) ===")
            gen = ZipfKeyGenerator(num_distinct_keys=N_DISTINCT, zipf_s=skew, seed=SEED)
            keys = gen.generate(N_RECORDS)
            df = spark.createDataFrame([(k, i % 100) for i, k in enumerate(keys)], ["key", "val"]).repartition(PARTITIONS)

            # Write Parquet for realistic FileScan benchmark
            pq_path = str(tmpdir / f"data_s{skew}.parquet")
            df.write.mode("overwrite").parquet(pq_path)

            cached_df = df.select("key").cache()
            cached_df.count()

            # 1. Cached RDD scans (stride = 1, 2, 4, 8)
            for stride in [1, 2, 4, 8]:
                for _ in range(WARMUP):
                    bench.runTrial(cached_df._jdf, "key", float(skew), int(stride))
                b_ms, s_ms, ovs = [], [], []
                pred_cnt, est_card, mem_b = 0, 0.0, 0
                for _ in range(TRIALS):
                    res = bench.runTrial(cached_df._jdf, "key", float(skew), int(stride))
                    b_ms.append(res.baselineNanos() / 1e6)
                    s_ms.append(res.sketchNanos() / 1e6)
                    ovs.append(float(res.overheadPct()))
                    pred_cnt = int(res.predictedHeavyCount())
                    est_card = float(res.estimatedCardinality())
                    mem_b = int(res.sketchMemoryBytes())
                med_ov = round(statistics.median(ovs), 2)
                mean_ov = round(statistics.mean(ovs), 2)
                print(f"  [cached_rdd stride={stride}] base_med={statistics.median(b_ms):.2f}ms  sketch_med={statistics.median(s_ms):.2f}ms  ov_med={med_ov}%  ov_mean={mean_ov}%")
                rows.append({
                    "mode": "cached_rdd", "skew": skew, "stride": stride, "n_records": N_RECORDS,
                    "baseline_mean_ms": round(statistics.mean(b_ms), 2),
                    "baseline_median_ms": round(statistics.median(b_ms), 2),
                    "sketch_mean_ms": round(statistics.mean(s_ms), 2),
                    "sketch_median_ms": round(statistics.median(s_ms), 2),
                    "overhead_mean_pct": mean_ov,
                    "overhead_median_pct": med_ov,
                    "predicted_heavy_keys": pred_cnt,
                    "estimated_cardinality": round(est_card, 1),
                    "sketch_memory_bytes": mem_b,
                })
            cached_df.unpersist()

            # 2. Parquet FileScan (stride = 1, 4)
            for stride in [1, 4]:
                for _ in range(WARMUP):
                    bench.runParquetTrial(jspark, pq_path, "key", float(skew), int(stride))
                b_ms, s_ms, ovs = [], [], []
                pred_cnt, est_card, mem_b = 0, 0.0, 0
                for _ in range(TRIALS):
                    res = bench.runParquetTrial(jspark, pq_path, "key", float(skew), int(stride))
                    b_ms.append(res.baselineNanos() / 1e6)
                    s_ms.append(res.sketchNanos() / 1e6)
                    ovs.append(float(res.overheadPct()))
                    pred_cnt = int(res.predictedHeavyCount())
                    est_card = float(res.estimatedCardinality())
                    mem_b = int(res.sketchMemoryBytes())
                med_ov = round(statistics.median(ovs), 2)
                mean_ov = round(statistics.mean(ovs), 2)
                print(f"  [parquet_scan stride={stride}] base_med={statistics.median(b_ms):.2f}ms  sketch_med={statistics.median(s_ms):.2f}ms  ov_med={med_ov}%  ov_mean={mean_ov}%")
                rows.append({
                    "mode": "parquet_scan", "skew": skew, "stride": stride, "n_records": N_RECORDS,
                    "baseline_mean_ms": round(statistics.mean(b_ms), 2),
                    "baseline_median_ms": round(statistics.median(b_ms), 2),
                    "sketch_mean_ms": round(statistics.mean(s_ms), 2),
                    "sketch_median_ms": round(statistics.median(s_ms), 2),
                    "overhead_mean_pct": mean_ov,
                    "overhead_median_pct": med_ov,
                    "predicted_heavy_keys": pred_cnt,
                    "estimated_cardinality": round(est_card, 1),
                    "sketch_memory_bytes": mem_b,
                })
    finally:
        spark.stop()
        shutil.rmtree(tmpdir, ignore_errors=True)

    with open(CSV_PATH, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print(f"\n✓ Saved: {CSV_PATH}")


if __name__ == "__main__":
    main()
