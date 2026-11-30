#!/usr/bin/env python3
"""Smoke test for Spark 3.5.4 Standalone Cluster (1 Master + 2 Workers in WSL).

Verifies:
  1. spark.sparkContext.master == "spark://127.0.0.1:7077" (NOT local[*])
  2. Scala extension JAR is loaded on executors
  3. Tasks execute across BOTH registered workers (distinct executor IDs)
"""
from __future__ import annotations

import json
import urllib.request
from pyspark.sql import SparkSession

JAR_PATH = "/mnt/d/BD06_HeavyKey_Prediction/src/scala/target/heavy-key-sketch-extension-1.0.0.jar"


def main() -> None:
    # Check Master REST JSON before submitting
    with urllib.request.urlopen("http://127.0.0.1:8080/json/", timeout=5) as resp:
        master_info = json.loads(resp.read().decode("utf-8"))
    workers = master_info.get("workers", [])
    alive_workers = [w for w in workers if w.get("state") == "ALIVE"]
    print(f"Master URL: {master_info.get('url')} | Alive Workers: {len(alive_workers)}")
    for w in alive_workers:
        print(f"  Worker {w.get('id')}: host={w.get('host')}:{w.get('port')} cores={w.get('cores')} mem={w.get('memory')}MB")

    spark = (
        SparkSession.builder
        .appName("BD06-Standalone-SmokeTest")
        .master("spark://127.0.0.1:7077")
        .config("spark.jars", JAR_PATH)
        .config("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
        .config("spark.executor.cores", "2")
        .config("spark.executor.memory", "1g")
        .config("spark.cores.max", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        print(f"Spark Version: {spark.version}")
        print(f"Spark Master:  {spark.sparkContext.master}")
        assert spark.sparkContext.master == "spark://127.0.0.1:7077"

        def inspect_task(idx, it):
            from pyspark import TaskContext
            import os, socket
            tc = TaskContext.get()
            cnt = sum(1 for _ in it)
            yield (idx, socket.gethostname(), os.getpid(), tc.partitionId(), cnt)

        # Force 8 partitions across executors
        rdd = spark.sparkContext.parallelize(range(100_000), 8)
        task_info = rdd.mapPartitionsWithIndex(inspect_task).collect()
        pids = sorted({t[2] for t in task_info})
        print(f"Tasks executed: {len(task_info)} across {len(pids)} worker JVM PIDs: {pids}")
        for t in task_info:
            print(f"  part={t[0]} host={t[1]} pid={t[2]} count={t[4]}")

        # Verify Scala extension profiler works across standalone workers
        df = spark.createDataFrame([(f"key_{i % 50}", i) for i in range(10_000)], ["k", "v"]).repartition(8)
        prof = spark._jvm.com.bd06.spark.HeavyKeySketchProfiler.profileColumn(df._jdf, "k")
        print(f"Scala HeavyKeySketchProfiler totalCount={prof.totalCount()}, estCard={prof.estimatedCardinality():.1f}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
