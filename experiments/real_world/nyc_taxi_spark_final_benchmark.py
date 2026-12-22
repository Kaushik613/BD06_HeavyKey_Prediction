#!/usr/bin/env python3
"""Final Apache Spark 3.5.4 Standalone Benchmark on NYC Yellow Taxi (Oct 2026).

Addresses all methodology items from `reports/NYC_TAXI_SPARK_FINAL_AUDIT.md`:
  - Uses updated `StageMetricsCollector` with per-stage task-duration tracking
    (no cross-stage pooling distortion) plus executor task distribution.
  - 1 warm-up + 7 timed repetitions per (key_column, workload, strategy).
  - `spark.cores.max=8` with `spark.executor.cores=4`, `spark.executor.memory=1g`
    across 2 workers (4 cores, 1536m each) -> 8 active cores (1 wave of 8 tasks).
  - Spark event logging enabled (`spark.eventLog.enabled=true`).
  - Captures live Spark cluster state (Master REST JSON, active executors,
    `CoarseGrainedExecutorBackend` PIDs via `jps`, Spark application ID).
  - Reports mean, sample std (ddof=1), median, Q25, Q75, IQR, min, max, CV,
    per-stage task distributions, primary shuffle-reduction stage metrics,
    map/scan stage metrics, one-way shuffle write/read bytes, and exact
    unrounded percentage deltas.
  - Retains pooled `max/median` separately for transparent comparison with the
    earlier 3-repeat benchmark.
  - Preserves Spark 3.5.4, AQE=false, autoBroadcastJoinThreshold=-1,
    shuffle.partitions=8, and observation-only predictions from
    `results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json`.

NO evaluation ground truth is used to choose salted keys or salt factors.
Outputs are written strictly under `results/real_world/nyc_taxi_spark_final/`
(earlier 3-repeat results under `results/real_world/nyc_taxi_spark/` are untouched).
"""
from __future__ import annotations

import csv
import json
import math
import os
import platform
import statistics
import subprocess
import sys
import time
import urllib.request
from collections import Counter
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
MASTER_UI_JSON = os.environ.get("SPARK_MASTER_UI_JSON", "http://127.0.0.1:8080/json/")
JAR_PATH = str(PROJECT_ROOT / "src/scala/target/heavy-key-sketch-extension-1.0.0.jar")
PARQUET_PATH = str(PROJECT_ROOT / "data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet")
ZONES_PATH = str(PROJECT_ROOT / "data/real_world/nyc_taxi/taxi_zone_lookup.csv")
PRED_JSON_PATH = PROJECT_ROOT / "results/real_world/nyc_taxi_hash_det/sketch_prediction_results.json"
OUT_DIR = PROJECT_ROOT / "results/real_world/nyc_taxi_spark_final"
EVENT_LOG_DIR = OUT_DIR / "event_logs"

NUM_PARTITIONS = 8
FIXED_SALT_FACTOR = 8
WARMUP_RUNS = 1
REPEATS = 7
EXECUTOR_CORES = 4
EXECUTOR_MEMORY = "1g"
CORES_MAX = 8
DRIVER_MEMORY = "2g"


def percentile(values: list[float], p: float) -> float:
    """Linear-interpolated percentile matching StageMetricsCollector.scala."""
    if not values:
        return 0.0
    s = sorted(values)
    if len(s) == 1:
        return float(s[0])
    pos = p * (len(s) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return float(s[lo])
    return float(s[lo]) + (pos - lo) * (float(s[hi]) - float(s[lo]))


def pct_delta(new_val: float, base_val: float) -> float | None:
    """Return unrounded percentage change ((new - base) / base) * 100."""
    if base_val == 0:
        return None
    return ((new_val - base_val) / base_val) * 100.0


def drain_listener_bus(spark, timeout_ms: int = 5000) -> bool:
    """Wait for Spark LiveListenerBus to deliver all pending task/stage events."""
    try:
        return bool(spark.sparkContext._jsc.sc().listenerBus().waitUntilEmpty(timeout_ms))
    except Exception:
        time.sleep(0.1)
        return False


def capture_live_cluster_snapshot(spark, label: str) -> dict[str, Any]:
    """Capture actual running Spark cluster state without fabricating values."""
    sc = spark.sparkContext
    jvm_sc = sc._jsc.sc()
    app_id = sc.applicationId
    default_par = sc.defaultParallelism

    exec_mem_map: dict[str, dict[str, int]] = {}
    try:
        jmap = jvm_sc.getExecutorMemoryStatus()
        it = jmap.iterator()
        while it.hasNext():
            entry = it.next()
            host_port = str(entry._1())
            pair = entry._2()
            exec_mem_map[host_port] = {
                "max_bytes": int(pair._1()),
                "remaining_bytes": int(pair._2()),
            }
    except Exception as exc:
        exec_mem_map["error"] = {"message": str(exc)}  # type: ignore[dict-item]

    master_json: dict[str, Any] = {}
    try:
        with urllib.request.urlopen(MASTER_UI_JSON, timeout=5) as resp:
            raw_m = json.loads(resp.read().decode("utf-8"))
        master_json = {
            "url": raw_m.get("url"),
            "status": raw_m.get("status"),
            "aliveworkers": raw_m.get("aliveworkers"),
            "cores": raw_m.get("cores"),
            "coresused": raw_m.get("coresused"),
            "memory": raw_m.get("memory"),
            "memoryused": raw_m.get("memoryused"),
            "workers": [
                {
                    "id": w.get("id"),
                    "host": w.get("host"),
                    "port": w.get("port"),
                    "cores": w.get("cores"),
                    "coresused": w.get("coresused"),
                    "memory": w.get("memory"),
                    "memoryused": w.get("memoryused"),
                    "state": w.get("state"),
                }
                for w in raw_m.get("workers", [])
            ],
            "activeapps": [
                {
                    "id": a.get("id"),
                    "name": a.get("name"),
                    "cores": a.get("cores"),
                    "memoryperexecutor": a.get("memoryperexecutor"),
                    "state": a.get("state"),
                }
                for a in raw_m.get("activeapps", [])
            ],
        }
    except Exception as exc:
        master_json = {"error": str(exc)}

    jps_out = ""
    try:
        proc = subprocess.run(["jps", "-l"], capture_output=True, text=True, timeout=5)
        jps_out = proc.stdout.strip()
    except Exception as exc:
        jps_out = f"jps_error: {exc}"

    return {
        "label": label,
        "application_id": app_id,
        "default_parallelism": default_par,
        "executor_memory_status": exec_mem_map,
        "master_rest": master_json,
        "jps": jps_out,
    }


def build_spark_session():
    from pyspark.sql import SparkSession

    EVENT_LOG_DIR.mkdir(parents=True, exist_ok=True)
    event_log_uri = EVENT_LOG_DIR.resolve().as_uri()

    spark = (
        SparkSession.builder
        .appName("BD06-NYCTaxi-Spark354-FinalBenchmark")
        .master(MASTER_URL)
        .config("spark.jars", JAR_PATH)
        .config("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
        .config("spark.sql.shuffle.partitions", str(NUM_PARTITIONS))
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.executor.cores", str(EXECUTOR_CORES))
        .config("spark.executor.memory", EXECUTOR_MEMORY)
        .config("spark.cores.max", str(CORES_MAX))
        .config("spark.driver.memory", DRIVER_MEMORY)
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", event_log_uri)
        .config("spark.eventLog.compress", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def select_map_stage(stages: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Select the heaviest non-shuffle-reading map/scan stage (shuffleBytesRead == 0)."""
    maps = [s for s in stages if int(s["shuffleBytesRead"]) == 0 and int(s["recordedTasks"]) > 0]
    if not maps:
        return None
    return max(maps, key=lambda s: (int(s["totalTaskMs"]), int(s["shuffleBytesWritten"]), int(s["stageId"])))


def select_stage_by_id(stages: list[dict[str, Any]], stage_id: int) -> dict[str, Any] | None:
    for s in stages:
        if int(s["stageId"]) == stage_id:
            return s
    return None


def measure_strategy(
    spark,
    collector,
    fn,
    key_col: str,
    workload: str,
    strategy: str,
    repeats: int = REPEATS,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    """Run warm-up + `repeats` timed executions collecting per-stage Spark TaskMetrics."""
    # Warm-up (excluded from timed statistics)
    for _ in range(WARMUP_RUNS):
        fn()
    drain_listener_bus(spark)

    times: list[float] = []
    sw_list: list[int] = []
    sr_list: list[int] = []
    task_counts: list[int] = []
    stage_counts: list[int] = []
    pooled_ratios: list[float] = []
    pooled_max_ms: list[int] = []
    pooled_med_ms: list[float] = []

    prim_ratios: list[float] = []
    prim_max_ms: list[int] = []
    prim_med_ms: list[float] = []
    prim_p25_ms: list[float] = []
    prim_p75_ms: list[float] = []
    prim_tasks: list[int] = []
    prim_sw: list[int] = []
    prim_sr: list[int] = []

    map_ratios: list[float] = []
    map_max_ms: list[int] = []
    map_med_ms: list[float] = []
    map_tasks: list[int] = []
    map_sw: list[int] = []

    exec_task_totals: Counter[str] = Counter()
    exec_run_ms_totals: Counter[str] = Counter()
    exec_hosts: dict[str, str] = {}

    rep_rows: list[dict[str, Any]] = []
    stage_rows: list[dict[str, Any]] = []
    last_res = None

    for rep_idx in range(1, repeats + 1):
        drain_listener_bus(spark)
        collector.reset()
        t0 = time.perf_counter()
        last_res = fn()
        elapsed = time.perf_counter() - t0
        drained = drain_listener_bus(spark)

        stages = json.loads(str(collector.getStagesJson()))
        executors = json.loads(str(collector.getExecutorsJson()))
        prim_id = int(collector.getPrimaryShuffleStageId())
        prim = select_stage_by_id(stages, prim_id)
        map_s = select_map_stage(stages)

        # Verify stage sum matches global collector accumulators (sanity check)
        stage_sw_sum = sum(int(s["shuffleBytesWritten"]) for s in stages)
        stage_sr_sum = sum(int(s["shuffleBytesRead"]) for s in stages)
        global_sw = int(collector.getShuffleBytesWritten())
        global_sr = int(collector.getShuffleBytesRead())
        global_tasks = int(collector.getTaskCount())
        stage_tasks_sum = sum(int(s["recordedTasks"]) for s in stages)
        if stage_sw_sum != global_sw or stage_sr_sum != global_sr or stage_tasks_sum != global_tasks:
            raise RuntimeError(
                f"Collector mismatch on {key_col}/{workload}/{strategy} rep={rep_idx}: "
                f"stage_sw={stage_sw_sum} vs global_sw={global_sw}, "
                f"stage_sr={stage_sr_sum} vs global_sr={global_sr}, "
                f"stage_tasks={stage_tasks_sum} vs global_tasks={global_tasks}"
            )

        pooled_r = float(collector.getMaxMedianRatio())
        pooled_mx = int(collector.getMaxTaskTimeMs())
        pooled_md = float(collector.getMedianTaskTimeMs())

        times.append(elapsed)
        sw_list.append(global_sw)
        sr_list.append(global_sr)
        task_counts.append(global_tasks)
        stage_counts.append(len(stages))
        pooled_ratios.append(pooled_r)
        pooled_max_ms.append(pooled_mx)
        pooled_med_ms.append(pooled_md)

        if prim is not None:
            prim_ratios.append(float(prim["maxMedianRatio"]))
            prim_max_ms.append(int(prim["maxTaskMs"]))
            prim_med_ms.append(float(prim["medianTaskMs"]))
            prim_p25_ms.append(float(prim["p25TaskMs"]))
            prim_p75_ms.append(float(prim["p75TaskMs"]))
            prim_tasks.append(int(prim["recordedTasks"]))
            prim_sw.append(int(prim["shuffleBytesWritten"]))
            prim_sr.append(int(prim["shuffleBytesRead"]))

        if map_s is not None:
            map_ratios.append(float(map_s["maxMedianRatio"]))
            map_max_ms.append(int(map_s["maxTaskMs"]))
            map_med_ms.append(float(map_s["medianTaskMs"]))
            map_tasks.append(int(map_s["recordedTasks"]))
            map_sw.append(int(map_s["shuffleBytesWritten"]))

        for ex in executors:
            eid = str(ex["executorId"])
            exec_hosts[eid] = str(ex["host"])
            exec_task_totals[eid] += int(ex["taskCount"])
            exec_run_ms_totals[eid] += int(ex["totalExecutorRunTimeMs"])

        # Per-stage rows (sorted by stageId)
        for rank_idx, s in enumerate(stages):
            sid = int(s["stageId"])
            stage_rows.append({
                "key_column": key_col,
                "workload": workload,
                "strategy": strategy,
                "repetition": rep_idx,
                "stage_order_in_rep": rank_idx,
                "stage_id": sid,
                "is_primary_shuffle_stage": sid == prim_id,
                "is_heaviest_map_stage": (map_s is not None and sid == int(map_s["stageId"])),
                "stage_name": s["name"],
                "declared_num_tasks": int(s["declaredNumTasks"]),
                "recorded_tasks": int(s["recordedTasks"]),
                "min_task_ms": int(s["minTaskMs"]),
                "p25_task_ms": round(float(s["p25TaskMs"]), 3),
                "median_task_ms": round(float(s["medianTaskMs"]), 3),
                "p75_task_ms": round(float(s["p75TaskMs"]), 3),
                "max_task_ms": int(s["maxTaskMs"]),
                "max_median_ratio": round(float(s["maxMedianRatio"]), 4),
                "total_task_ms": int(s["totalTaskMs"]),
                "shuffle_bytes_written": int(s["shuffleBytesWritten"]),
                "shuffle_bytes_read": int(s["shuffleBytesRead"]),
                "executor_task_counts": json.dumps(s["executorTaskCounts"], sort_keys=True),
                "task_durations_ms": ";".join(str(x) for x in s["taskDurationsMs"]),
                "raw_task_durations_ms": ";".join(str(x) for x in s["rawTaskDurationsMs"]),
            })

        rep_rows.append({
            "key_column": key_col,
            "workload": workload,
            "strategy": strategy,
            "repetition": rep_idx,
            "listener_drained": drained,
            "wall_sec": round(elapsed, 6),
            "stage_count": len(stages),
            "total_task_count": global_tasks,
            "primary_stage_id": prim_id,
            "primary_stage_tasks": int(prim["recordedTasks"]) if prim else 0,
            "primary_stage_min_ms": int(prim["minTaskMs"]) if prim else 0,
            "primary_stage_median_ms": round(float(prim["medianTaskMs"]), 3) if prim else 0.0,
            "primary_stage_max_ms": int(prim["maxTaskMs"]) if prim else 0,
            "primary_stage_ratio": round(float(prim["maxMedianRatio"]), 4) if prim else 1.0,
            "primary_stage_shuffle_read": int(prim["shuffleBytesRead"]) if prim else 0,
            "primary_stage_shuffle_write": int(prim["shuffleBytesWritten"]) if prim else 0,
            "map_stage_id": int(map_s["stageId"]) if map_s else -1,
            "map_stage_median_ms": round(float(map_s["medianTaskMs"]), 3) if map_s else 0.0,
            "map_stage_max_ms": int(map_s["maxTaskMs"]) if map_s else 0,
            "map_stage_ratio": round(float(map_s["maxMedianRatio"]), 4) if map_s else 1.0,
            "map_stage_shuffle_write": int(map_s["shuffleBytesWritten"]) if map_s else 0,
            "pooled_max_task_ms": pooled_mx,
            "pooled_median_task_ms": round(pooled_md, 3),
            "pooled_max_median_ratio": round(pooled_r, 4),
            "shuffle_bytes_written": global_sw,
            "shuffle_bytes_read": global_sr,
            "two_way_shuffle_io_bytes": global_sw + global_sr,
            "executors_json": json.dumps(executors),
        })

    # Compute unrounded summary stats (full precision in JSON, formatted in CSV)
    t_mean = statistics.mean(times)
    t_std = statistics.stdev(times) if len(times) > 1 else 0.0
    t_med = percentile(times, 0.5)
    t_q25 = percentile(times, 0.25)
    t_q75 = percentile(times, 0.75)
    t_iqr = t_q75 - t_q25
    sw_mean = statistics.mean(sw_list)
    sr_mean = statistics.mean(sr_list)

    # Check if Shuffle write/read are exact integers across reps
    exec_summary = [
        {
            "executor_id": eid,
            "host": exec_hosts[eid],
            "total_tasks_across_reps": exec_task_totals[eid],
            "total_executor_run_time_ms": exec_run_ms_totals[eid],
        }
        for eid in sorted(exec_task_totals)
    ]

    # Identify per-stage-order profile (e.g., Stage order 0, 1, 2 across 7 reps)
    order_groups: dict[int, list[dict[str, Any]]] = {}
    for srow in stage_rows:
        order_groups.setdefault(int(srow["stage_order_in_rep"]), []).append(srow)
    stage_order_summary = []
    for ord_idx in sorted(order_groups):
        grp = order_groups[ord_idx]
        meds = [float(g["median_task_ms"]) for g in grp]
        maxs = [float(g["max_task_ms"]) for g in grp]
        rats = [float(g["max_median_ratio"]) for g in grp]
        sws = [int(g["shuffle_bytes_written"]) for g in grp]
        srs = [int(g["shuffle_bytes_read"]) for g in grp]
        stage_order_summary.append({
            "stage_order_in_rep": ord_idx,
            "sample_stage_name": grp[0]["stage_name"],
            "declared_num_tasks": grp[0]["declared_num_tasks"],
            "is_primary_count": sum(1 for g in grp if g["is_primary_shuffle_stage"]),
            "is_map_count": sum(1 for g in grp if g["is_heaviest_map_stage"]),
            "median_task_ms_mean": statistics.mean(meds),
            "median_task_ms_median": percentile(meds, 0.5),
            "max_task_ms_mean": statistics.mean(maxs),
            "max_task_ms_median": percentile(maxs, 0.5),
            "max_median_ratio_mean": statistics.mean(rats),
            "max_median_ratio_median": percentile(rats, 0.5),
            "max_median_ratio_iqr": percentile(rats, 0.75) - percentile(rats, 0.25),
            "shuffle_bytes_written_mean": statistics.mean(sws),
            "shuffle_bytes_read_mean": statistics.mean(srs),
        })

    summary = {
        "result": last_res,
        "repeats": repeats,
        "warmup_runs": WARMUP_RUNS,
        "raw_times_sec": times,
        "wall_sec_mean": t_mean,
        "wall_sec_std": t_std,
        "wall_sec_median": t_med,
        "wall_sec_q25": t_q25,
        "wall_sec_q75": t_q75,
        "wall_sec_iqr": t_iqr,
        "wall_sec_min": min(times),
        "wall_sec_max": max(times),
        "wall_sec_cv_pct": (t_std / t_mean * 100.0) if t_mean > 0 else 0.0,
        "stage_count_mean": statistics.mean(stage_counts),
        "task_count_mean": statistics.mean(task_counts),
        "primary_stage_tasks_mean": statistics.mean(prim_tasks) if prim_tasks else 0.0,
        "primary_stage_max_ms_mean": statistics.mean(prim_max_ms) if prim_max_ms else 0.0,
        "primary_stage_median_ms_mean": statistics.mean(prim_med_ms) if prim_med_ms else 0.0,
        "primary_stage_p25_ms_mean": statistics.mean(prim_p25_ms) if prim_p25_ms else 0.0,
        "primary_stage_p75_ms_mean": statistics.mean(prim_p75_ms) if prim_p75_ms else 0.0,
        "primary_stage_ratio_mean": statistics.mean(prim_ratios) if prim_ratios else 1.0,
        "primary_stage_ratio_median": percentile(prim_ratios, 0.5) if prim_ratios else 1.0,
        "primary_stage_ratio_iqr": (percentile(prim_ratios, 0.75) - percentile(prim_ratios, 0.25)) if prim_ratios else 0.0,
        "primary_stage_shuffle_read_mean": statistics.mean(prim_sr) if prim_sr else 0.0,
        "primary_stage_shuffle_write_mean": statistics.mean(prim_sw) if prim_sw else 0.0,
        "map_stage_tasks_mean": statistics.mean(map_tasks) if map_tasks else 0.0,
        "map_stage_max_ms_mean": statistics.mean(map_max_ms) if map_max_ms else 0.0,
        "map_stage_median_ms_mean": statistics.mean(map_med_ms) if map_med_ms else 0.0,
        "map_stage_ratio_mean": statistics.mean(map_ratios) if map_ratios else 1.0,
        "map_stage_ratio_median": percentile(map_ratios, 0.5) if map_ratios else 1.0,
        "map_stage_shuffle_write_mean": statistics.mean(map_sw) if map_sw else 0.0,
        "pooled_max_task_ms_mean": statistics.mean(pooled_max_ms),
        "pooled_median_task_ms_mean": statistics.mean(pooled_med_ms),
        "pooled_max_median_ratio_mean": statistics.mean(pooled_ratios),
        "pooled_max_median_ratio_median": percentile(pooled_ratios, 0.5),
        "shuffle_bytes_written_mean": sw_mean,
        "shuffle_bytes_read_mean": sr_mean,
        "two_way_shuffle_io_bytes_mean": sw_mean + sr_mean,
        "shuffle_bytes_written_raw": sw_list,
        "shuffle_bytes_read_raw": sr_list,
        "executor_distribution": exec_summary,
        "stage_order_summary": stage_order_summary,
    }
    return summary, rep_rows, stage_rows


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
        "total_records": total,
        "max_load": max_load,
        "min_load": min_load,
        "mean_load": mean_load,
        "imbalance_ratio": (max_load / mean_load) if mean_load > 0 else 0.0,
        "load_cv": (stdev / mean_load) if mean_load > 0 else 0.0,
        "partition_loads": loads,
    }


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def compute_comparisons(results_map: dict[str, dict[str, Any]], part_stats: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Compute exact unrounded percentage comparisons vs Default and Fixed."""
    comps: dict[str, Any] = {}
    base = results_map["Default"]
    fixed = results_map["Fixed_Salting"]
    base_imb = part_stats["Default"]["imbalance_ratio"]
    fixed_imb = part_stats["Fixed_Salting"]["imbalance_ratio"]

    for sname in ("Fixed_Salting", "Adaptive_Salting"):
        cur = results_map[sname]
        cur_imb = part_stats[sname]["imbalance_ratio"]
        c_vs_def = {
            "wall_mean_pct": pct_delta(cur["wall_sec_mean"], base["wall_sec_mean"]),
            "wall_median_pct": pct_delta(cur["wall_sec_median"], base["wall_sec_median"]),
            "primary_stage_ratio_mean_pct": pct_delta(cur["primary_stage_ratio_mean"], base["primary_stage_ratio_mean"]),
            "primary_stage_ratio_median_pct": pct_delta(cur["primary_stage_ratio_median"], base["primary_stage_ratio_median"]),
            "pooled_ratio_mean_pct": pct_delta(cur["pooled_max_median_ratio_mean"], base["pooled_max_median_ratio_mean"]),
            "shuffle_written_pct": pct_delta(cur["shuffle_bytes_written_mean"], base["shuffle_bytes_written_mean"]),
            "two_way_shuffle_pct": pct_delta(cur["two_way_shuffle_io_bytes_mean"], base["two_way_shuffle_io_bytes_mean"]),
            "partition_imbalance_pct": pct_delta(cur_imb, base_imb),
        }
        comps[f"{sname}_vs_Default"] = c_vs_def
        if sname == "Adaptive_Salting":
            comps["Adaptive_vs_Fixed"] = {
                "wall_mean_pct": pct_delta(cur["wall_sec_mean"], fixed["wall_sec_mean"]),
                "wall_median_pct": pct_delta(cur["wall_sec_median"], fixed["wall_sec_median"]),
                "primary_stage_ratio_mean_pct": pct_delta(cur["primary_stage_ratio_mean"], fixed["primary_stage_ratio_mean"]),
                "primary_stage_ratio_median_pct": pct_delta(cur["primary_stage_ratio_median"], fixed["primary_stage_ratio_median"]),
                "shuffle_written_bytes_diff": cur["shuffle_bytes_written_mean"] - fixed["shuffle_bytes_written_mean"],
                "shuffle_written_pct": pct_delta(cur["shuffle_bytes_written_mean"], fixed["shuffle_bytes_written_mean"]),
                "partition_imbalance_pct": pct_delta(cur_imb, fixed_imb),
            }
    return comps


def main() -> None:
    from pyspark.sql import functions as F

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    EVENT_LOG_DIR.mkdir(parents=True, exist_ok=True)
    pred_data = json.loads(PRED_JSON_PATH.read_text(encoding="utf-8"))

    spark = build_spark_session()
    collector = spark._jvm.com.bd06.spark.StageMetricsCollector()
    spark.sparkContext._jsc.sc().addSparkListener(collector)

    spark_ver = spark.version
    spark_master = spark.sparkContext.master
    app_id = spark.sparkContext.applicationId
    java_ver = spark._jvm.java.lang.System.getProperty("java.version")
    print(f"Connected: Spark {spark_ver} | Java {java_ver} | Master {spark_master} | AppID {app_id}")

    summary_rows: list[dict[str, Any]] = []
    all_rep_rows: list[dict[str, Any]] = []
    all_stage_rows: list[dict[str, Any]] = []
    summary_keys: dict[str, Any] = {}
    live_snapshots: list[dict[str, Any]] = []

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

        # Give workers a moment to settle and capture live cluster state with active executors
        live_snap = capture_live_cluster_snapshot(spark, "after_raw_df_cache")
        live_snapshots.append(live_snap)
        print(
            f"Live cluster snapshot: defaultParallelism={live_snap['default_parallelism']} | "
            f"executors={list(live_snap['executor_memory_status'].keys())} | "
            f"master_coresused={live_snap['master_rest'].get('coresused')}"
        )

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

            fixed_left = build_adaptive_salted_df(raw_df, key_col, fixed_dec, "_row_id", "salted_key")
            fixed_dim = build_adaptive_replicated_dim_df(dim_df, "dim_key", fixed_dec, "salted_key")

            adap_left = build_adaptive_salted_df(raw_df, key_col, adaptive_dec, "_row_id", "salted_key")
            adap_dim = build_adaptive_replicated_dim_df(dim_df, "dim_key", adaptive_dec, "salted_key")

            dim_row_counts = {
                "Default": dim_count,
                "Fixed_Salting": fixed_dim.count(),
                "Adaptive_Salting": adap_dim.count(),
            }
            print(f"  Dim table rows after replication: {dim_row_counts}")

            # Count salted vs unsalted fact rows and distinct salted keys for exact attribution
            salted_fact_counts = {
                "Default": 0,
                "Fixed_Salting": fixed_left.filter(F.col(key_col).isin(list(fixed_dec.heavy_keys.keys()))).count(),
                "Adaptive_Salting": adap_left.filter(F.col(key_col).isin(list(adaptive_dec.heavy_keys.keys()))).count(),
            }
            distinct_salted_keys = {
                "Default": raw_df.select(key_col).distinct().count(),
                "Fixed_Salting": fixed_left.select("salted_key").distinct().count(),
                "Adaptive_Salting": adap_left.select("salted_key").distinct().count(),
            }
            print(f"  Fact rows receiving _salt_i: {salted_fact_counts} | distinct keys: {distinct_salted_keys}")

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
            gb_results: dict[str, dict[str, Any]] = {}
            for sname, fn, n_salted in [
                ("Default", run_default_gb, 0),
                ("Fixed_Salting", make_salted_gb(fixed_left), fixed_dec.total_keys_salted),
                ("Adaptive_Salting", make_salted_gb(adap_left), adaptive_dec.total_keys_salted),
            ]:
                m, reps, stgs = measure_strategy(spark, collector, fn, key_col, "GroupBy", sname)
                all_rep_rows.extend(reps)
                all_stage_rows.extend(stgs)
                if gt_gb is None:
                    gt_gb = m["result"]
                ok = (m["result"] == gt_gb)
                ps = part_stats[sname]

                sw_mean_round = round(m["shuffle_bytes_written_mean"], 2)
                sr_mean_round = round(m["shuffle_bytes_read_mean"], 2)
                summary_rows.append({
                    "spark_version": spark_ver,
                    "application_id": app_id,
                    "master": spark_master,
                    "cores_max": CORES_MAX,
                    "executor_cores": EXECUTOR_CORES,
                    "key_column": key_col,
                    "workload": "GroupBy",
                    "strategy": sname,
                    "total_rows": total_rows,
                    "num_partitions": NUM_PARTITIONS,
                    "warmup_runs": WARMUP_RUNS,
                    "repeats": REPEATS,
                    "keys_salted": n_salted,
                    "salted_fact_rows": salted_fact_counts[sname],
                    "distinct_output_keys": distinct_salted_keys[sname],
                    "dim_rows": dim_row_counts[sname],
                    "wall_sec_mean": round(m["wall_sec_mean"], 4),
                    "wall_sec_std": round(m["wall_sec_std"], 4),
                    "wall_sec_median": round(m["wall_sec_median"], 4),
                    "wall_sec_q25": round(m["wall_sec_q25"], 4),
                    "wall_sec_q75": round(m["wall_sec_q75"], 4),
                    "wall_sec_iqr": round(m["wall_sec_iqr"], 4),
                    "wall_sec_min": round(m["wall_sec_min"], 4),
                    "wall_sec_max": round(m["wall_sec_max"], 4),
                    "wall_sec_cv_pct": round(m["wall_sec_cv_pct"], 2),
                    "stage_count": round(m["stage_count_mean"], 1),
                    "task_count_mean": round(m["task_count_mean"], 1),
                    "primary_stage_tasks": round(m["primary_stage_tasks_mean"], 1),
                    "primary_stage_max_ms_mean": round(m["primary_stage_max_ms_mean"], 2),
                    "primary_stage_median_ms_mean": round(m["primary_stage_median_ms_mean"], 2),
                    "primary_stage_ratio_mean": round(m["primary_stage_ratio_mean"], 4),
                    "primary_stage_ratio_median": round(m["primary_stage_ratio_median"], 4),
                    "primary_stage_ratio_iqr": round(m["primary_stage_ratio_iqr"], 4),
                    "primary_stage_shuffle_read_mean": round(m["primary_stage_shuffle_read_mean"], 2),
                    "map_stage_max_ms_mean": round(m["map_stage_max_ms_mean"], 2),
                    "map_stage_median_ms_mean": round(m["map_stage_median_ms_mean"], 2),
                    "map_stage_ratio_mean": round(m["map_stage_ratio_mean"], 4),
                    "map_stage_shuffle_write_mean": round(m["map_stage_shuffle_write_mean"], 2),
                    "pooled_max_median_ratio_mean": round(m["pooled_max_median_ratio_mean"], 4),
                    "shuffle_bytes_written_mean": sw_mean_round,
                    "shuffle_bytes_read_mean": sr_mean_round,
                    "two_way_shuffle_io_bytes_mean": round(m["two_way_shuffle_io_bytes_mean"], 2),
                    "max_partition_load": ps["max_load"],
                    "mean_partition_load": round(ps["mean_load"], 2),
                    "partition_imbalance": round(ps["imbalance_ratio"], 4),
                    "partition_load_cv": round(ps["load_cv"], 4),
                    "correctness": ok,
                    "raw_times_sec": ";".join(f"{x:.6f}" for x in m["raw_times_sec"]),
                })
                gb_results[sname] = {k: v for k, v in m.items() if k != "result"} | {"correctness": ok}
                print(
                    f"  [GroupBy] {sname:17s}: mean={m['wall_sec_mean']:.4f}±{m['wall_sec_std']:.4f}s "
                    f"med={m['wall_sec_median']:.4f}s (IQR {m['wall_sec_iqr']:.4f}) | "
                    f"prim_ratio={m['primary_stage_ratio_mean']:.3f} (pooled={m['pooled_max_median_ratio_mean']:.2f}) | "
                    f"part_imb={ps['imbalance_ratio']:.4f} | sw={m['shuffle_bytes_written_mean']:,.0f}B | ok={ok}"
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
            join_results: dict[str, dict[str, Any]] = {}
            for sname, fn, n_salted in [
                ("Default", run_default_join, 0),
                ("Fixed_Salting", make_salted_join(fixed_left, fixed_dim), fixed_dec.total_keys_salted),
                ("Adaptive_Salting", make_salted_join(adap_left, adap_dim), adaptive_dec.total_keys_salted),
            ]:
                m, reps, stgs = measure_strategy(spark, collector, fn, key_col, "Join", sname)
                all_rep_rows.extend(reps)
                all_stage_rows.extend(stgs)
                if gt_join is None:
                    gt_join = m["result"]
                ok = (m["result"][0] == gt_join[0]) and (abs(m["result"][1] - gt_join[1]) <= 0.05)
                ps = part_stats[sname]

                summary_rows.append({
                    "spark_version": spark_ver,
                    "application_id": app_id,
                    "master": spark_master,
                    "cores_max": CORES_MAX,
                    "executor_cores": EXECUTOR_CORES,
                    "key_column": key_col,
                    "workload": "Join",
                    "strategy": sname,
                    "total_rows": total_rows,
                    "num_partitions": NUM_PARTITIONS,
                    "warmup_runs": WARMUP_RUNS,
                    "repeats": REPEATS,
                    "keys_salted": n_salted,
                    "salted_fact_rows": salted_fact_counts[sname],
                    "distinct_output_keys": distinct_salted_keys[sname],
                    "dim_rows": dim_row_counts[sname],
                    "wall_sec_mean": round(m["wall_sec_mean"], 4),
                    "wall_sec_std": round(m["wall_sec_std"], 4),
                    "wall_sec_median": round(m["wall_sec_median"], 4),
                    "wall_sec_q25": round(m["wall_sec_q25"], 4),
                    "wall_sec_q75": round(m["wall_sec_q75"], 4),
                    "wall_sec_iqr": round(m["wall_sec_iqr"], 4),
                    "wall_sec_min": round(m["wall_sec_min"], 4),
                    "wall_sec_max": round(m["wall_sec_max"], 4),
                    "wall_sec_cv_pct": round(m["wall_sec_cv_pct"], 2),
                    "stage_count": round(m["stage_count_mean"], 1),
                    "task_count_mean": round(m["task_count_mean"], 1),
                    "primary_stage_tasks": round(m["primary_stage_tasks_mean"], 1),
                    "primary_stage_max_ms_mean": round(m["primary_stage_max_ms_mean"], 2),
                    "primary_stage_median_ms_mean": round(m["primary_stage_median_ms_mean"], 2),
                    "primary_stage_ratio_mean": round(m["primary_stage_ratio_mean"], 4),
                    "primary_stage_ratio_median": round(m["primary_stage_ratio_median"], 4),
                    "primary_stage_ratio_iqr": round(m["primary_stage_ratio_iqr"], 4),
                    "primary_stage_shuffle_read_mean": round(m["primary_stage_shuffle_read_mean"], 2),
                    "map_stage_max_ms_mean": round(m["map_stage_max_ms_mean"], 2),
                    "map_stage_median_ms_mean": round(m["map_stage_median_ms_mean"], 2),
                    "map_stage_ratio_mean": round(m["map_stage_ratio_mean"], 4),
                    "map_stage_shuffle_write_mean": round(m["map_stage_shuffle_write_mean"], 2),
                    "pooled_max_median_ratio_mean": round(m["pooled_max_median_ratio_mean"], 4),
                    "shuffle_bytes_written_mean": round(m["shuffle_bytes_written_mean"], 2),
                    "shuffle_bytes_read_mean": round(m["shuffle_bytes_read_mean"], 2),
                    "two_way_shuffle_io_bytes_mean": round(m["two_way_shuffle_io_bytes_mean"], 2),
                    "max_partition_load": ps["max_load"],
                    "mean_partition_load": round(ps["mean_load"], 2),
                    "partition_imbalance": round(ps["imbalance_ratio"], 4),
                    "partition_load_cv": round(ps["load_cv"], 4),
                    "correctness": ok,
                    "raw_times_sec": ";".join(f"{x:.6f}" for x in m["raw_times_sec"]),
                })
                join_results[sname] = {k: v for k, v in m.items() if k != "result"} | {
                    "correctness": ok,
                    "join_count": m["result"][0],
                    "join_sum_total_amount": m["result"][1],
                }
                print(
                    f"  [Join]    {sname:17s}: mean={m['wall_sec_mean']:.4f}±{m['wall_sec_std']:.4f}s "
                    f"med={m['wall_sec_median']:.4f}s (IQR {m['wall_sec_iqr']:.4f}) | "
                    f"prim_ratio={m['primary_stage_ratio_mean']:.3f} (pooled={m['pooled_max_median_ratio_mean']:.2f}) | "
                    f"part_imb={ps['imbalance_ratio']:.4f} | sw={m['shuffle_bytes_written_mean']:,.0f}B | ok={ok}"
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
                "dim_row_counts": dim_row_counts,
                "salted_fact_rows": salted_fact_counts,
                "distinct_output_keys": distinct_salted_keys,
                "partition_stats": part_stats,
                "groupby": gb_results,
                "join": join_results,
                "comparisons": {
                    "GroupBy": compute_comparisons(gb_results, part_stats),
                    "Join": compute_comparisons(join_results, part_stats),
                },
            }

        # Capture end-of-run snapshot before stopping SparkContext
        live_snapshots.append(capture_live_cluster_snapshot(spark, "before_spark_stop"))

        raw_df.unpersist()
        dim_df.unpersist()

        write_csv(OUT_DIR / "spark_final_results.csv", summary_rows)
        write_csv(OUT_DIR / "spark_final_repetitions.csv", all_rep_rows)
        write_csv(OUT_DIR / "spark_final_stages.csv", all_stage_rows)

        summary = {
            "environment": {
                "spark_version": spark_ver,
                "java_version": java_ver,
                "master": spark_master,
                "application_id": app_id,
                "python_version": platform.python_version(),
                "num_partitions": NUM_PARTITIONS,
                "warmup_runs": WARMUP_RUNS,
                "repeats": REPEATS,
                "aqe_enabled": False,
                "auto_broadcast_join_threshold": -1,
                "executor_cores": EXECUTOR_CORES,
                "executor_memory": EXECUTOR_MEMORY,
                "cores_max": CORES_MAX,
                "driver_memory": DRIVER_MEMORY,
                "event_log_enabled": True,
                "event_log_dir": str(EVENT_LOG_DIR.relative_to(PROJECT_ROOT)),
                "total_rows": total_rows,
                "dim_rows": dim_count,
                "prediction_source": str(PRED_JSON_PATH.relative_to(PROJECT_ROOT)),
                "leakage_free": True,
                "observed_catalyst_operators": int(spark._jvm.com.bd06.spark.HeavyKeySketchExtension.getObservedOperators()),
            },
            "stage_selection_methodology": (
                "Primary shuffle/reduction stage = stage with largest shuffleBytesRead > 0 "
                "(tie-break: largest totalTaskMs, then highest stageId). Fallback if no stage "
                "reads shuffle bytes: largest totalTaskMs (tie-break: highest stageId). "
                "Heaviest map stage = stage with shuffleBytesRead == 0 and largest totalTaskMs. "
                "Task duration clamping: math.max(1L, executorRunTime) for ratio calculation; "
                "unclamped raw durations are also stored in spark_final_stages.csv."
            ),
            "live_cluster_snapshots": live_snapshots,
            "keys": summary_keys,
        }
        (OUT_DIR / "spark_final_summary.json").write_text(
            json.dumps(summary, indent=2), encoding="utf-8"
        )
        print(f"\nSaved: {OUT_DIR / 'spark_final_results.csv'}")
        print(f"Saved: {OUT_DIR / 'spark_final_repetitions.csv'}")
        print(f"Saved: {OUT_DIR / 'spark_final_stages.csv'}")
        print(f"Saved: {OUT_DIR / 'spark_final_summary.json'}")
        print(f"Event logs dir: {EVENT_LOG_DIR}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
