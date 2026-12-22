#!/usr/bin/env python3
"""Reproducible Real-World NYC Yellow Taxi (Oct 2026) Validation & Sketch Experiment.

Uses PyArrow batch reading (low memory footprint — never loads the full Parquet
file into Pandas) and reuses existing BD-06 implementations directly:
  - CountMinSketch
  - HyperLogLog
  - ReservoirSampler (Vitter's Algorithm L)
  - HeavyKeyPredictor
  - SaltingStrategy (fixed salting)
  - AdaptiveSaltingPolicy (adaptive per-key salting with low-skew bypass)
  - metrics (precision, recall, F1, top-K Jaccard)

Generates all outputs under `results/real_world/nyc_taxi/` (default):
  - dataset_validation.json
  - pickup_frequency.csv
  - dropoff_frequency.csv
  - top_pickup_zones.csv
  - top_dropoff_zones.csv
  - key_distribution_summary.json
  - sketch_prediction_results.json
  - partition_simulation_results.csv
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import platform
import statistics
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.python.evaluation.metrics import compute_precision_recall, get_top_k_keys, top_k_overlap
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.salting.adaptive_salting import AdaptiveSaltingPolicy
from src.python.salting.salting_strategy import SaltingStrategy
from src.python.sketches.count_min_sketch import CountMinSketch, _HAS_MMH3
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler

VALID_TLC_MIN = 1
VALID_TLC_MAX = 265  # Official NYC TLC Taxi Zone IDs (1..263 zones + 264 Unknown + 265 N/A)


def gini_coefficient(counts: list[int]) -> float:
    """Compute Gini coefficient for non-negative key frequency counts (0=uniform, 1=max skew)."""
    if not counts:
        return 0.0
    arr = np.sort(np.asarray(counts, dtype=np.float64))
    total = float(arr.sum())
    if total <= 0.0:
        return 0.0
    n = arr.size
    index = np.arange(1, n + 1, dtype=np.float64)
    return float((2.0 * np.sum(index * arr)) / (n * total) - (n + 1.0) / n)


def load_zone_lookup(csv_path: Path) -> tuple[dict[str, dict[str, str]], dict[str, Any]]:
    """Read and validate taxi_zone_lookup.csv."""
    lookup: dict[str, dict[str, str]] = {}
    duplicates: list[str] = []
    missing_id_rows = 0
    total_rows = 0
    required_cols = {"LocationID", "Borough", "Zone", "service_zone"}

    with open(csv_path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        cols = set(reader.fieldnames or [])
        missing_cols = sorted(required_cols - cols)
        if missing_cols:
            raise ValueError(f"Zone lookup CSV missing required columns: {missing_cols}")

        for row in reader:
            total_rows += 1
            loc_id = (row.get("LocationID") or "").strip()
            if not loc_id:
                missing_id_rows += 1
                continue
            if loc_id in lookup:
                duplicates.append(loc_id)
            lookup[loc_id] = {
                "Borough": (row.get("Borough") or "").strip(),
                "Zone": (row.get("Zone") or "").strip(),
                "service_zone": (row.get("service_zone") or "").strip(),
            }

    stats = {
        "csv_path": str(csv_path.name),
        "file_size_bytes": csv_path.stat().st_size,
        "columns": list(reader.fieldnames or []),
        "total_rows": total_rows,
        "unique_location_ids": len(lookup),
        "missing_location_id_rows": missing_id_rows,
        "duplicate_location_ids": duplicates,
    }
    return lookup, stats


def _is_valid_loc_id(val: int | None) -> bool:
    return val is not None and VALID_TLC_MIN <= val <= VALID_TLC_MAX


def _is_observation_row(row_idx: int, sample_stride: int, split_mode: str, seed: int) -> bool:
    """Deterministically assign a row to observation (True) or evaluation (False).

    - ``stride``: ``row_idx % sample_stride == 0`` (default, backward compatible).
    - ``hash``:   seeded BLAKE2b hash over ``(seed, row_idx)`` modulo ``sample_stride == 0``
                  (reproducible across processes/machines, immune to periodic ordering).
    """
    if split_mode == "stride":
        return (row_idx % sample_stride) == 0
    if split_mode == "hash":
        payload = f"{seed}:{row_idx}".encode("ascii")
        h = int.from_bytes(hashlib.blake2b(payload, digest_size=4).digest(), "little", signed=False)
        return (h % sample_stride) == 0
    raise ValueError(f"Unsupported split_mode: {split_mode!r} (expected 'stride' or 'hash')")


def _hash_partition(key: str, num_partitions: int) -> int:
    return int(hashlib.md5(key.encode("utf-8")).hexdigest(), 16) % num_partitions


def compute_distribution_stats(
    counter: Counter[str],
    total_rows: int,
    null_count: int,
    invalid_count: int,
    lookup: dict[str, dict[str, str]],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Compute summary stats and zone-enriched frequency table."""
    valid_total = int(sum(counter.values()))
    freqs = sorted(counter.values(), reverse=True)
    n_distinct = len(freqs)

    top_rows: list[dict[str, Any]] = []
    for rank, (k, cnt) in enumerate(counter.most_common(), start=1):
        meta = lookup.get(k, {"Borough": "NOT_IN_LOOKUP", "Zone": "NOT_IN_LOOKUP", "service_zone": "NOT_IN_LOOKUP"})
        top_rows.append({
            "rank": rank,
            "location_id": k,
            "count": cnt,
            "pct_of_valid": round(100.0 * cnt / valid_total, 4) if valid_total else 0.0,
            "pct_of_total": round(100.0 * cnt / total_rows, 4) if total_rows else 0.0,
            "Borough": meta["Borough"],
            "Zone": meta["Zone"],
            "service_zone": meta["service_zone"],
        })

    top1_pct = round(100.0 * sum(freqs[:1]) / valid_total, 4) if valid_total else 0.0
    top5_pct = round(100.0 * sum(freqs[:5]) / valid_total, 4) if valid_total else 0.0
    top10_pct = round(100.0 * sum(freqs[:10]) / valid_total, 4) if valid_total else 0.0

    # Key frequency distribution buckets
    buckets = {
        "1_to_10": sum(1 for c in freqs if 1 <= c <= 10),
        "11_to_100": sum(1 for c in freqs if 11 <= c <= 100),
        "101_to_1000": sum(1 for c in freqs if 101 <= c <= 1000),
        "1001_to_10000": sum(1 for c in freqs if 1001 <= c <= 10000),
        "10001_to_100000": sum(1 for c in freqs if 10001 <= c <= 100000),
        "gt_100000": sum(1 for c in freqs if c > 100000),
    }

    summary = {
        "total_rows": total_rows,
        "valid_records": valid_total,
        "null_count": null_count,
        "invalid_count": invalid_count,
        "distinct_valid_keys": n_distinct,
        "mean_freq": round(statistics.mean(freqs), 2) if freqs else 0.0,
        "median_freq": round(statistics.median(freqs), 2) if freqs else 0.0,
        "std_freq": round(statistics.stdev(freqs), 2) if len(freqs) > 1 else 0.0,
        "min_freq": min(freqs) if freqs else 0,
        "max_freq": max(freqs) if freqs else 0,
        "max_over_mean_ratio": round(max(freqs) / statistics.mean(freqs), 4) if freqs and statistics.mean(freqs) > 0 else 0.0,
        "top_1_pct_valid": top1_pct,
        "top_5_pct_valid": top5_pct,
        "top_10_pct_valid": top10_pct,
        "gini_coefficient": round(gini_coefficient(freqs), 4),
        "freq_buckets": buckets,
        "heavy_key_count_alpha_5": sum(1 for c in freqs if freqs and c >= 5.0 * (valid_total / n_distinct)),
        "heavy_key_count_alpha_3": sum(1 for c in freqs if freqs and c >= 3.0 * (valid_total / n_distinct)),
        "heavy_key_count_alpha_2": sum(1 for c in freqs if freqs and c >= 2.0 * (valid_total / n_distinct)),
    }
    return summary, top_rows


def simulate_partitions(
    counter: Counter[str],
    heavy_keys: set[str],
    num_partitions: int,
    salt_factors: dict[str, int] | None,
    fixed_salt_factor: int = 8,
) -> dict[str, Any]:
    """Deterministic Python hash-partition simulation from exact key counts (no Spark claim)."""
    loads = [0] * num_partitions
    total = sum(counter.values())
    for k, cnt in counter.items():
        if k in heavy_keys:
            sf = salt_factors.get(k, 1) if salt_factors is not None else fixed_salt_factor
            if sf > 1:
                base, rem = divmod(cnt, sf)
                for s in range(sf):
                    sk = f"{k}_salt_{s}"
                    loads[_hash_partition(sk, num_partitions)] += base + (1 if s < rem else 0)
                continue
        loads[_hash_partition(k, num_partitions)] += cnt

    mean_load = total / num_partitions if num_partitions > 0 else 0.0
    max_load = max(loads) if loads else 0
    min_load = min(loads) if loads else 0
    std_load = statistics.stdev(loads) if len(loads) > 1 else 0.0
    return {
        "max_load": max_load,
        "min_load": min_load,
        "mean_load": round(mean_load, 2),
        "imbalance_ratio": round(max_load / mean_load, 4) if mean_load > 0 else 0.0,
        "load_cv": round(std_load / mean_load, 4) if mean_load > 0 else 0.0,
        "partition_loads": loads,
    }


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def run_experiment(
    parquet_path: Path,
    zone_csv_path: Path,
    out_dir: Path,
    batch_size: int = 100_000,
    cms_width: int = 4096,
    cms_depth: int = 5,
    hll_precision: int = 12,
    reservoir_size: int = 1024,
    alpha: float = 5.0,
    seed: int = 42,
    num_partitions: int = 8,
    salt_factor: int = 8,
    sample_stride: int = 5,
    split_mode: str = "stride",
) -> dict[str, Any]:
    if split_mode not in ("stride", "hash"):
        raise ValueError(f"Unsupported split_mode: {split_mode!r}")
    if sample_stride < 2:
        raise ValueError("sample_stride must be >= 2")
    t_start = time.perf_counter()
    out_dir.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------
    # Phase 1: Validate zone CSV & Parquet metadata
    # ------------------------------------------------------------------
    lookup, lookup_stats = load_zone_lookup(zone_csv_path)
    pf = pq.ParquetFile(parquet_path)
    meta = pf.metadata
    schema = pf.schema_arrow
    col_names = list(schema.names)
    col_types = {field.name: str(field.type) for field in schema}

    required_cols = ["PULocationID", "DOLocationID"]
    missing_req = [c for c in required_cols if c not in col_names]
    if missing_req:
        raise ValueError(f"Parquet missing required columns: {missing_req}")

    ts_pu_col = "tpep_pickup_datetime" if "tpep_pickup_datetime" in col_names else None
    ts_do_col = "tpep_dropoff_datetime" if "tpep_dropoff_datetime" in col_names else None

    read_cols = ["PULocationID", "DOLocationID"]
    if ts_pu_col:
        read_cols.append(ts_pu_col)
    if ts_do_col:
        read_cols.append(ts_do_col)

    # Exact counters for ground-truth / Phase 2 profiling ONLY (never fed to predictor!)
    pu_full = Counter()
    do_full = Counter()
    pu_eval = Counter()   # 80% unseen evaluation split (idx % sample_stride != 0)
    do_eval = Counter()

    # Non-leaking streaming sketches over the 20% observation split (idx % sample_stride == 0)
    pu_cms_obs = CountMinSketch(width=cms_width, depth=cms_depth, seed=seed)
    pu_hll_obs = HyperLogLog(precision=hll_precision, seed=seed)
    pu_res_obs = ReservoirSampler(size=reservoir_size, seed=seed)

    do_cms_obs = CountMinSketch(width=cms_width, depth=cms_depth, seed=seed + 1)
    do_hll_obs = HyperLogLog(precision=hll_precision, seed=seed + 1)
    do_res_obs = ReservoirSampler(size=reservoir_size, seed=seed + 1)

    total_rows = 0
    obs_pu_rows = 0
    obs_do_rows = 0
    pu_nulls = 0
    do_nulls = 0
    pu_invalid = 0
    do_invalid = 0
    col_null_counts = {c: 0 for c in read_cols}

    pu_ts_min = None
    pu_ts_max = None
    do_ts_min = None
    do_ts_max = None

    t_scan_start = time.perf_counter()
    for batch in pf.iter_batches(batch_size=batch_size, columns=read_cols):
        n = batch.num_rows
        pu_col = batch.column("PULocationID")
        do_col = batch.column("DOLocationID")

        col_null_counts["PULocationID"] += pu_col.null_count
        col_null_counts["DOLocationID"] += do_col.null_count

        if ts_pu_col:
            c = batch.column(ts_pu_col)
            col_null_counts[ts_pu_col] += c.null_count
            if len(c) > c.null_count:
                bmin = pc.min(c).as_py()
                bmax = pc.max(c).as_py()
                pu_ts_min = bmin if pu_ts_min is None or (bmin is not None and bmin < pu_ts_min) else pu_ts_min
                pu_ts_max = bmax if pu_ts_max is None or (bmax is not None and bmax > pu_ts_max) else pu_ts_max

        if ts_do_col:
            c = batch.column(ts_do_col)
            col_null_counts[ts_do_col] += c.null_count
            if len(c) > c.null_count:
                bmin = pc.min(c).as_py()
                bmax = pc.max(c).as_py()
                do_ts_min = bmin if do_ts_min is None or (bmin is not None and bmin < do_ts_min) else do_ts_min
                do_ts_max = bmax if do_ts_max is None or (bmax is not None and bmax > do_ts_max) else do_ts_max

        pu_list = pu_col.to_pylist()
        do_list = do_col.to_pylist()

        # Batch buffers for the observation split (zero leakage!)
        pu_obs_buf: list[str] = []
        do_obs_buf: list[str] = []

        base_idx = total_rows
        for i in range(n):
            row_idx = base_idx + i
            is_obs = _is_observation_row(row_idx, sample_stride, split_mode, seed)

            pv = pu_list[i]
            if pv is None:
                pu_nulls += 1
            elif not _is_valid_loc_id(pv):
                pu_invalid += 1
            else:
                pk = str(pv)
                pu_full[pk] += 1
                if is_obs:
                    pu_obs_buf.append(pk)
                else:
                    pu_eval[pk] += 1

            dv = do_list[i]
            if dv is None:
                do_nulls += 1
            elif not _is_valid_loc_id(dv):
                do_invalid += 1
            else:
                dk = str(dv)
                do_full[dk] += 1
                if is_obs:
                    do_obs_buf.append(dk)
                else:
                    do_eval[dk] += 1

        if pu_obs_buf:
            pu_cms_obs.update_batch(pu_obs_buf)
            pu_hll_obs.add_batch(pu_obs_buf)
            pu_res_obs.add_batch(pu_obs_buf)
            obs_pu_rows += len(pu_obs_buf)

        if do_obs_buf:
            do_cms_obs.update_batch(do_obs_buf)
            do_hll_obs.add_batch(do_obs_buf)
            do_res_obs.add_batch(do_obs_buf)
            obs_do_rows += len(do_obs_buf)

        total_rows += n

    scan_elapsed_s = round(time.perf_counter() - t_scan_start, 3)

    # Save Phase 1 validation JSON
    validation = {
        "parquet_file": parquet_path.name,
        "parquet_size_bytes": parquet_path.stat().st_size,
        "num_row_groups": meta.num_row_groups,
        "metadata_num_rows": meta.num_rows,
        "counted_num_rows": total_rows,
        "is_empty": total_rows == 0,
        "schema_columns": col_names,
        "schema_types": col_types,
        "required_columns_present": len(missing_req) == 0,
        "null_counts_checked_cols": col_null_counts,
        "pickup_timestamp_min": str(pu_ts_min) if pu_ts_min is not None else None,
        "pickup_timestamp_max": str(pu_ts_max) if pu_ts_max is not None else None,
        "dropoff_timestamp_min": str(do_ts_min) if do_ts_min is not None else None,
        "dropoff_timestamp_max": str(do_ts_max) if do_ts_max is not None else None,
        "pu_invalid_location_ids": pu_invalid,
        "do_invalid_location_ids": do_invalid,
        "valid_tlc_id_range": [VALID_TLC_MIN, VALID_TLC_MAX],
        "zone_lookup_validation": lookup_stats,
        "scan_elapsed_s": scan_elapsed_s,
    }
    (out_dir / "dataset_validation.json").write_text(json.dumps(validation, indent=2), encoding="utf-8")

    # ------------------------------------------------------------------
    # Phase 2: Key distribution summaries + CSV exports
    # ------------------------------------------------------------------
    pu_summary, pu_rows = compute_distribution_stats(pu_full, total_rows, pu_nulls, pu_invalid, lookup)
    do_summary, do_rows = compute_distribution_stats(do_full, total_rows, do_nulls, do_invalid, lookup)

    write_csv(out_dir / "pickup_frequency.csv", pu_rows)
    write_csv(out_dir / "dropoff_frequency.csv", do_rows)
    write_csv(out_dir / "top_pickup_zones.csv", pu_rows[:10])
    write_csv(out_dir / "top_dropoff_zones.csv", do_rows[:10])

    dist_summary = {
        "PULocationID": pu_summary,
        "DOLocationID": do_summary,
    }
    (out_dir / "key_distribution_summary.json").write_text(json.dumps(dist_summary, indent=2), encoding="utf-8")

    # ------------------------------------------------------------------
    # Phase 3: Reuse existing sketches, predictor, fixed & adaptive salting
    # ------------------------------------------------------------------
    prediction_results: dict[str, Any] = {
        "config": {
            "cms_width": cms_width,
            "cms_depth": cms_depth,
            "hll_precision": hll_precision,
            "reservoir_size": reservoir_size,
            "alpha": alpha,
            "seed": seed,
            "split_mode": split_mode,
            "sample_stride": sample_stride,
            "observation_fraction": round(1.0 / sample_stride, 4),
            "hash_backend": "mmh3" if _HAS_MMH3 else "blake2b_deterministic_fallback",
            "mmh3_available": _HAS_MMH3,
            "python_version": platform.python_version(),
            "pyarrow_version": pa.__version__,
            "numpy_version": np.__version__,
            "leakage_prevention": (
                f"Predictor observes ONLY split_mode={split_mode} (~{100.0/sample_stride:.1f}% of rows); "
                "evaluated strictly against the disjoint unseen evaluation split."
            ),
        },
        "keys": {},
    }

    sim_rows: list[dict[str, Any]] = []

    for key_name, cms, hll, res, eval_counter, obs_n in [
        ("PULocationID", pu_cms_obs, pu_hll_obs, pu_res_obs, pu_eval, obs_pu_rows),
        ("DOLocationID", do_cms_obs, do_hll_obs, do_res_obs, do_eval, obs_do_rows),
    ]:
        predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=alpha)
        preds = predictor.predict()
        pred_set = {p.key for p in preds}

        eval_total = sum(eval_counter.values())
        eval_distinct = len(eval_counter)
        eval_threshold = alpha * (eval_total / eval_distinct) if eval_distinct > 0 else 0.0
        true_heavy_eval = {k for k, c in eval_counter.items() if c >= eval_threshold}

        pm = compute_precision_recall(pred_set, true_heavy_eval)
        true_top10 = get_top_k_keys(eval_counter, 10)
        pred_top10 = [p.key for p in sorted(preds, key=lambda x: x.estimated_frequency, reverse=True)[:10]]
        j10 = top_k_overlap(pred_top10, true_top10)

        policy = AdaptiveSaltingPolicy(
            predictor,
            min_confidence=0.40,
            min_skew_score=0.15,
            max_keys_to_salt=20,
            base_salt_factor=salt_factor,
        )
        decision = policy.decide()

        # Enrich top predicted keys with zone names
        top_preds_info = []
        for p in sorted(preds, key=lambda x: x.estimated_frequency, reverse=True)[:10]:
            z = lookup.get(p.key, {})
            top_preds_info.append({
                "key": p.key,
                "zone": z.get("Zone", ""),
                "borough": z.get("Borough", ""),
                "obs_cms_est": p.estimated_frequency,
                "confidence": p.confidence_score,
                "eval_exact_count": eval_counter.get(p.key, 0),
                "adaptive_salt_factor": decision.salt_factor_for(p.key),
            })

        prediction_results["keys"][key_name] = {
            "observation_valid_rows": obs_n,
            "evaluation_valid_rows": eval_total,
            "evaluation_distinct_keys": eval_distinct,
            "hll_cardinality_estimate_obs": round(hll.estimate_cardinality(), 2),
            "hll_rel_error_pct": round(100.0 * abs(hll.estimate_cardinality() - eval_distinct) / max(1, eval_distinct), 2),
            "obs_threshold": round(predictor.get_threshold(), 2),
            "eval_ground_truth_threshold": round(eval_threshold, 2),
            "true_heavy_count_eval": len(true_heavy_eval),
            "predicted_heavy_count": len(pred_set),
            "precision": pm.precision,
            "recall": pm.recall,
            "f1": pm.f1_score,
            "tp": pm.true_positives,
            "fp": pm.false_positives,
            "fn": pm.false_negatives,
            "top10_jaccard": j10,
            "sketch_memory_nominal_bytes": cms.memory_bytes() + hll.memory_bytes() + res.memory_bytes(),
            "adaptive_decision": {
                "bypass": decision.bypass,
                "skew_score": round(decision.skew_score, 4),
                "total_keys_salted": decision.total_keys_salted,
                "rationale": decision.rationale,
                "heavy_keys": decision.heavy_keys,
            },
            "top_predicted_keys": top_preds_info,
        }

        # Python partition-load simulation on the UNSEEN 80% evaluation split (NOT a Spark benchmark!)
        default_sim = simulate_partitions(eval_counter, set(), num_partitions, None, salt_factor)
        fixed_sim = simulate_partitions(eval_counter, pred_set, num_partitions, None, salt_factor)
        adaptive_sim = simulate_partitions(
            eval_counter,
            set() if decision.bypass else set(decision.heavy_keys.keys()),
            num_partitions,
            None if decision.bypass else decision.heavy_keys,
            salt_factor,
        )
        for sname, sim in [
            ("Default", default_sim),
            ("Fixed_Salting", fixed_sim),
            ("Adaptive_Salting", adaptive_sim),
        ]:
            sim_rows.append({
                "key_column": key_name,
                "strategy": sname,
                "execution_mode": "python_partition_simulation_not_spark",
                "num_partitions": num_partitions,
                "eval_rows": eval_total,
                "keys_salted": 0 if sname == "Default" else (len(pred_set) if sname == "Fixed_Salting" else decision.total_keys_salted),
                "max_load": sim["max_load"],
                "min_load": sim["min_load"],
                "mean_load": sim["mean_load"],
                "imbalance_ratio": sim["imbalance_ratio"],
                "load_cv": sim["load_cv"],
            })

    (out_dir / "sketch_prediction_results.json").write_text(
        json.dumps(prediction_results, indent=2), encoding="utf-8"
    )
    write_csv(out_dir / "partition_simulation_results.csv", sim_rows)

    total_elapsed = round(time.perf_counter() - t_start, 3)
    print(f"Done in {total_elapsed}s | total_rows={total_rows:,} | PU distinct={pu_summary['distinct_valid_keys']} (Gini={pu_summary['gini_coefficient']}) | DO distinct={do_summary['distinct_valid_keys']} (Gini={do_summary['gini_coefficient']})")
    return {"validation": validation, "distribution": dist_summary, "prediction": prediction_results, "simulation": sim_rows}


def main() -> None:
    ap = argparse.ArgumentParser(description="NYC Yellow Taxi Real-World Heavy-Key Experiment")
    ap.add_argument("--parquet", type=Path, default=PROJECT_ROOT / "data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet")
    ap.add_argument("--zones", type=Path, default=PROJECT_ROOT / "data/real_world/nyc_taxi/taxi_zone_lookup.csv")
    ap.add_argument("--out-dir", type=Path, default=PROJECT_ROOT / "results/real_world/nyc_taxi")
    ap.add_argument("--batch-size", type=int, default=100_000)
    ap.add_argument("--alpha", type=float, default=5.0)
    ap.add_argument("--sample-stride", type=int, default=5)
    ap.add_argument("--split-mode", choices=["stride", "hash"], default="stride")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    run_experiment(
        parquet_path=args.parquet,
        zone_csv_path=args.zones,
        out_dir=args.out_dir,
        batch_size=args.batch_size,
        alpha=args.alpha,
        sample_stride=args.sample_stride,
        split_mode=args.split_mode,
        seed=args.seed,
    )


if __name__ == "__main__":
    main()
