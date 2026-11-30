#!/usr/bin/env python3
"""Scaled TPC-DS Experiment (SF=0.1) with Controlled Zipf Skew & Optimized Sketches.

Generates TPC-DS tables at SF=0.1 (~288,000 store_sales rows, ~1,800 items,
~10,000 customers) using DuckDB dsdgen, injects controlled Zipf skew into
ss_item_sk, and evaluates:
  - W1: Group-By aggregation (ss_item_sk, SUM(ss_quantity))
  - W2: Two-way join (store_sales ⋈ item)
  - W3: Multi-way join (store_sales ⋈ item ⋈ customer)

Compares Default vs. Predictor-Salted vs. Oracle-Salted, and measures
optimized Python scan overhead against a fair dict-loop baseline.

Outputs:
  experiments/final_optimization/tpcds_sf01_results.csv
"""
from __future__ import annotations

import csv
import hashlib
import statistics
import sys
import time
from collections import Counter
from pathlib import Path

import duckdb
import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.salting.salting_strategy import SaltingStrategy
from src.python.evaluation.metrics import compute_precision_recall

OUT_DIR = Path(__file__).resolve().parent
CSV_PATH = OUT_DIR / "tpcds_sf01_results.csv"

NUM_PARTITIONS = 8
SALT_FACTOR = 8
ALPHA = 5.0
CMS_WIDTH = 4096
CMS_DEPTH = 5
HLL_PRECISION = 12
RESERVOIR_SIZE = 1024
SKEWS = [0.5, 1.0, 1.5, 2.0]
SEED = 42
SCALE_FACTOR = 0.1


def _hash_partition(key: str, num_partitions: int) -> int:
    h = int(hashlib.md5(key.encode()).hexdigest(), 16)
    return h % num_partitions


def inject_zipf_skew(item_sks: list[int], zipf_s: float, seed: int) -> list[str]:
    rng = np.random.default_rng(seed)
    distinct_sks = sorted(set(item_sks))
    n_distinct = len(distinct_sks)
    n = len(item_sks)
    ranks = np.arange(1, n_distinct + 1, dtype=np.float64)
    probs = ranks ** (-zipf_s)
    probs /= probs.sum()
    indices = rng.choice(n_distinct, size=n, p=probs)
    return [str(distinct_sks[i]) for i in indices]


def partition_and_measure(keys: list[str], heavy_set: set[str] | None = None) -> dict:
    if heavy_set:
        salter = SaltingStrategy(heavy_set, salt_factor=SALT_FACTOR, seed=SEED)
        effective_keys = salter.salt_batch(keys)
    else:
        effective_keys = keys

    loads = [0] * NUM_PARTITIONS
    for k in effective_keys:
        loads[_hash_partition(k, NUM_PARTITIONS)] += 1

    max_load = max(loads)
    mean_load = len(keys) / NUM_PARTITIONS
    stdev = statistics.stdev(loads) if len(loads) > 1 else 0.0
    return {
        "max_load": max_load,
        "min_load": min(loads),
        "imbalance": round(max_load / mean_load, 4) if mean_load > 0 else 0.0,
        "load_cv": round(stdev / mean_load, 4) if mean_load > 0 else 0.0,
    }


def main() -> None:
    print("=" * 65)
    print(f"TPC-DS Scaled Experiment (SF={SCALE_FACTOR})")
    print("=" * 65)

    con = duckdb.connect(":memory:")
    con.execute("INSTALL tpcds; LOAD tpcds;")
    t_gen = time.perf_counter()
    con.execute(f"CALL dsdgen(sf={SCALE_FACTOR});")
    print(f"DuckDB dsdgen(sf={SCALE_FACTOR}) completed in {time.perf_counter() - t_gen:.2f}s")

    rows_ss = con.execute(
        "SELECT ss_item_sk, ss_customer_sk, COALESCE(ss_quantity, 1) FROM store_sales WHERE ss_item_sk IS NOT NULL"
    ).fetchall()
    n_items = con.execute("SELECT COUNT(*) FROM item").fetchone()[0]
    n_custs = con.execute("SELECT COUNT(*) FROM customer").fetchone()[0]
    con.close()

    item_sks = [r[0] for r in rows_ss]
    cust_sks = [str(r[1]) if r[1] is not None else "0" for r in rows_ss]
    print(f"Loaded store_sales={len(rows_ss):,} rows, item={n_items:,}, customer={n_custs:,}")

    results = []
    for skew in SKEWS:
        seed = SEED + int(skew * 100)
        skewed_keys = inject_zipf_skew(item_sks, skew, seed)
        exact = Counter(skewed_keys)
        n_distinct = len(exact)
        threshold = ALPHA * (len(skewed_keys) / n_distinct)
        true_heavy = {k for k, c in exact.items() if c >= threshold}

        # Fair baseline: dict.get loop
        freq: dict[str, int] = {}
        t0 = time.perf_counter_ns()
        for k in skewed_keys:
            freq[k] = freq.get(k, 0) + 1
        base_s = (time.perf_counter_ns() - t0) / 1e9

        # Optimized sketch batch scan
        cms = CountMinSketch(width=CMS_WIDTH, depth=CMS_DEPTH, seed=seed)
        hll = HyperLogLog(precision=HLL_PRECISION, seed=seed)
        res = ReservoirSampler(size=RESERVOIR_SIZE, seed=seed)
        t1 = time.perf_counter_ns()
        cms.update_batch(skewed_keys)
        hll.add_batch(skewed_keys)
        res.add_batch(skewed_keys)
        sketch_s = (time.perf_counter_ns() - t1) / 1e9

        overhead_pct = ((sketch_s - base_s) / base_s * 100.0) if base_s > 0 else 0.0

        preds = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=ALPHA).predict()
        pred_heavy = {p.key for p in preds}
        m = compute_precision_recall(pred_heavy, true_heavy)

        # W1: Group-By, W2: Two-Way Join (item_sk), W3: Multi-Way Join (item_sk + cust_sk)
        for workload, keys_w in [
            ("W1_GroupBy", skewed_keys),
            ("W2_TwoWayJoin", skewed_keys),
            ("W3_MultiWayJoin", [f"{a}|{b}" for a, b in zip(skewed_keys, cust_sks)]),
        ]:
            # For W3, true/pred heavy on composite key or item_sk prefix
            if workload == "W3_MultiWayJoin":
                # Salt by item_sk prefix if heavy
                w3_def = partition_and_measure(keys_w, None)
                # Salting item_sk component
                salter = SaltingStrategy(pred_heavy, salt_factor=SALT_FACTOR, seed=SEED)
                salted_w3 = [f"{salter.salt_key(a)}|{b}" for a, b in zip(skewed_keys, cust_sks)]
                loads_s = [0] * NUM_PARTITIONS
                for kw in salted_w3:
                    loads_s[_hash_partition(kw, NUM_PARTITIONS)] += 1
                max_l = max(loads_s)
                mean_l = len(salted_w3) / NUM_PARTITIONS
                cv_s = statistics.stdev(loads_s) / mean_l
                w3_pred = {"max_load": max_l, "imbalance": round(max_l / mean_l, 4), "load_cv": round(cv_s, 4)}
                oracle_salter = SaltingStrategy(true_heavy, salt_factor=SALT_FACTOR, seed=SEED)
                salted_o = [f"{oracle_salter.salt_key(a)}|{b}" for a, b in zip(skewed_keys, cust_sks)]
                loads_o = [0] * NUM_PARTITIONS
                for kw in salted_o:
                    loads_o[_hash_partition(kw, NUM_PARTITIONS)] += 1
                max_o = max(loads_o)
                cv_o = statistics.stdev(loads_o) / mean_l
                w3_ora = {"max_load": max_o, "imbalance": round(max_o / mean_l, 4), "load_cv": round(cv_o, 4)}
                strat_map = [("Default", w3_def), ("Predictor-Salted", w3_pred), ("Oracle-Salted", w3_ora)]
            else:
                strat_map = [
                    ("Default", partition_and_measure(keys_w, None)),
                    ("Predictor-Salted", partition_and_measure(keys_w, pred_heavy)),
                    ("Oracle-Salted", partition_and_measure(keys_w, true_heavy)),
                ]

            for strat_name, stats in strat_map:
                results.append({
                    "scale_factor": SCALE_FACTOR,
                    "store_sales_rows": len(rows_ss),
                    "skew": skew,
                    "workload": workload,
                    "strategy": strat_name,
                    "precision": m.precision,
                    "recall": m.recall,
                    "f1": m.f1_score,
                    "max_load": stats["max_load"],
                    "imbalance": stats["imbalance"],
                    "load_cv": stats["load_cv"],
                    "baseline_s": round(base_s, 5),
                    "sketch_s": round(sketch_s, 5),
                    "scan_overhead_pct": round(overhead_pct, 2),
                })

        print(f"s={skew}: rows={len(rows_ss):,} | F1={m.f1_score:.3f} | base={base_s:.4f}s sketch={sketch_s:.4f}s ({overhead_pct:.1f}%)")

    with open(CSV_PATH, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(results[0].keys()))
        writer.writeheader()
        writer.writerows(results)
    print(f"\n✓ Saved: {CSV_PATH}")


if __name__ == "__main__":
    main()
