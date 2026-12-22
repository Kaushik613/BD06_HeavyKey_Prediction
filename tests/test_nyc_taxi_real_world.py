"""Focused tests for the NYC Yellow Taxi real-world dataset integration."""
from __future__ import annotations

import csv
import json
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from experiments.real_world.nyc_taxi_experiment import (
    _is_valid_loc_id,
    compute_distribution_stats,
    gini_coefficient,
    load_zone_lookup,
    run_experiment,
)

ROOT = Path(__file__).resolve().parents[1]
REAL_PARQUET = ROOT / "data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet"
REAL_ZONES = ROOT / "data/real_world/nyc_taxi/taxi_zone_lookup.csv"


def test_gini_coefficient_uniform_vs_skewed() -> None:
    assert gini_coefficient([]) == 0.0
    assert abs(gini_coefficient([100, 100, 100, 100])) < 1e-6
    assert gini_coefficient([1, 1, 1, 1000]) > 0.7


def test_valid_location_id_bounds() -> None:
    assert _is_valid_loc_id(1) is True
    assert _is_valid_loc_id(265) is True
    assert _is_valid_loc_id(0) is False
    assert _is_valid_loc_id(266) is False
    assert _is_valid_loc_id(-5) is False
    assert _is_valid_loc_id(None) is False


def test_real_zone_lookup_csv_valid() -> None:
    if not REAL_ZONES.exists():
        pytest.skip("Real taxi_zone_lookup.csv not present")
    lookup, stats = load_zone_lookup(REAL_ZONES)
    assert stats["total_rows"] == 265
    assert stats["unique_location_ids"] == 265
    assert stats["missing_location_id_rows"] == 0
    assert stats["duplicate_location_ids"] == []
    assert lookup["237"]["Borough"] == "Manhattan"


def test_synthetic_parquet_null_and_invalid_handling(tmp_path: Path) -> None:
    """Verify batch reader, null handling, invalid key filtering, and sketch outputs."""
    pu_vals = [237] * 500 + [236] * 300 + [10] * 10 + [None, 0, 999]
    do_vals = [161] * 400 + [142] * 250 + [20] * 10 + [None, -1, 300]
    n = len(pu_vals)
    # Pad shorter list to equal length
    do_vals.extend([20] * (n - len(do_vals)))

    table = pa.table({"PULocationID": pa.array(pu_vals, type=pa.int32()), "DOLocationID": pa.array(do_vals, type=pa.int32())})
    pq_path = tmp_path / "sample.parquet"
    pq.write_table(table, pq_path)

    zones_path = tmp_path / "zones.csv"
    with open(zones_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        w.writerow([237, "Manhattan", "UES South", "Yellow Zone"])
        w.writerow([236, "Manhattan", "UES North", "Yellow Zone"])
        w.writerow([161, "Manhattan", "Midtown Center", "Yellow Zone"])
        w.writerow([142, "Manhattan", "Lincoln Square", "Yellow Zone"])

    out_dir = tmp_path / "out"
    res = run_experiment(pq_path, zones_path, out_dir, batch_size=200, alpha=2.0, sample_stride=2, seed=7)

    assert res["validation"]["counted_num_rows"] == n
    assert res["validation"]["null_counts_checked_cols"]["PULocationID"] == 1
    assert res["validation"]["pu_invalid_location_ids"] == 2
    assert res["validation"]["do_invalid_location_ids"] == 2
    assert (out_dir / "dataset_validation.json").exists()
    assert (out_dir / "sketch_prediction_results.json").exists()
    assert (out_dir / "partition_simulation_results.csv").exists()

    # Check reproducibility of saved JSON
    saved = json.loads((out_dir / "key_distribution_summary.json").read_text(encoding="utf-8"))
    assert saved["PULocationID"]["valid_records"] == n - 3


def test_real_parquet_metadata_readable() -> None:
    if not REAL_PARQUET.exists():
        pytest.skip("Real yellow_tripdata_2026-10.parquet not present")
    pf = pq.ParquetFile(REAL_PARQUET)
    assert pf.metadata.num_rows == 4_366_094
    assert "PULocationID" in pf.schema_arrow.names
    assert "DOLocationID" in pf.schema_arrow.names


def test_deterministic_cms_and_hll_hashes_across_processes() -> None:
    """Verify CMS and HLL produce identical hashes/estimates across separate processes."""
    import os
    import subprocess
    import sys

    snippet = (
        "from src.python.sketches.count_min_sketch import CountMinSketch; "
        "from src.python.sketches.hyperloglog import HyperLogLog; "
        "cms = CountMinSketch(width=1024, depth=4, seed=42); "
        "hll = HyperLogLog(precision=10, seed=42); "
        "keys = ['237']*20 + ['236']*10 + [str(i) for i in range(100)]; "
        "cms.update_batch(keys); hll.add_batch(keys); "
        "print(cms._hash_pair('237'), cms._hash('237', 2), hll._hash('237'), "
        "cms.estimate('237'), round(hll.estimate_cardinality(), 6))"
    )
    env1 = {**os.environ, "PYTHONHASHSEED": "101"}
    env2 = {**os.environ, "PYTHONHASHSEED": "99999"}
    out1 = subprocess.check_output([sys.executable, "-c", snippet], env=env1, cwd=str(ROOT)).decode().strip()
    out2 = subprocess.check_output([sys.executable, "-c", snippet], env=env2, cwd=str(ROOT)).decode().strip()
    assert out1 == out2, f"Non-deterministic across PYTHONHASHSEED: {out1!r} != {out2!r}"


def test_split_modes_zero_overlap_and_seed_behavior() -> None:
    """Every row goes to exactly one split; same seed matches, different seeds differ."""
    from experiments.real_world.nyc_taxi_experiment import _is_observation_row

    n = 1000
    s_obs = {i for i in range(n) if _is_observation_row(i, 5, "stride", seed=42)}
    s_eval = {i for i in range(n) if not _is_observation_row(i, 5, "stride", seed=42)}
    assert s_obs.isdisjoint(s_eval)
    assert len(s_obs) + len(s_eval) == n

    h_obs_1 = {i for i in range(n) if _is_observation_row(i, 5, "hash", seed=42)}
    h_obs_2 = {i for i in range(n) if _is_observation_row(i, 5, "hash", seed=42)}
    h_obs_diff = {i for i in range(n) if _is_observation_row(i, 5, "hash", seed=99)}
    h_eval_1 = {i for i in range(n) if not _is_observation_row(i, 5, "hash", seed=42)}

    assert h_obs_1.isdisjoint(h_eval_1)
    assert len(h_obs_1) + len(h_eval_1) == n
    assert h_obs_1 == h_obs_2
    assert h_obs_1 != h_obs_diff


def test_exact_precision_recall_f1_metrics() -> None:
    """Verify exact P, R, F1, and Top-K Jaccard on a small known fixture."""
    from src.python.evaluation.metrics import compute_precision_recall, top_k_overlap

    pred = {"237", "236", "161", "999"}  # 3 TP, 1 FP
    true = {"237", "236", "161", "132", "142"}  # 3 TP, 2 FN
    m = compute_precision_recall(pred, true)
    assert m.true_positives == 3
    assert m.false_positives == 1
    assert m.false_negatives == 2
    assert m.precision == 0.75
    assert m.recall == 0.6
    assert m.f1_score == round(2 * 0.75 * 0.6 / (0.75 + 0.6), 4)
    assert top_k_overlap(list(pred), list(true)) == round(3 / 6, 4)


def test_no_evaluation_leakage_into_prediction_or_salting(tmp_path: Path) -> None:
    """Heavy keys present ONLY in evaluation rows must never be predicted or salted."""
    pu_vals: list[int] = []
    do_vals: list[int] = []
    # For stride=2: even indices -> observation (only 1..20 uniform);
    # odd indices -> evaluation (key 237 massively heavy ONLY in eval!).
    for i in range(2000):
        if i % 2 == 0:
            k = (i // 2) % 20 + 1
            pu_vals.append(k)
            do_vals.append(k)
        else:
            pu_vals.append(237)
            do_vals.append(237)

    table = pa.table({"PULocationID": pa.array(pu_vals, type=pa.int32()), "DOLocationID": pa.array(do_vals, type=pa.int32())})
    pq_path = tmp_path / "leak_test.parquet"
    pq.write_table(table, pq_path)

    zones_path = tmp_path / "zones.csv"
    with open(zones_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        for z in range(1, 21):
            w.writerow([z, "Manhattan", f"Zone {z}", "Yellow Zone"])
        w.writerow([237, "Manhattan", "UES South", "Yellow Zone"])

    out_dir = tmp_path / "out_leak"
    res = run_experiment(
        pq_path, zones_path, out_dir,
        batch_size=500, alpha=3.0, sample_stride=2, split_mode="stride", seed=42,
    )
    pu_res = res["prediction"]["keys"]["PULocationID"]
    pred_keys = {p["key"] for p in pu_res["top_predicted_keys"]}
    salted_keys = set(pu_res["adaptive_decision"]["heavy_keys"].keys())
    assert "237" not in pred_keys
    assert "237" not in salted_keys
