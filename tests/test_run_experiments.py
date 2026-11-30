"""Tests for the Python experiment pipeline runner."""

from __future__ import annotations

from experiments.run_experiments import DEFAULTS, run_one


def test_run_one_preserves_hll_precision_and_prediction_precision() -> None:
    """Ensure HLL precision parameter is not overwritten by prediction precision."""
    row = run_one(n=1000, distinct=100, skew=1.0, seed=42, params=DEFAULTS.copy())
    assert row["hll_precision"] == DEFAULTS["precision"]
    assert 0.0 <= row["precision"] <= 1.0
    assert 0.0 <= row["recall"] <= 1.0
    assert 0.0 <= row["f1"] <= 1.0
    assert row["records"] == 1000
    assert row["distinct_keys"] == 100

