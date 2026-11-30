"""Tests for the Heavy-Key Predictor."""

from __future__ import annotations

import pytest

from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor, HeavyKeyResult


SEED = 42


def _build_sketches_from_keys(keys: list[str]) -> tuple[CountMinSketch, HyperLogLog, ReservoirSampler]:
    """Helper: feed a list of keys into all three sketches."""
    cms = CountMinSketch(width=4096, depth=5, seed=SEED)
    hll = HyperLogLog(precision=12, seed=SEED)
    res = ReservoirSampler(size=1024, seed=SEED)
    for key in keys:
        cms.update(key)
        hll.add(key)
        res.add(key)
    return cms, hll, res


class TestHeavyKeyPredictor:
    """Test the prediction pipeline."""

    def test_empty_stream(self) -> None:
        cms, hll, res = _build_sketches_from_keys([])
        predictor = HeavyKeyPredictor(cms, hll, res)
        assert predictor.predict() == []

    def test_uniform_no_heavy_keys(self) -> None:
        """With uniform distribution, no key should be predicted as heavy."""
        keys = [f"key_{i}" for i in range(1000) for _ in range(10)]
        cms, hll, res = _build_sketches_from_keys(keys)
        predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=5.0)
        results = predictor.predict()
        # With uniform data and alpha=5, no key's frequency (10) should be
        # 5x the average (10). Expect no or very few false positives.
        assert len(results) <= 5, f"Too many false positives: {len(results)}"

    def test_skewed_detects_heavy_key(self) -> None:
        """A very heavy key should be detected."""
        keys = []
        # 1 heavy key appearing 5000 times
        keys.extend(["heavy_key"] * 5000)
        # 99 normal keys appearing 50 times each
        for i in range(99):
            keys.extend([f"normal_{i}"] * 50)
        # Total: 5000 + 4950 = 9950, avg ≈ 99.5, threshold(α=5) ≈ 497.5
        cms, hll, res = _build_sketches_from_keys(keys)
        predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=5.0)
        results = predictor.predict()
        predicted_keys = {r.key for r in results}
        assert "heavy_key" in predicted_keys, f"Heavy key not detected! Got: {predicted_keys}"

    def test_confidence_scores_bounded(self) -> None:
        keys = ["key_a"] * 1000 + ["key_b"] * 10
        cms, hll, res = _build_sketches_from_keys(keys)
        predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=2.0)
        results = predictor.predict()
        for r in results:
            assert 0.0 <= r.confidence_score <= 1.0

    def test_results_sorted_by_confidence(self) -> None:
        keys = ["key_a"] * 500 + ["key_b"] * 300 + ["key_c"] * 10
        cms, hll, res = _build_sketches_from_keys(keys)
        predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=2.0)
        results = predictor.predict()
        scores = [r.confidence_score for r in results]
        assert scores == sorted(scores, reverse=True)

    def test_get_threshold(self) -> None:
        keys = ["x"] * 100
        cms, hll, res = _build_sketches_from_keys(keys)
        predictor = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=5.0)
        threshold = predictor.get_threshold()
        assert threshold > 0

