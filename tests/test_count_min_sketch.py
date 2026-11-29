"""Tests for Count-Min Sketch."""

from __future__ import annotations

import pytest

from src.python.sketches.count_min_sketch import CountMinSketch


class TestCountMinSketchConstruction:
    """Test CMS initialization and parameter validation."""

    def test_default_construction(self, cms: CountMinSketch) -> None:
        assert cms.width == 4096
        assert cms.depth == 5
        assert cms.total_count == 0

    def test_invalid_width(self) -> None:
        with pytest.raises(ValueError):
            CountMinSketch(width=0, depth=5)

    def test_invalid_depth(self) -> None:
        with pytest.raises(ValueError):
            CountMinSketch(width=100, depth=-1)


class TestCountMinSketchOperations:
    """Test CMS update and estimation."""

    def test_single_key(self, cms: CountMinSketch) -> None:
        for _ in range(100):
            cms.update("key_a")
        assert cms.estimate("key_a") >= 100  # never underestimates

    def test_never_underestimates(self, cms: CountMinSketch) -> None:
        keys = {"key_a": 500, "key_b": 50, "key_c": 5}
        for key, count in keys.items():
            cms.update(key, count)
        for key, count in keys.items():
            assert cms.estimate(key) >= count

    def test_total_count(self, cms: CountMinSketch) -> None:
        cms.update("a", 10)
        cms.update("b", 20)
        assert cms.total_count == 30

    def test_unseen_key(self, cms: CountMinSketch) -> None:
        cms.update("existing", 100)
        # Unseen key may have non-zero estimate due to collisions,
        # but should be much smaller than "existing"
        estimate = cms.estimate("never_seen")
        assert estimate >= 0  # basic sanity

    def test_deterministic(self) -> None:
        cms1 = CountMinSketch(width=256, depth=3, seed=99)
        cms2 = CountMinSketch(width=256, depth=3, seed=99)
        for key in ["a", "b", "c", "a", "a"]:
            cms1.update(key)
            cms2.update(key)
        assert cms1.estimate("a") == cms2.estimate("a")

    def test_memory_bytes(self, cms: CountMinSketch) -> None:
        mem = cms.memory_bytes()
        assert mem > 0
        # 4096 * 5 * 8 bytes (int64) = 163,840
        assert mem == 4096 * 5 * 8

