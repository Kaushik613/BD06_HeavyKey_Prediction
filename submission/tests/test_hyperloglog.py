"""Tests for HyperLogLog cardinality estimator."""

from __future__ import annotations

import pytest

from src.python.sketches.hyperloglog import HyperLogLog


class TestHyperLogLogConstruction:
    """Test HLL initialization and validation."""

    def test_default_construction(self, hll: HyperLogLog) -> None:
        assert hll.precision == 12
        assert hll.m == 4096

    def test_invalid_precision_low(self) -> None:
        with pytest.raises(ValueError):
            HyperLogLog(precision=3)

    def test_invalid_precision_high(self) -> None:
        with pytest.raises(ValueError):
            HyperLogLog(precision=19)


class TestHyperLogLogEstimation:
    """Test cardinality estimation accuracy."""

    def test_small_cardinality(self, hll: HyperLogLog) -> None:
        for i in range(100):
            hll.add(f"user_{i}")
        estimate = hll.estimate_cardinality()
        # Allow 20% error for small cardinalities
        assert 70 <= estimate <= 130, f"Expected ~100, got {estimate}"

    def test_medium_cardinality(self) -> None:
        hll = HyperLogLog(precision=14, seed=42)
        n = 10_000
        for i in range(n):
            hll.add(f"item_{i}")
        estimate = hll.estimate_cardinality()
        # Precision=14 → ~0.8% standard error, allow 10% margin
        assert 9_000 <= estimate <= 11_000, f"Expected ~{n}, got {estimate}"

    def test_duplicates_dont_increase_count(self, hll: HyperLogLog) -> None:
        for _ in range(1000):
            hll.add("same_key")
        estimate = hll.estimate_cardinality()
        assert estimate < 10, f"Expected ~1, got {estimate}"

    def test_deterministic(self) -> None:
        hll1 = HyperLogLog(precision=10, seed=99)
        hll2 = HyperLogLog(precision=10, seed=99)
        for i in range(500):
            hll1.add(f"k_{i}")
            hll2.add(f"k_{i}")
        assert hll1.estimate_cardinality() == hll2.estimate_cardinality()

    def test_memory_bytes(self, hll: HyperLogLog) -> None:
        # precision=12 → 4096 registers × 1 byte
        assert hll.memory_bytes() == 4096

