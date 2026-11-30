"""Tests for Reservoir Sampler."""

from __future__ import annotations

import pytest

from src.python.sketches.reservoir_sampler import ReservoirSampler


class TestReservoirSamplerConstruction:
    """Test initialization and validation."""

    def test_default_construction(self, reservoir: ReservoirSampler) -> None:
        assert reservoir.size == 1024
        assert reservoir.count == 0
        assert len(reservoir.reservoir) == 0

    def test_invalid_size(self) -> None:
        with pytest.raises(ValueError):
            ReservoirSampler(size=0)


class TestReservoirSamplerOperations:
    """Test sampling behavior."""

    def test_fills_up(self, reservoir: ReservoirSampler) -> None:
        for i in range(500):
            reservoir.add(f"item_{i}")
        assert len(reservoir.reservoir) == 500
        assert reservoir.count == 500

    def test_capped_at_size(self, reservoir: ReservoirSampler) -> None:
        for i in range(5000):
            reservoir.add(f"item_{i}")
        assert len(reservoir.reservoir) == reservoir.size
        assert reservoir.count == 5000

    def test_heavy_key_overrepresented(self) -> None:
        """A key that appears 90% of the time should dominate the reservoir."""
        rs = ReservoirSampler(size=100, seed=42)
        for i in range(10000):
            if i % 10 == 0:
                rs.add("rare")
            else:
                rs.add("heavy")
        heavy_count = rs.count_occurrences("heavy")
        # Heavy key should appear roughly 90 times in a size-100 reservoir
        assert heavy_count >= 70, f"Expected heavy to dominate, got {heavy_count}"

    def test_deterministic(self) -> None:
        rs1 = ReservoirSampler(size=50, seed=42)
        rs2 = ReservoirSampler(size=50, seed=42)
        for i in range(1000):
            rs1.add(f"item_{i}")
            rs2.add(f"item_{i}")
        assert rs1.get_sample() == rs2.get_sample()

    def test_get_unique_sample(self) -> None:
        rs = ReservoirSampler(size=100, seed=42)
        for _ in range(50):
            rs.add("aaa")
            rs.add("bbb")
        unique = rs.get_unique_sample()
        assert unique == {"aaa", "bbb"}

