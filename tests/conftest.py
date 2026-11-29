"""Shared pytest fixtures for BD-06 tests."""

from __future__ import annotations

import pytest

from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler
from src.python.data_gen.zipf_generator import ZipfKeyGenerator


SEED = 42


@pytest.fixture
def cms() -> CountMinSketch:
    """A fresh Count-Min Sketch with default parameters."""
    return CountMinSketch(width=4096, depth=5, seed=SEED)


@pytest.fixture
def hll() -> HyperLogLog:
    """A fresh HyperLogLog with default parameters."""
    return HyperLogLog(precision=12, seed=SEED)


@pytest.fixture
def reservoir() -> ReservoirSampler:
    """A fresh Reservoir Sampler with default parameters."""
    return ReservoirSampler(size=1024, seed=SEED)


@pytest.fixture
def zipf_gen() -> ZipfKeyGenerator:
    """A Zipf key generator with moderate skew."""
    return ZipfKeyGenerator(num_distinct_keys=1000, zipf_s=1.0, seed=SEED)


@pytest.fixture
def small_zipf_gen() -> ZipfKeyGenerator:
    """A small Zipf key generator for fast unit tests."""
    return ZipfKeyGenerator(num_distinct_keys=100, zipf_s=1.5, seed=SEED)

