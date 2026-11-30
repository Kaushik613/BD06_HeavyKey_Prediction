"""Unit tests for the BPAG approximation module."""

from __future__ import annotations

import pytest

from src.python.bpag.bpag_partitioner import BPAGPartitioner
from src.python.data_gen.zipf_generator import ZipfKeyGenerator


class TestBPAGValidation:
    """Validate parameter checks."""

    def test_invalid_partitions(self) -> None:
        with pytest.raises(ValueError):
            BPAGPartitioner(num_partitions=0)

    def test_invalid_sample_step(self) -> None:
        with pytest.raises(ValueError):
            BPAGPartitioner(num_partitions=4, sample_step=0)

    def test_invalid_max_sample_size(self) -> None:
        with pytest.raises(ValueError):
            BPAGPartitioner(num_partitions=4, max_sample_size=-5)

    def test_invalid_threshold_ratio(self) -> None:
        with pytest.raises(ValueError):
            BPAGPartitioner(num_partitions=4, hwk_threshold_ratio=0.0)


class TestBPAGBehavior:
    """Validate sampling, HWKP/LWKP classification, and load balancing."""

    def test_empty_input(self) -> None:
        bpag = BPAGPartitioner(num_partitions=4)
        assignments, plan = bpag.partition_records([])
        assert assignments == []
        assert plan.sample_size == 0
        assert len(plan.hwk_keys) == 0

    def test_small_input(self) -> None:
        bpag = BPAGPartitioner(num_partitions=4, sample_step=2)
        keys = ["a", "b", "c"]
        assignments, plan = bpag.partition_records(keys)
        assert len(assignments) == 3
        assert all(0 <= p < 4 for p in assignments)
        assert plan.sample_size >= 1

    def test_all_duplicate_keys_dispersed_across_partitions(self) -> None:
        bpag = BPAGPartitioner(num_partitions=4, sample_step=1, hwk_threshold_ratio=0.5)
        keys = ["hot_key"] * 40
        loads, plan = bpag.partition_loads(keys)
        assert "hot_key" in plan.hwk_keys
        assert sum(loads) == 40
        # All 4 partitions should receive equal or near-equal share
        assert max(loads) == 10
        assert min(loads) == 10

    def test_uniform_input_no_hwk(self) -> None:
        bpag = BPAGPartitioner(num_partitions=8, sample_step=1, hwk_threshold_ratio=2.0)
        keys = [f"k_{i}" for i in range(200) for _ in range(3)]
        loads, plan = bpag.partition_loads(keys)
        assert len(plan.hwk_keys) == 0
        assert sum(loads) == 600

    def test_skewed_zipf_reduces_max_partition_load(self) -> None:
        gen = ZipfKeyGenerator(num_distinct_keys=500, zipf_s=1.5, seed=42)
        keys = gen.generate(10_000)

        # Standard hash partitioner baseline
        hash_loads = [0] * 8
        for k in keys:
            hash_loads[BPAGPartitioner._stable_hash(k) % 8] += 1

        bpag = BPAGPartitioner(num_partitions=8, max_sample_size=1024, hwk_threshold_ratio=2.0, seed=42)
        bpag_loads, plan = bpag.partition_loads(keys)

        assert len(plan.hwk_keys) > 0
        assert sum(bpag_loads) == 10_000
        assert max(bpag_loads) < max(hash_loads)

    def test_boundary_single_partition(self) -> None:
        bpag = BPAGPartitioner(num_partitions=1)
        loads, _ = bpag.partition_loads(["a", "b", "a"])
        assert loads == [3]

    def test_deterministic_reproducibility(self) -> None:
        gen = ZipfKeyGenerator(num_distinct_keys=200, zipf_s=1.2, seed=7)
        keys = gen.generate(2000)
        p1 = BPAGPartitioner(num_partitions=6, seed=99)
        p2 = BPAGPartitioner(num_partitions=6, seed=99)
        a1, plan1 = p1.partition_records(keys)
        a2, plan2 = p2.partition_records(keys)
        assert a1 == a2
        assert plan1.hwk_keys == plan2.hwk_keys

