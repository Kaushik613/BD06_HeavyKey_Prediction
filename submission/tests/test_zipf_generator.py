"""Tests for the Zipf key generator."""

from __future__ import annotations

import pytest

from src.python.data_gen.zipf_generator import ZipfKeyGenerator


class TestZipfGeneratorConstruction:
    """Test initialization and validation."""

    def test_default_construction(self, zipf_gen: ZipfKeyGenerator) -> None:
        assert zipf_gen.num_distinct_keys == 1000
        assert zipf_gen.zipf_s == 1.0

    def test_invalid_keys(self) -> None:
        with pytest.raises(ValueError):
            ZipfKeyGenerator(num_distinct_keys=0)

    def test_invalid_skew(self) -> None:
        with pytest.raises(ValueError):
            ZipfKeyGenerator(zipf_s=0.0)


class TestZipfGeneratorOutput:
    """Test data generation correctness."""

    def test_generates_correct_count(self, zipf_gen: ZipfKeyGenerator) -> None:
        keys = zipf_gen.generate(1000)
        assert len(keys) == 1000

    def test_generates_zero_records(self, zipf_gen: ZipfKeyGenerator) -> None:
        keys = zipf_gen.generate(0)
        assert keys == []

    def test_keys_in_expected_range(self, zipf_gen: ZipfKeyGenerator) -> None:
        keys = zipf_gen.generate(500)
        for key in keys:
            assert key.startswith("key_")
            idx = int(key.split("_")[1])
            assert 0 <= idx < 1000

    def test_deterministic(self) -> None:
        gen1 = ZipfKeyGenerator(num_distinct_keys=100, zipf_s=1.0, seed=42)
        gen2 = ZipfKeyGenerator(num_distinct_keys=100, zipf_s=1.0, seed=42)
        assert gen1.generate(500) == gen2.generate(500)

    def test_skew_affects_distribution(self) -> None:
        """Higher skew should concentrate more records on fewer keys."""
        low_skew = ZipfKeyGenerator(num_distinct_keys=100, zipf_s=0.5, seed=42)
        high_skew = ZipfKeyGenerator(num_distinct_keys=100, zipf_s=2.0, seed=42)
        low_keys = low_skew.generate(10000)
        high_keys = high_skew.generate(10000)
        low_top1_count = low_keys.count("key_0")
        high_top1_count = high_keys.count("key_0")
        assert high_top1_count > low_top1_count

    def test_stream_generation(self, zipf_gen: ZipfKeyGenerator) -> None:
        total = 0
        for batch in zipf_gen.generate_stream(2500, batch_size=1000):
            assert len(batch) <= 1000
            total += len(batch)
        assert total == 2500

    def test_true_heavy_keys(self, small_zipf_gen: ZipfKeyGenerator) -> None:
        heavy = small_zipf_gen.get_true_heavy_keys(10000, threshold_multiplier=5.0)
        # With 100 keys and s=1.5, some keys should be heavy at α=5
        assert len(heavy) > 0
        assert all(k.startswith("key_") for k in heavy)
        # The heaviest key (key_0) should always be heavy
        assert "key_0" in heavy

