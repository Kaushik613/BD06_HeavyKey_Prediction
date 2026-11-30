"""Zipf-distributed key generator for skewed data experiments.

Generates a stream of keys following a Zipf distribution, which models the
power-law frequency distribution commonly seen in real-world data (web traffic,
word frequencies, database key access patterns).

The Zipf parameter `s` controls skew:
    s = 0.5 → mild skew (many keys have similar frequencies)
    s = 1.0 → moderate skew (Zipf's law)
    s = 1.5 → heavy skew
    s = 2.0 → extreme skew (a few keys dominate)
"""

from __future__ import annotations

from collections import Counter
from typing import Iterator

import numpy as np


class ZipfKeyGenerator:
    """Generate keys following a Zipf distribution.

    Parameters
    ----------
    num_distinct_keys : int
        Number of distinct keys (C). Keys are named "key_0" .. "key_{C-1}".
    zipf_s : float
        Zipf skew parameter. Must be > 0.
    seed : int
        Random seed for reproducibility.
    """

    def __init__(
        self,
        num_distinct_keys: int = 100_000,
        zipf_s: float = 1.0,
        seed: int = 42,
    ) -> None:
        if num_distinct_keys <= 0:
            raise ValueError("num_distinct_keys must be positive")
        if zipf_s <= 0:
            raise ValueError("zipf_s must be > 0")
        self.num_distinct_keys = num_distinct_keys
        self.zipf_s = zipf_s
        self.seed = seed
        self._rng = np.random.default_rng(seed)

        # Precompute Zipf probabilities
        ranks = np.arange(1, num_distinct_keys + 1, dtype=np.float64)
        weights = 1.0 / np.power(ranks, zipf_s)
        self._probabilities = weights / weights.sum()

    def generate(self, num_records: int) -> list[str]:
        """Generate a list of keys following the Zipf distribution.

        Parameters
        ----------
        num_records : int
            Number of records (keys) to generate.

        Returns
        -------
        list[str]
            List of key strings.
        """
        if num_records <= 0:
            return []
        indices = self._rng.choice(
            self.num_distinct_keys,
            size=num_records,
            p=self._probabilities,
        )
        return [f"key_{i}" for i in indices]

    def generate_stream(self, num_records: int, batch_size: int = 10_000) -> Iterator[list[str]]:
        """Generate keys in batches (for large datasets).

        Yields batches of keys to avoid loading everything into memory.

        Parameters
        ----------
        num_records : int
            Total number of records.
        batch_size : int
            Number of records per batch.

        Yields
        ------
        list[str]
            Batch of key strings.
        """
        remaining = num_records
        while remaining > 0:
            batch = min(batch_size, remaining)
            indices = self._rng.choice(
                self.num_distinct_keys,
                size=batch,
                p=self._probabilities,
            )
            yield [f"key_{i}" for i in indices]
            remaining -= batch

    def get_true_heavy_keys(
        self,
        num_records: int,
        threshold_multiplier: float = 5.0,
    ) -> set[str]:
        """Compute the ground-truth heavy keys from the theoretical distribution.

        A key is "heavy" if its expected frequency exceeds
        alpha * (N / C), where alpha is the threshold multiplier.

        This does NOT require generating data — it uses the precomputed
        probabilities.

        Parameters
        ----------
        num_records : int
            Total number of records (N).
        threshold_multiplier : float
            Multiplier (alpha) for the average frequency.

        Returns
        -------
        set[str]
            Set of keys whose expected frequency exceeds the threshold.
        """
        avg_freq = num_records / self.num_distinct_keys
        threshold = threshold_multiplier * avg_freq
        heavy = set()
        for i, prob in enumerate(self._probabilities):
            expected_freq = prob * num_records
            if expected_freq >= threshold:
                heavy.add(f"key_{i}")
        return heavy

    def get_exact_frequencies(self, keys: list[str]) -> Counter[str]:
        """Count exact frequencies from a generated key list.

        Parameters
        ----------
        keys : list[str]
            Generated key list.

        Returns
        -------
        Counter[str]
            Exact frequency counts.
        """
        return Counter(keys)

    def __repr__(self) -> str:
        return (
            f"ZipfKeyGenerator(C={self.num_distinct_keys}, "
            f"s={self.zipf_s}, seed={self.seed})"
        )

