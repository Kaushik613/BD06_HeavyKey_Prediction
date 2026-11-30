"""Reservoir Sampling (Algorithm R) for uniform random sampling from a stream.

Maintains a fixed-size sample of k elements from a stream of unknown length,
where each element has an equal probability of being in the sample.

Reference:
    Vitter, "Random Sampling with a Reservoir" (1985).
"""

from __future__ import annotations

import random
from typing import Any


class ReservoirSampler:
    """Reservoir sampler using Vitter's Algorithm R.

    Parameters
    ----------
    size : int
        Maximum number of elements in the reservoir.
    seed : int
        Random seed for reproducibility.
    """

    def __init__(self, size: int = 1024, seed: int = 42) -> None:
        if size <= 0:
            raise ValueError("reservoir size must be a positive integer")
        self.size = size
        self.seed = seed
        self._rng = random.Random(seed)
        self.reservoir: list[Any] = []
        self.count: int = 0  # total elements seen

    def add(self, item: Any) -> None:
        """Add an element to the stream.

        If the reservoir is not full, the item is added directly.
        Otherwise, it replaces a random element with probability size/count.

        Parameters
        ----------
        item : Any
            The element to consider for the sample.
        """
        self.count += 1
        if len(self.reservoir) < self.size:
            self.reservoir.append(item)
        else:
            j = self._rng.randint(0, self.count - 1)
            if j < self.size:
                self.reservoir[j] = item

    def get_sample(self) -> list[Any]:
        """Return a copy of the current reservoir contents.

        Returns
        -------
        list[Any]
            The sampled elements.
        """
        return list(self.reservoir)

    def get_unique_sample(self) -> set[Any]:
        """Return the unique elements in the reservoir.

        Returns
        -------
        set[Any]
            Deduplicated sample (useful for candidate key generation).
        """
        return set(self.reservoir)

    def count_occurrences(self, item: Any) -> int:
        """Count how many times `item` appears in the reservoir.

        Parameters
        ----------
        item : Any
            The element to count.

        Returns
        -------
        int
            Number of occurrences in the reservoir.
        """
        return self.reservoir.count(item)

    def memory_bytes(self) -> int:
        """Approximate memory usage in bytes.

        This is a rough estimate — actual size depends on the item type.
        Assumes each item is a reference (8 bytes) plus a short string (~50 bytes).
        """
        avg_item_size = 58  # rough estimate for short string keys
        return len(self.reservoir) * avg_item_size

    def __repr__(self) -> str:
        return (
            f"ReservoirSampler(size={self.size}, seen={self.count}, "
            f"stored={len(self.reservoir)})"
        )

