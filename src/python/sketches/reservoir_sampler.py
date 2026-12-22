"""Reservoir Sampling (Vitter's Algorithm L) for uniform random sampling from a stream.

Maintains a fixed-size sample of k elements from a stream of unknown length,
where each element has an equal probability of being in the sample. Uses
geometric skip gaps to reduce RNG calls from O(N) (Algorithm R) to O(k log(N/k)).

Reference:
    Vitter, "Random Sampling with a Reservoir" (1985).
"""

from __future__ import annotations

import math
import random
from typing import Any, Iterable


class ReservoirSampler:
    """Reservoir sampler using Vitter's Algorithm L (1985).

    Algorithm L produces the exact same uniform sample distribution as
    Algorithm R while skipping geometrically distributed gaps in O(1) per
    skipped item, reducing RNG calls from O(N) to O(k log(N / k)).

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
        self._w: float = 0.0
        self._next_skip: int = 0

    def _init_algo_l(self) -> None:
        u = max(1e-16, self._rng.random())
        self._w = math.exp(math.log(u) / self.size)
        u2 = max(1e-16, self._rng.random())
        gap = math.floor(math.log(u2) / math.log(1.0 - self._w))
        self._next_skip = self.count + gap + 1

    def add(self, item: Any) -> None:
        """Add an element to the stream (exact uniform sampling via Algorithm L)."""
        self.count += 1
        res = self.reservoir
        size = self.size
        if len(res) < size:
            res.append(item)
            if len(res) == size:
                self._init_algo_l()
            return

        if self.count == self._next_skip:
            res[self._rng.randrange(size)] = item
            u = max(1e-16, self._rng.random())
            self._w *= math.exp(math.log(u) / size)
            u2 = max(1e-16, self._rng.random())
            gap = math.floor(math.log(u2) / math.log(1.0 - self._w))
            self._next_skip = self.count + gap + 1

    def add_batch(self, items: Iterable[Any]) -> None:
        """Add a batch of elements using Algorithm L with local bindings."""
        res = self.reservoir
        size = self.size
        rng_random = self._rng.random
        rng_randrange = self._rng.randrange
        log = math.log
        exp = math.exp
        floor = math.floor

        for item in items:
            self.count += 1
            if len(res) < size:
                res.append(item)
                if len(res) == size:
                    self._init_algo_l()
            elif self.count == self._next_skip:
                res[rng_randrange(size)] = item
                u = rng_random()
                if u <= 0.0:
                    u = 1e-16
                self._w *= exp(log(u) / size)
                u2 = rng_random()
                if u2 <= 0.0:
                    u2 = 1e-16
                self._next_skip = self.count + floor(log(u2) / log(1.0 - self._w)) + 1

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

