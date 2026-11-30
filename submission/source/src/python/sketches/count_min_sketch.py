"""Count-Min Sketch for frequency estimation.

A probabilistic data structure that estimates the frequency of elements in a
data stream. It only overestimates — never underestimates — the true count.

Error guarantee:
    With probability >= 1 - delta, estimate f_hat(x) <= f(x) + epsilon * N
    where epsilon = e / width, delta = (1/e)^depth, N = total count.

Reference:
    Cormode & Muthukrishnan, "An Improved Data Stream Summary:
    The Count-Min Sketch and its Applications" (2005).
"""

from __future__ import annotations

import numpy as np

try:
    import mmh3
    _HAS_MMH3 = True
except ImportError:
    _HAS_MMH3 = False


class CountMinSketch:
    """Count-Min Sketch for streaming frequency estimation.

    Parameters
    ----------
    width : int
        Number of counters per row. Larger → lower error (epsilon = e/width).
    depth : int
        Number of hash functions / rows. Larger → higher confidence
        (delta = (1/e)^depth).
    seed : int
        Base seed for deterministic hash functions.
    """

    def __init__(self, width: int = 4096, depth: int = 5, seed: int = 42) -> None:
        if width <= 0 or depth <= 0:
            raise ValueError("width and depth must be positive integers")
        self.width = width
        self.depth = depth
        self.seed = seed
        self.table: np.ndarray = np.zeros((depth, width), dtype=np.int64)
        self.total_count: int = 0

    def _hash(self, key: str, i: int) -> int:
        """Hash a key for the i-th row.

        Uses MurmurHash3 if available, otherwise falls back to Python's
        built-in hash with seed mixing (less uniform but functional).
        """
        if _HAS_MMH3:
            return mmh3.hash(key, seed=self.seed + i, signed=False) % self.width
        # Fallback: combine key with row index and seed
        h = hash((key, self.seed + i))
        return h % self.width

    def update(self, key: str, count: int = 1) -> None:
        """Add `count` occurrences of `key` to the sketch.

        Parameters
        ----------
        key : str
            The element to count.
        count : int
            Number of occurrences to add (default 1).
        """
        for i in range(self.depth):
            j = self._hash(key, i)
            self.table[i, j] += count
        self.total_count += count

    def estimate(self, key: str) -> int:
        """Return the estimated frequency of `key`.

        The estimate is the minimum across all rows, which minimizes
        overestimation from hash collisions.

        Returns
        -------
        int
            Estimated count (always >= true count, never negative).
        """
        estimates = [self.table[i, self._hash(key, i)] for i in range(self.depth)]
        return int(min(estimates))

    def memory_bytes(self) -> int:
        """Return the approximate memory usage of the sketch in bytes."""
        return self.table.nbytes

    def __repr__(self) -> str:
        return (
            f"CountMinSketch(width={self.width}, depth={self.depth}, "
            f"total_count={self.total_count}, memory={self.memory_bytes()} bytes)"
        )

