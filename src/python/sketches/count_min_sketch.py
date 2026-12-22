"""Count-Min Sketch for frequency estimation.

A probabilistic data structure that estimates the frequency of elements in a
data stream. It only overestimates — never underestimates — the true count.

Error guarantee:
    With probability >= 1 - delta, estimate f_hat(x) <= f(x) + epsilon * N
    where epsilon = e / width, delta = (1/e)^depth, N = total count.

Uses Kirsch-Mitzenmacher double hashing (single mmh3.hash64 call → h1 + i*h2)
for O(1) hash calls per key regardless of depth, and native Python lists for
scalar updates without NumPy boxing overhead.

Reference:
    Cormode & Muthukrishnan, "An Improved Data Stream Summary:
    The Count-Min Sketch and its Applications" (2005).
    Kirsch & Mitzenmacher, "Less Hashing, Same Performance" (2006).
"""

from __future__ import annotations

import hashlib
from typing import Iterable

import numpy as np

try:
    import mmh3
    _HAS_MMH3 = True
except ImportError:
    _HAS_MMH3 = False


class CountMinSketch:
    """Count-Min Sketch for streaming frequency estimation.

    Internally uses native Python ``list[list[int]]`` rows for fast scalar
    updates and Kirsch-Mitzenmacher double hashing to reduce hash calls from
    *depth* per key to exactly one ``mmh3.hash64`` call.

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
        # Native Python lists avoid NumPy scalar boxing in hot loops
        self._rows: list[list[int]] = [[0] * width for _ in range(depth)]
        self.total_count: int = 0
        # Power-of-2 bitmask for fast modulo when width is a power of 2
        self._use_mask = (width & (width - 1)) == 0
        self._mask = width - 1 if self._use_mask else 0

    # ------------------------------------------------------------------
    # Backward-compatible `table` property
    # ------------------------------------------------------------------
    @property
    def table(self) -> np.ndarray:
        """Return a 2-D NumPy int64 view for backward compatibility."""
        return np.asarray(self._rows, dtype=np.int64)

    @table.setter
    def table(self, value: np.ndarray) -> None:
        """Allow assigning a NumPy array back to the internal rows."""
        arr = np.asarray(value, dtype=np.int64)
        self._rows = [list(row) for row in arr]

    # ------------------------------------------------------------------
    # Hashing helpers
    # ------------------------------------------------------------------
    def _hash_pair(self, key: str) -> tuple[int, int]:
        """Return (h1, h2) from a single mmh3.hash64 call (or deterministic BLAKE2b fallback)."""
        if _HAS_MMH3:
            a, b = mmh3.hash64(key, seed=self.seed, signed=False)
            return int(a), int(b)
        payload = f"{self.seed}:{key}".encode("utf-8")
        digest = hashlib.blake2b(payload, digest_size=8).digest()
        h = int.from_bytes(digest, "little", signed=False)
        return h & 0xFFFFFFFF, (h >> 32) & 0xFFFFFFFF

    def _hash(self, key: str, i: int) -> int:
        """Hash a key for the i-th row (backward-compatible single-row API).

        Uses MurmurHash3 if available, otherwise falls back to deterministic
        BLAKE2b (consistent across Python processes regardless of PYTHONHASHSEED).
        """
        if _HAS_MMH3:
            return mmh3.hash(key, seed=self.seed + i, signed=False) % self.width
        payload = f"{self.seed + i}:{key}".encode("utf-8")
        digest = hashlib.blake2b(payload, digest_size=8).digest()
        return int.from_bytes(digest, "little", signed=False) % self.width

    # ------------------------------------------------------------------
    # Core operations
    # ------------------------------------------------------------------
    def update(self, key: str, count: int = 1) -> None:
        """Add `count` occurrences of `key` to the sketch.

        Uses Kirsch-Mitzenmacher double hashing with one mmh3.hash64 call.
        """
        h1, h2 = self._hash_pair(key)
        rows = self._rows
        if self._use_mask:
            mask = self._mask
            for i in range(self.depth):
                rows[i][(h1 + i * h2) & mask] += count
        else:
            w = self.width
            for i in range(self.depth):
                rows[i][(h1 + i * h2) % w] += count
        self.total_count += count

    def update_batch(self, keys: Iterable[str], count: int = 1) -> None:
        """Add `count` for each key in an iterable (batch API)."""
        rows = self._rows
        depth = self.depth
        _hash_pair = self._hash_pair
        tc = self.total_count
        if self._use_mask:
            mask = self._mask
            for key in keys:
                h1, h2 = _hash_pair(key)
                for i in range(depth):
                    rows[i][(h1 + i * h2) & mask] += count
                tc += count
        else:
            w = self.width
            for key in keys:
                h1, h2 = _hash_pair(key)
                for i in range(depth):
                    rows[i][(h1 + i * h2) % w] += count
                tc += count
        self.total_count = tc

    def estimate(self, key: str) -> int:
        """Return the estimated frequency of `key`.

        Uses Kirsch-Mitzenmacher double hashing consistent with ``update``.

        Returns
        -------
        int
            Estimated count (always >= true count, never negative).
        """
        h1, h2 = self._hash_pair(key)
        rows = self._rows
        if self._use_mask:
            mask = self._mask
            return min(rows[i][(h1 + i * h2) & mask] for i in range(self.depth))
        w = self.width
        return min(rows[i][(h1 + i * h2) % w] for i in range(self.depth))

    def memory_bytes(self) -> int:
        """Return the approximate memory usage of the sketch in bytes.

        Each counter is a Python int stored in a list; we report the
        equivalent int64 footprint for backward compatibility.
        """
        return self.depth * self.width * 8

    def __repr__(self) -> str:
        return (
            f"CountMinSketch(width={self.width}, depth={self.depth}, "
            f"total_count={self.total_count}, memory={self.memory_bytes()} bytes)"
        )

