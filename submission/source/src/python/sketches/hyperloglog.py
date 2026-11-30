"""HyperLogLog for cardinality (distinct count) estimation.

A probabilistic data structure that estimates the number of distinct elements
in a data stream using very little memory.

Error guarantee:
    Standard error ≈ 1.04 / sqrt(m), where m = 2^precision.

Reference:
    Flajolet, Fusy, Gandouet, Meunier, "HyperLogLog: the analysis of a
    near-optimal cardinality estimation algorithm" (2007).
"""

from __future__ import annotations

import math

import numpy as np

try:
    import mmh3
    _HAS_MMH3 = True
except ImportError:
    _HAS_MMH3 = False


class HyperLogLog:
    """HyperLogLog cardinality estimator.

    Parameters
    ----------
    precision : int
        Number of bits used to index registers. m = 2^precision registers.
        Typical values: 10 (1024 registers, ~3.2% error) to 16 (65536, ~0.4%).
    seed : int
        Seed for deterministic hashing.
    """

    def __init__(self, precision: int = 12, seed: int = 42) -> None:
        if not (4 <= precision <= 18):
            raise ValueError("precision must be between 4 and 18")
        self.precision = precision
        self.m = 1 << precision  # number of registers
        self.seed = seed
        self.registers: np.ndarray = np.zeros(self.m, dtype=np.uint8)
        # Alpha constant for bias correction
        if self.m == 16:
            self._alpha = 0.673
        elif self.m == 32:
            self._alpha = 0.697
        elif self.m == 64:
            self._alpha = 0.709
        else:
            self._alpha = 0.7213 / (1.0 + 1.079 / self.m)

    def _hash(self, key: str) -> int:
        """Return a 32-bit unsigned hash of the key."""
        if _HAS_MMH3:
            return mmh3.hash(key, seed=self.seed, signed=False)
        h = hash((key, self.seed))
        return h & 0xFFFFFFFF

    @staticmethod
    def _leading_zeros(value: int, max_bits: int) -> int:
        """Count leading zeros in the binary representation.

        Parameters
        ----------
        value : int
            The integer whose leading zeros to count.
        max_bits : int
            The bit width to consider.

        Returns
        -------
        int
            Number of leading zeros + 1 (the position of the first 1-bit).
        """
        if value == 0:
            return max_bits + 1
        count = 1
        for i in range(max_bits - 1, -1, -1):
            if value & (1 << i):
                return count
            count += 1
        return count

    def add(self, key: str) -> None:
        """Add an element to the HLL.

        Parameters
        ----------
        key : str
            The element to add.
        """
        h = self._hash(key)
        # Use first `precision` bits as register index
        idx = h >> (32 - self.precision)
        # Remaining bits: count leading zeros
        remaining = h & ((1 << (32 - self.precision)) - 1)
        rank = self._leading_zeros(remaining, 32 - self.precision)
        self.registers[idx] = max(self.registers[idx], rank)

    def estimate_cardinality(self) -> float:
        """Return the estimated number of distinct elements.

        Applies small-range and large-range corrections per the original
        HyperLogLog algorithm.

        Returns
        -------
        float
            Estimated cardinality.
        """
        # Raw harmonic mean estimate
        indicator = np.sum(2.0 ** (-self.registers.astype(np.float64)))
        raw_estimate = self._alpha * self.m * self.m / indicator

        # Small range correction
        if raw_estimate <= 2.5 * self.m:
            zeros = int(np.sum(self.registers == 0))
            if zeros > 0:
                return self.m * math.log(self.m / zeros)
            return raw_estimate

        # Large range correction (for 32-bit hashes)
        two_to_32 = 2**32
        if raw_estimate > two_to_32 / 30.0:
            return -two_to_32 * math.log(1.0 - raw_estimate / two_to_32)

        return raw_estimate

    def memory_bytes(self) -> int:
        """Return the approximate memory usage in bytes."""
        return self.registers.nbytes

    def __repr__(self) -> str:
        return (
            f"HyperLogLog(precision={self.precision}, m={self.m}, "
            f"memory={self.memory_bytes()} bytes)"
        )

