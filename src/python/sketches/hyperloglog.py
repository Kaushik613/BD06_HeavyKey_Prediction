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

import hashlib
import math
from typing import Iterable

import numpy as np

try:
    import mmh3
    _HAS_MMH3 = True
except ImportError:
    _HAS_MMH3 = False


class HyperLogLog:
    """HyperLogLog cardinality estimator.

    Uses a compact `bytearray` for O(1) register updates without NumPy scalar
    boxing and `int.bit_length()` for fast leading-zero rank computation.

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
        self._rem_bits = 32 - precision
        self._rem_mask = (1 << self._rem_bits) - 1
        self._registers = bytearray(self.m)
        # Alpha constant for bias correction
        if self.m == 16:
            self._alpha = 0.673
        elif self.m == 32:
            self._alpha = 0.697
        elif self.m == 64:
            self._alpha = 0.709
        else:
            self._alpha = 0.7213 / (1.0 + 1.079 / self.m)

    @property
    def registers(self) -> np.ndarray:
        """Return a uint8 NumPy view of the HLL registers."""
        return np.frombuffer(self._registers, dtype=np.uint8)

    def _hash(self, key: str) -> int:
        """Return a 32-bit unsigned hash (mmh3 if installed, else deterministic BLAKE2b)."""
        if _HAS_MMH3:
            return mmh3.hash(key, seed=self.seed, signed=False)
        payload = f"{self.seed}:{key}".encode("utf-8")
        digest = hashlib.blake2b(payload, digest_size=4).digest()
        return int.from_bytes(digest, "little", signed=False)

    @staticmethod
    def _leading_zeros(value: int, max_bits: int) -> int:
        """Count leading zeros + 1 using C-implemented `int.bit_length()`."""
        if value == 0:
            return max_bits + 1
        return max_bits - value.bit_length() + 1

    def add(self, key: str) -> None:
        """Add an element to the HLL."""
        h = self._hash(key)
        rem_bits = self._rem_bits
        idx = h >> rem_bits
        remaining = h & self._rem_mask
        rank = (rem_bits - remaining.bit_length() + 1) if remaining else (rem_bits + 1)
        regs = self._registers
        if rank > regs[idx]:
            regs[idx] = rank

    def add_hash32(self, h: int) -> None:
        """Add an element using a precomputed 32-bit unsigned hash."""
        rem_bits = self._rem_bits
        idx = h >> rem_bits
        remaining = h & self._rem_mask
        rank = (rem_bits - remaining.bit_length() + 1) if remaining else (rem_bits + 1)
        regs = self._registers
        if rank > regs[idx]:
            regs[idx] = rank

    def add_batch(self, keys: Iterable[str]) -> None:
        """Add a batch of keys with minimal Python dispatch overhead."""
        regs = self._registers
        rem_bits = self._rem_bits
        rem_mask = self._rem_mask
        seed = self.seed
        if _HAS_MMH3:
            hash_fn = mmh3.hash
            for key in keys:
                h = hash_fn(key, seed=seed, signed=False)
                idx = h >> rem_bits
                remaining = h & rem_mask
                rank = (rem_bits - remaining.bit_length() + 1) if remaining else (rem_bits + 1)
                if rank > regs[idx]:
                    regs[idx] = rank
        else:
            for key in keys:
                self.add(key)

    def estimate_cardinality(self) -> float:
        """Return the estimated number of distinct elements."""
        regs_np = self.registers
        indicator = float(np.sum(2.0 ** (-regs_np.astype(np.float64))))
        raw_estimate = self._alpha * self.m * self.m / indicator

        # Small range correction
        if raw_estimate <= 2.5 * self.m:
            zeros = self._registers.count(0)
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
        return len(self._registers)

    def __repr__(self) -> str:
        return (
            f"HyperLogLog(precision={self.precision}, m={self.m}, "
            f"memory={self.memory_bytes()} bytes)"
        )

