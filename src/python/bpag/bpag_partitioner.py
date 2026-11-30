"""Documented Approximation of BPAG (Yang et al., Journal of Grid Computing, 2023).

IMPORTANT HONESTY DISCLOSURE:
    The full Springer PDF for Yang et al. (DOI: 10.1007/s10723-023-09700-y)
    is behind a publisher paywall. This module implements a documented
    approximation reconstructed from the publicly accessible abstract and
    metadata summary of the paper's mechanisms:
      1. Step-Size Sampling: regular-interval sampling over the key stream
         prior to shuffle to profile key frequencies.
      2. Weight Differentiation: separating keys into High-Weight Keys (HWK)
         and Low-Weight Keys (LWK) based on sampled frequency vs. mean.
      3. HWKP (High-Weight Key Partitioning): dispersing high-weight keys
         across partitions using weighted round-robin / least-loaded assignment.
      4. LWKP (Low-Weight Key Partitioning): routing low-weight keys via
         deterministic hashing to balance remaining partition capacity.

Deviations from original paper:
    - Exact internal threshold constants, Spark 2.4.8 ShuffleManager hooks,
      and cluster-resource-feedback equations from the full PDF are not
      publicly accessible and are approximated via configurable parameters
      (`sample_step`, `hwk_threshold_ratio`, `num_partitions`).
"""

from __future__ import annotations

import zlib
from collections import Counter
from dataclasses import dataclass
from typing import Sequence


@dataclass(frozen=True)
class BPAGPlan:
    """Partitioning plan produced by BPAG step-size sampling.

    Attributes
    ----------
    num_partitions : int
        Target number of output partitions.
    sample_size : int
        Number of records inspected by step-size sampling.
    hwk_keys : frozenset[str]
        Keys classified as High-Weight Keys (HWKP path).
    lwk_keys : frozenset[str]
        Sampled keys classified as Low-Weight Keys (LWKP path).
    sample_counts : dict[str, int]
        Sampled frequency per key.
    """

    num_partitions: int
    sample_size: int
    hwk_keys: frozenset[str]
    lwk_keys: frozenset[str]
    sample_counts: dict[str, int]


class BPAGPartitioner:
    """Approximation of BPAG step-size sampling + HWKP/LWKP partitioning.

    Parameters
    ----------
    num_partitions : int
        Number of target shuffle partitions (must be >= 1).
    sample_step : int | None
        Fixed stride for step-size sampling (e.g., 10 samples every 10th item).
        If None, computed automatically from `max_sample_size` so that at most
        `max_sample_size` items are sampled.
    max_sample_size : int
        Upper bound on sampled records when `sample_step` is None.
    hwk_threshold_ratio : float
        Multiplier over the mean sampled key frequency above which a key is
        classified as a High-Weight Key (HWK). Must be > 0.
    seed : int
        Deterministic seed controlling tie-breaking and starting offset.
    """

    def __init__(
        self,
        num_partitions: int = 8,
        sample_step: int | None = None,
        max_sample_size: int = 1024,
        hwk_threshold_ratio: float = 2.0,
        seed: int = 42,
    ) -> None:
        if num_partitions <= 0:
            raise ValueError("num_partitions must be a positive integer")
        if sample_step is not None and sample_step <= 0:
            raise ValueError("sample_step must be a positive integer")
        if max_sample_size <= 0:
            raise ValueError("max_sample_size must be a positive integer")
        if hwk_threshold_ratio <= 0:
            raise ValueError("hwk_threshold_ratio must be > 0")

        self.num_partitions = num_partitions
        self.sample_step = sample_step
        self.max_sample_size = max_sample_size
        self.hwk_threshold_ratio = hwk_threshold_ratio
        self.seed = seed

    def step_size_sample(self, keys: Sequence[str]) -> list[str]:
        """Collect a deterministic step-size sample from `keys`."""
        n = len(keys)
        if n == 0:
            return []
        step = self.sample_step if self.sample_step is not None else max(1, n // self.max_sample_size)
        offset = self.seed % step
        sampled = [keys[i] for i in range(offset, n, step)]
        if not sampled:
            sampled = [keys[0]]
        return sampled

    def build_plan(self, keys: Sequence[str]) -> BPAGPlan:
        """Analyze `keys` via step-size sampling and classify HWK vs LWK."""
        sampled = self.step_size_sample(keys)
        if not sampled:
            return BPAGPlan(
                num_partitions=self.num_partitions,
                sample_size=0,
                hwk_keys=frozenset(),
                lwk_keys=frozenset(),
                sample_counts={},
            )

        counts = Counter(sampled)
        mean_freq = len(sampled) / len(counts)
        cutoff = self.hwk_threshold_ratio * mean_freq

        hwk = frozenset(k for k, c in counts.items() if c >= cutoff and c > 1)
        lwk = frozenset(k for k in counts if k not in hwk)

        return BPAGPlan(
            num_partitions=self.num_partitions,
            sample_size=len(sampled),
            hwk_keys=hwk,
            lwk_keys=lwk,
            sample_counts=dict(counts),
        )

    @staticmethod
    def _stable_hash(key: str) -> int:
        return zlib.crc32(key.encode("utf-8")) & 0xFFFFFFFF

    def partition_records(self, keys: Sequence[str]) -> tuple[list[int], BPAGPlan]:
        """Assign each record in `keys` to a partition index in [0, num_partitions).

        - HWK records (HWKP path) are dispersed across partitions using
          least-loaded / weighted round-robin assignment so heavy keys do not
          pile onto a single partition.
        - LWK and unseen records (LWKP path) are routed via deterministic
          hash partitioning (`crc32(key) % num_partitions`).

        Returns
        -------
        tuple[list[int], BPAGPlan]
            Partition IDs aligned with `keys`, and the BPAGPlan used.
        """
        plan = self.build_plan(keys)
        if not keys:
            return [], plan

        loads = [0] * self.num_partitions
        # Per-HWK round-robin cursor seeded deterministically
        hwk_cursors: dict[str, int] = {
            k: self._stable_hash(k) % self.num_partitions for k in plan.hwk_keys
        }
        assignments: list[int] = [0] * len(keys)

        for idx, key in enumerate(keys):
            if key in plan.hwk_keys:
                # HWKP: pick least-loaded among round-robin probe or global min-load
                cursor = hwk_cursors[key]
                # Choose the lighter of current round-robin slot and global min-load slot
                min_part = min(range(self.num_partitions), key=loads.__getitem__)
                target = cursor if loads[cursor] <= loads[min_part] else min_part
                hwk_cursors[key] = (cursor + 1) % self.num_partitions
            else:
                # LWKP: deterministic hash partitioning
                target = self._stable_hash(key) % self.num_partitions

            assignments[idx] = target
            loads[target] += 1

        return assignments, plan

    def partition_loads(self, keys: Sequence[str]) -> tuple[list[int], BPAGPlan]:
        """Return per-partition record counts and the BPAGPlan."""
        assignments, plan = self.partition_records(keys)
        loads = [0] * self.num_partitions
        for p in assignments:
            loads[p] += 1
        return loads, plan

    def __repr__(self) -> str:
        return (
            f"BPAGPartitioner(num_partitions={self.num_partitions}, "
            f"sample_step={self.sample_step}, max_sample_size={self.max_sample_size}, "
            f"hwk_threshold_ratio={self.hwk_threshold_ratio}, seed={self.seed})"
        )

