"""Salting strategy to redistribute heavy keys across shuffle partitions.

For each key predicted as heavy, the salter appends a random integer in
[0, salt_factor) to the key. Non-heavy keys pass through unchanged.
This distributes the load for heavy keys across multiple reduce tasks.
"""

from __future__ import annotations

import random


class SaltingStrategy:
    """Salt heavy keys to distribute them across partitions.

    Parameters
    ----------
    heavy_keys : set[str]
        The set of keys predicted as heavy.
    salt_factor : int
        Number of partitions to split each heavy key into.
    seed : int
        Random seed for reproducibility.
    """

    def __init__(
        self,
        heavy_keys: set[str],
        salt_factor: int = 8,
        seed: int = 42,
    ) -> None:
        if salt_factor <= 0:
            raise ValueError("salt_factor must be a positive integer")
        self.heavy_keys = heavy_keys
        self.salt_factor = salt_factor
        self._rng = random.Random(seed)

    def salt_key(self, key: str) -> str:
        """Return the salted version of a key.

        Heavy keys get a random suffix `_salt_<i>` appended.
        Non-heavy keys are returned unchanged.

        Parameters
        ----------
        key : str
            The original key.

        Returns
        -------
        str
            The (possibly salted) key.
        """
        if key in self.heavy_keys:
            salt = self._rng.randint(0, self.salt_factor - 1)
            return f"{key}_salt_{salt}"
        return key

    def salt_batch(self, keys: list[str]) -> list[str]:
        """Salt a batch of keys.

        Parameters
        ----------
        keys : list[str]
            List of original keys.

        Returns
        -------
        list[str]
            List of (possibly salted) keys.
        """
        return [self.salt_key(k) for k in keys]

    def get_unsalt_keys(self, salted_key: str) -> list[str]:
        """Return all possible salted variants of the original key.

        Useful on the reduce side: to join with salted data, the smaller
        table must replicate its rows across all salt variants.

        Parameters
        ----------
        salted_key : str
            The original (unsalted) key.

        Returns
        -------
        list[str]
            All salted variants if the key is heavy, otherwise [key].
        """
        if salted_key in self.heavy_keys:
            return [f"{salted_key}_salt_{i}" for i in range(self.salt_factor)]
        return [salted_key]

    def __repr__(self) -> str:
        return (
            f"SaltingStrategy(heavy_keys={len(self.heavy_keys)}, "
            f"salt_factor={self.salt_factor})"
        )

