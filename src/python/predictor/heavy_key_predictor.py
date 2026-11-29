"""Heavy-Key Predictor combining CMS + HLL + Reservoir Sampling.

This module ties together the three sketch data structures to predict
which keys in a data stream are "heavy" (disproportionately frequent),
assigning each a confidence score.

The predictor is designed to run after the scan stage completes (or at a
configurable checkpoint).
"""

from __future__ import annotations

from dataclasses import dataclass

from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler


@dataclass
class HeavyKeyResult:
    """A predicted heavy key with its metadata.

    Attributes
    ----------
    key : str
        The predicted heavy key.
    estimated_frequency : int
        CMS-estimated frequency.
    confidence_score : float
        Confidence that this key is truly heavy (0.0 to 1.0).
    """
    key: str
    estimated_frequency: int
    confidence_score: float


class HeavyKeyPredictor:
    """Predicts heavy keys from combined sketch signals.

    Parameters
    ----------
    cms : CountMinSketch
        A populated Count-Min Sketch.
    hll : HyperLogLog
        A populated HyperLogLog.
    reservoir : ReservoirSampler
        A populated Reservoir Sampler.
    threshold_multiplier : float
        A key is considered heavy if its estimated frequency exceeds
        alpha * (N / C_hat), where alpha is this multiplier.
    """

    def __init__(
        self,
        cms: CountMinSketch,
        hll: HyperLogLog,
        reservoir: ReservoirSampler,
        threshold_multiplier: float = 5.0,
    ) -> None:
        self.cms = cms
        self.hll = hll
        self.reservoir = reservoir
        self.threshold_multiplier = threshold_multiplier

    def predict(self) -> list[HeavyKeyResult]:
        """Run the heavy-key prediction algorithm.

        Steps:
        1. Estimate cardinality from HLL.
        2. Compute average frequency = N / C_hat.
        3. Set threshold = alpha * avg_freq.
        4. For each unique key in the reservoir, query CMS.
        5. If estimated frequency >= threshold, compute confidence and report.

        Returns
        -------
        list[HeavyKeyResult]
            Predicted heavy keys, sorted by confidence score (descending).
        """
        total_count = self.cms.total_count
        if total_count == 0:
            return []

        cardinality_estimate = self.hll.estimate_cardinality()
        if cardinality_estimate < 1.0:
            cardinality_estimate = 1.0

        avg_freq = total_count / cardinality_estimate
        threshold = self.threshold_multiplier * avg_freq

        candidates = self.reservoir.get_unique_sample()
        results: list[HeavyKeyResult] = []

        for key in candidates:
            est_freq = self.cms.estimate(str(key))
            if est_freq >= threshold:
                score = self._compute_confidence(
                    est_freq=est_freq,
                    threshold=threshold,
                    total_count=total_count,
                    reservoir_count=self.reservoir.count_occurrences(key),
                    reservoir_size=self.reservoir.size,
                )
                results.append(HeavyKeyResult(
                    key=str(key),
                    estimated_frequency=est_freq,
                    confidence_score=score,
                ))

        results.sort(key=lambda r: r.confidence_score, reverse=True)
        return results

    def _compute_confidence(
        self,
        est_freq: int,
        threshold: float,
        total_count: int,
        reservoir_count: int,
        reservoir_size: int,
    ) -> float:
        """Compute a confidence score for a candidate heavy key.

        The score combines:
        - Frequency ratio: how far above the threshold the estimate is.
        - Reservoir corroboration: whether the key appears often in the
          reservoir, proportional to its expected representation.

        Parameters
        ----------
        est_freq : int
            CMS-estimated frequency.
        threshold : float
            Heavy-key threshold.
        total_count : int
            Total records seen.
        reservoir_count : int
            Times the key appears in the reservoir.
        reservoir_size : int
            Total reservoir capacity.

        Returns
        -------
        float
            Score in [0.0, 1.0].
        """
        # Component 1: frequency ratio (capped at 1.0)
        freq_ratio = min(1.0, est_freq / (2.0 * threshold)) if threshold > 0 else 1.0

        # Component 2: reservoir corroboration
        expected_count = reservoir_size * (threshold / total_count) if total_count > 0 else 1.0
        if expected_count < 1.0:
            expected_count = 1.0
        reservoir_ratio = min(1.0, reservoir_count / expected_count)

        # Weighted combination (frequency-dominant)
        score = 0.7 * freq_ratio + 0.3 * reservoir_ratio
        return round(min(1.0, max(0.0, score)), 4)

    def get_threshold(self) -> float:
        """Return the computed heavy-key threshold.

        Useful for debugging and reporting.
        """
        total_count = self.cms.total_count
        if total_count == 0:
            return 0.0
        cardinality_estimate = max(1.0, self.hll.estimate_cardinality())
        avg_freq = total_count / cardinality_estimate
        return self.threshold_multiplier * avg_freq

    def __repr__(self) -> str:
        return (
            f"HeavyKeyPredictor(alpha={self.threshold_multiplier}, "
            f"threshold={self.get_threshold():.1f})"
        )

