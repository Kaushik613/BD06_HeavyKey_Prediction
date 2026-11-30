"""Adaptive Selective-Salting Policy for Heavy-Key Join Skew Mitigation.

Background — why naive salting can hurt total runtime even when it reduces
task-time skew:

1. **Replication overhead**: salting a join requires replicating the
   dimension-side rows for every heavy key across S salt buckets.  At low
   skew (s=0.5) almost every distinct key passes the sketch threshold, so
   almost the entire right-side table gets replicated → more shuffle bytes
   and more records for reducers to process.

2. **False positives**: at low Zipf skew the predictor may flag many
   moderate-frequency keys; each false positive adds replication cost with
   no matching load-balance benefit.

3. **Salt factor size**: a fixed SALT_FACTOR=8 is generous for a single
   extreme heavy key (the top key gets split across 8 reducers) but wastes
   shuffle bandwidth when applied to dozens of moderately heavy keys.

4. **Task scheduling overhead**: in a local/standalone cluster, the overhead
   of scheduling extra stages for a two-phase aggregation can dominate when
   the input is small and task execution is fast.

This module provides ``AdaptiveSaltingPolicy``, which:

* Uses *prediction-time-only* information (no Oracle / ground truth).
* Decides whether to bypass salting entirely (when predicted benefit is low).
* Prunes false-positives by applying a minimum confidence threshold.
* Caps the number of keys to salt (top-N by confidence score).
* Derives a per-key salt factor proportional to estimated frequency weight
  instead of using one fixed value for all heavy keys.
* Provides a ``SaltDecision`` dataclass that records the rationale.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Sequence

from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor, HeavyKeyResult


@dataclass
class SaltDecision:
    """The adaptive salting decision produced for a single dataset scan.

    Attributes
    ----------
    bypass : bool
        ``True`` → no salting applied; use default partitioning.
    heavy_keys : dict[str, int]
        Map of key → per-key salt factor for salted keys.
        Empty when ``bypass`` is ``True``.
    total_keys_salted : int
        Number of distinct keys that will be salted.
    estimated_max_key_fraction : float
        Estimated fraction of records belonging to the heaviest key (0–1).
    skew_score : float
        Skew score used for the bypass decision (0 = uniform, 1 = max skew).
    rationale : str
        Human-readable explanation of the decision.
    all_predictions : list[HeavyKeyResult]
        All heavy-key predictions from the predictor (before any pruning).
    """
    bypass: bool
    heavy_keys: dict[str, int]
    total_keys_salted: int
    estimated_max_key_fraction: float
    skew_score: float
    rationale: str
    all_predictions: list[HeavyKeyResult] = field(default_factory=list)

    def salt_factor_for(self, key: str) -> int:
        """Return the salt factor for ``key`` (1 when bypassed or not salted)."""
        return self.heavy_keys.get(key, 1)


class AdaptiveSaltingPolicy:
    """Decide whether/how to salt heavy keys using only prediction-time data.

    Parameters
    ----------
    predictor : HeavyKeyPredictor
        A fully populated predictor (CMS + HLL + Reservoir already updated).
    min_confidence : float
        Only salt predicted heavy keys whose ``confidence_score`` is at least
        this value.  Range [0, 1].  Default 0.4.
    min_skew_score : float
        Minimum skew score (see ``_compute_skew_score``) below which salting
        is bypassed entirely.  Range [0, 1].  Default 0.15.
    max_keys_to_salt : int
        Maximum number of distinct heavy keys to salt.  Prevents blowing up
        the right-side replication cost when many moderate keys pass the
        threshold.  Default 20.
    base_salt_factor : int
        Salt factor for the heaviest key.  Keys with lower relative weight
        get a proportionally smaller factor (minimum 2).  Default 8.
    """

    def __init__(
        self,
        predictor: HeavyKeyPredictor,
        min_confidence: float = 0.40,
        min_skew_score: float = 0.15,
        max_keys_to_salt: int = 20,
        base_salt_factor: int = 8,
    ) -> None:
        if not 0.0 <= min_confidence <= 1.0:
            raise ValueError("min_confidence must be in [0, 1]")
        if not 0.0 <= min_skew_score <= 1.0:
            raise ValueError("min_skew_score must be in [0, 1]")
        if max_keys_to_salt < 1:
            raise ValueError("max_keys_to_salt must be >= 1")
        if base_salt_factor < 2:
            raise ValueError("base_salt_factor must be >= 2")

        self.predictor = predictor
        self.min_confidence = min_confidence
        self.min_skew_score = min_skew_score
        self.max_keys_to_salt = max_keys_to_salt
        self.base_salt_factor = base_salt_factor

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def decide(self) -> SaltDecision:
        """Run the adaptive salting decision.

        Uses only prediction-time information (CMS counts, HLL cardinality,
        Reservoir sample).  No Oracle or ground-truth keys are used.

        Returns
        -------
        SaltDecision
            Full decision record including bypass flag and per-key salt factors.
        """
        predictions = self.predictor.predict()
        total_count = self.predictor.cms.total_count

        if total_count == 0 or not predictions:
            return SaltDecision(
                bypass=True,
                heavy_keys={},
                total_keys_salted=0,
                estimated_max_key_fraction=0.0,
                skew_score=0.0,
                rationale="No data or no predictions — bypass salting.",
                all_predictions=[],
            )

        skew_score = self._compute_skew_score(predictions, total_count)
        max_key_fraction = predictions[0].estimated_frequency / max(total_count, 1)

        if skew_score < self.min_skew_score:
            return SaltDecision(
                bypass=True,
                heavy_keys={},
                total_keys_salted=0,
                estimated_max_key_fraction=max_key_fraction,
                skew_score=skew_score,
                rationale=(
                    f"Skew score {skew_score:.4f} < threshold {self.min_skew_score} "
                    "— predicted load imbalance too low to justify salting overhead."
                ),
                all_predictions=predictions,
            )

        # Prune low-confidence predictions
        confident = [p for p in predictions if p.confidence_score >= self.min_confidence]

        if not confident:
            return SaltDecision(
                bypass=True,
                heavy_keys={},
                total_keys_salted=0,
                estimated_max_key_fraction=max_key_fraction,
                skew_score=skew_score,
                rationale=(
                    f"No predictions with confidence >= {self.min_confidence} "
                    "— bypass to avoid false-positive replication cost."
                ),
                all_predictions=predictions,
            )

        # Cap to top-N by confidence score (already sorted by predictor)
        selected = confident[: self.max_keys_to_salt]

        # Compute per-key proportional salt factors
        max_freq = max(p.estimated_frequency for p in selected)
        heavy_keys: dict[str, int] = {}
        for p in selected:
            ratio = p.estimated_frequency / max(max_freq, 1)
            # Scale logarithmically: very heavy → base_salt_factor, lighter → 2
            factor = max(2, round(self.base_salt_factor * math.sqrt(ratio)))
            heavy_keys[p.key] = factor

        return SaltDecision(
            bypass=False,
            heavy_keys=heavy_keys,
            total_keys_salted=len(heavy_keys),
            estimated_max_key_fraction=max_key_fraction,
            skew_score=skew_score,
            rationale=(
                f"Skew score {skew_score:.4f} >= {self.min_skew_score}; "
                f"salting {len(heavy_keys)} key(s) "
                f"(confidence >= {self.min_confidence}, top-{self.max_keys_to_salt} cap)."
            ),
            all_predictions=predictions,
        )

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _compute_skew_score(
        self,
        predictions: Sequence[HeavyKeyResult],
        total_count: int,
    ) -> float:
        """Estimate a normalised skew score from prediction-time data only.

        Score = (sum of estimated frequencies of predicted heavy keys) / N.

        Interpretation:
            0.0 → no predicted heavy-key load.
            1.0 → 100 % of records belong to predicted heavy keys (extreme skew).

        This is computed without any Oracle information.
        """
        if not predictions or total_count <= 0:
            return 0.0
        heavy_load = sum(p.estimated_frequency for p in predictions)
        # CMS over-counts; cap at 1.0
        return min(1.0, heavy_load / total_count)


# ----------------------------------------------------------------------
# Spark DataFrame Per-Key Proportional Salting Helpers (Spark 3.5.4+)
# ----------------------------------------------------------------------


def _build_factor_map_expr(heavy_keys: dict[str, int]):
    """Build a Spark SQL map literal expression mapping key -> salt_factor."""
    from pyspark.sql import functions as F

    kv_literals = []
    for k in sorted(heavy_keys):
        factor = int(heavy_keys[k])
        if factor > 1:
            kv_literals.append(F.lit(str(k)))
            kv_literals.append(F.lit(factor))
    if not kv_literals:
        return None
    return F.create_map(*kv_literals)


def build_adaptive_salted_df(
    df,
    key_col: str,
    decision: SaltDecision,
    row_id_col: str = "_row_id",
    out_col: str = "salted_key",
):
    """Apply per-key proportional salting to a Spark DataFrame.

    Uses only ``decision.heavy_keys`` (prediction-time per-key salt factors):
    - If ``decision.bypass`` is True or ``decision.heavy_keys`` is empty,
      returns ``df`` with ``out_col = col(key_col)`` (unsalted fallback).
    - Each predicted heavy key ``k`` is salted in ``[0, decision.heavy_keys[k])``.
    - Non-predicted keys and NULL keys remain untouched as ``col(key_col)``.
    """
    from pyspark.sql import functions as F

    if decision.bypass or not decision.heavy_keys:
        return df.withColumn(out_col, F.col(key_col))

    factor_map = _build_factor_map_expr(decision.heavy_keys)
    if factor_map is None:
        return df.withColumn(out_col, F.col(key_col))

    factor_expr = factor_map[F.col(key_col).cast("string")]
    row_idx = (
        F.abs(F.coalesce(F.col(row_id_col).cast("long"), F.monotonically_increasing_id()))
        if row_id_col in df.columns
        else F.monotonically_increasing_id()
    )
    salted_expr = F.when(
        F.col(key_col).isNotNull() & factor_expr.isNotNull() & (factor_expr > F.lit(1)),
        F.concat(
            F.col(key_col).cast("string"),
            F.lit("_salt_"),
            F.pmod(row_idx, factor_expr).cast("string"),
        ),
    ).otherwise(F.col(key_col).cast("string"))
    return df.withColumn(out_col, salted_expr)


def build_adaptive_replicated_dim_df(
    dim_df,
    key_col: str,
    decision: SaltDecision,
    out_col: str = "salted_key",
):
    """Replicate dimension-side rows consistently with per-key salt factors.

    - If ``decision.bypass`` is True or ``decision.heavy_keys`` is empty,
      returns ``dim_df`` with ``out_col = col(key_col)`` (no replication).
    - Each predicted heavy key ``k`` is replicated ``decision.heavy_keys[k]``
      times (`k_salt_0` .. `k_salt_{factor-1}`).
    - Non-predicted keys and NULL keys emit a single row with ``col(key_col)``
      (no unnecessary replication).
    """
    from pyspark.sql import functions as F

    if decision.bypass or not decision.heavy_keys:
        return dim_df.withColumn(out_col, F.col(key_col))

    factor_map = _build_factor_map_expr(decision.heavy_keys)
    if factor_map is None:
        return dim_df.withColumn(out_col, F.col(key_col))

    factor_expr = factor_map[F.col(key_col).cast("string")]
    salt_arr = F.when(
        F.col(key_col).isNotNull() & factor_expr.isNotNull() & (factor_expr > F.lit(1)),
        F.transform(
            F.sequence(F.lit(0), factor_expr - F.lit(1)),
            lambda i: F.concat(F.col(key_col).cast("string"), F.lit("_salt_"), i.cast("string")),
        ),
    ).otherwise(F.array(F.col(key_col).cast("string")))
    return (
        dim_df.withColumn("_bd06_salt_arr", salt_arr)
        .withColumn(out_col, F.explode(F.col("_bd06_salt_arr")))
        .drop("_bd06_salt_arr")
    )
