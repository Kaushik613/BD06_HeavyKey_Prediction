"""Evaluation metrics for heavy-key prediction.

Provides precision, recall, F1, and top-k overlap metrics to compare
predicted heavy keys against ground truth.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass


@dataclass
class PredictionMetrics:
    """Container for prediction evaluation metrics.

    Attributes
    ----------
    precision : float
        TP / (TP + FP). 0.0 if no predictions.
    recall : float
        TP / (TP + FN). 0.0 if no true heavy keys.
    f1_score : float
        Harmonic mean of precision and recall.
    true_positives : int
        Number of correctly predicted heavy keys.
    false_positives : int
        Predicted as heavy but not truly heavy.
    false_negatives : int
        Truly heavy but not predicted.
    """
    precision: float
    recall: float
    f1_score: float
    true_positives: int
    false_positives: int
    false_negatives: int


def compute_precision_recall(
    predicted_heavy: set[str],
    true_heavy: set[str],
) -> PredictionMetrics:
    """Compute precision, recall, and F1 for heavy-key prediction.

    Parameters
    ----------
    predicted_heavy : set[str]
        Keys predicted as heavy by the sketch-based predictor.
    true_heavy : set[str]
        Ground-truth heavy keys (from exact frequency counts).

    Returns
    -------
    PredictionMetrics
        Precision, recall, F1, and TP/FP/FN counts.
    """
    tp = len(predicted_heavy & true_heavy)
    fp = len(predicted_heavy - true_heavy)
    fn = len(true_heavy - predicted_heavy)

    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0

    return PredictionMetrics(
        precision=round(precision, 4),
        recall=round(recall, 4),
        f1_score=round(f1, 4),
        true_positives=tp,
        false_positives=fp,
        false_negatives=fn,
    )


def top_k_overlap(
    predicted_top_k: list[str],
    true_top_k: list[str],
) -> float:
    """Compute the Jaccard similarity between predicted and true top-k keys.

    Parameters
    ----------
    predicted_top_k : list[str]
        Top-k keys by predicted frequency (ordered, but order doesn't affect
        the Jaccard metric).
    true_top_k : list[str]
        Top-k keys by true frequency.

    Returns
    -------
    float
        Jaccard similarity in [0.0, 1.0].
    """
    pred_set = set(predicted_top_k)
    true_set = set(true_top_k)
    if not pred_set and not true_set:
        return 1.0
    if not pred_set or not true_set:
        return 0.0
    intersection = len(pred_set & true_set)
    union = len(pred_set | true_set)
    return round(intersection / union, 4)


def compute_scan_overhead(
    baseline_time_seconds: float,
    sketch_time_seconds: float,
) -> float:
    """Compute the scan overhead percentage from sketch maintenance.

    Parameters
    ----------
    baseline_time_seconds : float
        Scan time without sketch updates.
    sketch_time_seconds : float
        Scan time with sketch updates.

    Returns
    -------
    float
        Overhead as a percentage. Negative means sketch was faster (unlikely).
    """
    if baseline_time_seconds <= 0:
        return 0.0
    overhead = (sketch_time_seconds - baseline_time_seconds) / baseline_time_seconds * 100.0
    return round(overhead, 2)


def get_top_k_keys(
    freq_counter: Counter[str],
    k: int = 10,
) -> list[str]:
    """Return the top-k most frequent keys from a frequency counter.

    Parameters
    ----------
    freq_counter : Counter[str]
        Key → frequency mapping.
    k : int
        Number of top keys to return.

    Returns
    -------
    list[str]
        Top-k keys sorted by frequency (descending).
    """
    return [key for key, _ in freq_counter.most_common(k)]

