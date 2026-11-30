from collections import Counter

from src.python.evaluation.metrics import (
    compute_precision_recall,
    top_k_overlap,
    compute_scan_overhead,
    get_top_k_keys,
)


def test_precision_recall_f1_basic():
    result = compute_precision_recall(
        predicted_heavy={"a", "b", "x"},
        true_heavy={"a", "b", "c"},
    )
    assert result.true_positives == 2
    assert result.false_positives == 1
    assert result.false_negatives == 1
    assert result.precision == 0.6667
    assert result.recall == 0.6667
    assert result.f1_score == 0.6667


def test_perfect_prediction():
    result = compute_precision_recall({"a", "b"}, {"a", "b"})
    assert result.precision == 1.0
    assert result.recall == 1.0
    assert result.f1_score == 1.0
    assert result.false_positives == 0
    assert result.false_negatives == 0


def test_no_predictions():
    result = compute_precision_recall(set(), {"a", "b"})
    assert result.precision == 0.0
    assert result.recall == 0.0
    assert result.f1_score == 0.0
    assert result.false_negatives == 2


def test_no_true_heavy_keys():
    result = compute_precision_recall({"a"}, set())
    assert result.precision == 0.0
    assert result.recall == 0.0
    assert result.f1_score == 0.0
    assert result.false_positives == 1


def test_both_sets_empty():
    result = compute_precision_recall(set(), set())
    assert result.precision == 0.0
    assert result.recall == 0.0
    assert result.f1_score == 0.0


def test_top_k_overlap_partial():
    assert top_k_overlap(["a", "b", "c"], ["b", "c", "d"]) == 0.5


def test_top_k_overlap_identical():
    assert top_k_overlap(["a", "b"], ["a", "b"]) == 1.0


def test_top_k_overlap_both_empty():
    assert top_k_overlap([], []) == 1.0


def test_top_k_overlap_one_empty():
    assert top_k_overlap([], ["a"]) == 0.0
    assert top_k_overlap(["a"], []) == 0.0


def test_scan_overhead_normal():
    assert compute_scan_overhead(2.0, 2.5) == 25.0


def test_scan_overhead_zero_baseline():
    assert compute_scan_overhead(0.0, 2.0) == 0.0


def test_scan_overhead_negative_baseline():
    assert compute_scan_overhead(-1.0, 2.0) == 0.0


def test_scan_overhead_sketch_faster():
    assert compute_scan_overhead(2.0, 1.0) == -50.0


def test_get_top_k_keys():
    counts = Counter({"a": 10, "b": 5, "c": 2})
    assert get_top_k_keys(counts, 2) == ["a", "b"]


def test_get_top_k_zero():
    assert get_top_k_keys(Counter({"a": 10}), 0) == []
