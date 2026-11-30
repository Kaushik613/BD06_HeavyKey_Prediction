#!/usr/bin/env python3
"""Explore Python fused-hash + strided sampling to test <5% scan overhead.

Tests:
  - Fused single mmh3.hash64() shared across CMS + HLL (50% fewer hash calls)
  - Strided sampling (stride = 1, 4, 8, 16, 32, 64) via C-level slice keys[::stride]
  - Minimal sketch sizes (e.g. w=2048, d=3, p=10, k=512)
  - Fair comparison against TWO baselines over identical N=1,000,000 records:
      (A) dict.get() increment loop (pure in-memory Python)
      (B) CSV/Parquet-style record parsing + dict aggregation (realistic Python scan)

Measures BOTH scan overhead (%) AND prediction accuracy (Precision, Recall, F1,
Top-50 Jaccard, Memory KB) at every configuration so no accuracy loss is hidden.

Outputs:
  experiments/final_optimization/python_sub5_results.csv
"""
from __future__ import annotations

import csv
import statistics
import sys
import time
from collections import Counter
from pathlib import Path

import mmh3

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from src.python.data_gen.zipf_generator import ZipfKeyGenerator
from src.python.evaluation.metrics import compute_precision_recall, get_top_k_keys, top_k_overlap
from src.python.predictor.heavy_key_predictor import HeavyKeyPredictor
from src.python.sketches.count_min_sketch import CountMinSketch
from src.python.sketches.hyperloglog import HyperLogLog
from src.python.sketches.reservoir_sampler import ReservoirSampler

OUT_DIR = Path(__file__).resolve().parent
CSV_PATH = OUT_DIR / "python_sub5_results.csv"

N = 1_000_000
NUM_DISTINCT = 10_000
SKEWS = [0.5, 1.0, 1.5, 2.0]
STRIDES = [1, 4, 8, 16, 32, 64]
ALPHA = 5.0
WARMUP = 2
TRIALS = 5
SEED = 42


def fused_sketch_scan(keys: list[str], stride: int, w: int, d: int, p: int, k_res: int) -> tuple[CountMinSketch, HyperLogLog, ReservoirSampler]:
    """Single-hash fused CMS + HLL + Algorithm-L Reservoir scan with optional stride."""
    cms = CountMinSketch(width=w, depth=d, seed=SEED)
    hll = HyperLogLog(precision=p, seed=SEED)
    res = ReservoirSampler(size=k_res, seed=SEED)

    sample = keys[::stride] if stride > 1 else keys

    # Fused CMS + HLL pass (1 mmh3.hash64 call per sampled key!)
    rows = cms._rows
    mask = cms._mask
    use_mask = cms._use_mask
    regs = hll._registers
    rem_bits = hll._rem_bits
    rem_mask = hll._rem_mask
    hash64 = mmh3.hash64
    seed = SEED

    if use_mask and d == 3:
        r0, r1, r2 = rows[0], rows[1], rows[2]
        for key in sample:
            a, b = hash64(key, seed=seed, signed=False)
            r0[a & mask] += stride
            r1[(a + b) & mask] += stride
            r2[(a + 2 * b) & mask] += stride
            h32 = b & 0xFFFFFFFF
            idx = h32 >> rem_bits
            rem = h32 & rem_mask
            rank = (rem_bits - rem.bit_length() + 1) if rem else (rem_bits + 1)
            if rank > regs[idx]:
                regs[idx] = rank
    else:
        for key in sample:
            a, b = hash64(key, seed=seed, signed=False)
            if use_mask:
                for i in range(d):
                    rows[i][(a + i * b) & mask] += stride
            else:
                for i in range(d):
                    rows[i][(a + i * b) % w] += stride
            h32 = b & 0xFFFFFFFF
            idx = h32 >> rem_bits
            rem = h32 & rem_mask
            rank = (rem_bits - rem.bit_length() + 1) if rem else (rem_bits + 1)
            if rank > regs[idx]:
                regs[idx] = rank

    cms.total_count = len(sample) * stride
    res.add_batch(sample)
    return cms, hll, res


def baseline_dict_loop(keys: list[str]) -> float:
    freq: dict[str, int] = {}
    t0 = time.perf_counter_ns()
    for k in keys:
        freq[k] = freq.get(k, 0) + 1
    return (time.perf_counter_ns() - t0) / 1e9


def baseline_row_parse_loop(rows: list[str]) -> float:
    """Realistic Python scan: split delimited record + extract key + count."""
    freq: dict[str, int] = {}
    t0 = time.perf_counter_ns()
    for line in rows:
        k, _ = line.split(",", 1)
        freq[k] = freq.get(k, 0) + 1
    return (time.perf_counter_ns() - t0) / 1e9


def main() -> None:
    print("=" * 72)
    print("Python Fused-Hash & Strided Sampling Scan-Overhead Benchmark")
    print("=" * 72)

    out_rows = []
    configs = [
        ("default_w4096_d5_p12_k1024", 4096, 5, 12, 1024),
        ("balanced_w2048_d3_p10_k512", 2048, 3, 10, 512),
    ]

    for skew in SKEWS:
        gen = ZipfKeyGenerator(num_distinct_keys=NUM_DISTINCT, zipf_s=skew, seed=SEED)
        keys = gen.generate(N)
        raw_lines = [f"{k},{i & 255}" for i, k in enumerate(keys)]
        exact = Counter(keys)
        threshold = ALPHA * (N / len(exact))
        true_heavy = {k for k, c in exact.items() if c >= threshold}
        true_top50 = get_top_k_keys(exact, 50)

        # Warmup baselines
        for _ in range(WARMUP):
            baseline_dict_loop(keys)
            baseline_row_parse_loop(raw_lines)

        dict_times = [baseline_dict_loop(keys) for _ in range(TRIALS)]
        parse_times = [baseline_row_parse_loop(raw_lines) for _ in range(TRIALS)]
        dict_med = statistics.median(dict_times)
        parse_med = statistics.median(parse_times)

        print(f"\n--- Skew s={skew} (dict_med={dict_med:.4f}s, parse_med={parse_med:.4f}s, true_heavy={len(true_heavy)}) ---")

        for cfg_name, w, d, p, k_res in configs:
            for stride in STRIDES:
                for _ in range(WARMUP):
                    fused_sketch_scan(keys, stride, w, d, p, k_res)

                sk_times = []
                last_res = None
                for _ in range(TRIALS):
                    t0 = time.perf_counter_ns()
                    last_res = fused_sketch_scan(keys, stride, w, d, p, k_res)
                    sk_times.append((time.perf_counter_ns() - t0) / 1e9)

                sk_med = statistics.median(sk_times)
                sk_mean = statistics.mean(sk_times)
                ov_dict_med = (sk_med - dict_med) / dict_med * 100.0
                # Additive overhead when prediction runs alongside baseline scan
                ov_add_dict = (sk_med / dict_med) * 100.0
                ov_add_parse = (sk_med / parse_med) * 100.0

                cms, hll, res = last_res
                preds = HeavyKeyPredictor(cms, hll, res, threshold_multiplier=ALPHA).predict()
                pred_keys = {r.key for r in preds}
                m = compute_precision_recall(pred_keys, true_heavy)
                pred_top50 = [r.key for r in sorted(preds, key=lambda x: x.estimated_frequency, reverse=True)[:50]]
                jac50 = top_k_overlap(pred_top50, true_top50)
                mem_kb = (cms.memory_bytes() + hll.memory_bytes() + res.memory_bytes()) / 1024.0

                print(
                    f"  {cfg_name} stride={stride:2d}: sk_med={sk_med:.4f}s | "
                    f"add_ov_dict={ov_add_dict:6.1f}% add_ov_parse={ov_add_parse:5.1f}% | "
                    f"P={m.precision:.3f} R={m.recall:.3f} F1={m.f1_score:.3f} Top50={jac50:.3f}"
                )

                out_rows.append({
                    "skew": skew, "config": cfg_name, "stride": stride, "n_records": N,
                    "dict_baseline_med_s": round(dict_med, 5),
                    "parse_baseline_med_s": round(parse_med, 5),
                    "sketch_med_s": round(sk_med, 5),
                    "sketch_mean_s": round(sk_mean, 5),
                    "overhead_vs_dict_pct": round(ov_dict_med, 2),
                    "additive_overhead_vs_dict_pct": round(ov_add_dict, 2),
                    "additive_overhead_vs_parse_pct": round(ov_add_parse, 2),
                    "precision": m.precision, "recall": m.recall, "f1": m.f1_score,
                    "top50_jaccard": jac50, "memory_kb": round(mem_kb, 2),
                })

    with open(CSV_PATH, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(out_rows[0].keys()))
        writer.writeheader()
        writer.writerows(out_rows)
    print(f"\n✓ Saved: {CSV_PATH}")


if __name__ == "__main__":
    main()
