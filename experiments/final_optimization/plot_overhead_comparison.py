#!/usr/bin/env python3
"""Generate updated comparison charts for Python stride trade-off and Pure-JVM v1/v2/Parquet."""
from __future__ import annotations

import csv
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

OUT_DIR = Path(__file__).resolve().parent

# 1. Pure-JVM v1 vs v2 (cached RDD) and 2M Parquet (stride=1 & stride=4)
skews = ["0.5", "1.0", "1.5", "2.0"]
x = np.arange(len(skews))
w = 0.2

jvm_v1 = [32.49, 45.80, 43.80, 56.59]
jvm_v2_cached = [30.58, 26.65, 26.52, 17.84]
jvm_pq2m_s1 = [2.33, 15.95, 6.07, 12.83]
jvm_pq2m_s4 = [7.35, 9.89, 3.40, 1.84]

fig, ax = plt.subplots(figsize=(10, 5.5))
ax.bar(x - 1.5*w, jvm_v1, w, label="JVM v1 Cached RDD (500k)", color="#d9534f")
ax.bar(x - 0.5*w, jvm_v2_cached, w, label="JVM v2 Fused Cached RDD (500k)", color="#f0ad4e")
ax.bar(x + 0.5*w, jvm_pq2m_s1, w, label="JVM v2 Parquet 2M (stride=1)", color="#0275d8")
ax.bar(x + 1.5*w, jvm_pq2m_s4, w, label="JVM v2 Parquet 2M (stride=4)", color="#5cb85c")
ax.axhline(5.0, color="#292b2c", linestyle="--", linewidth=1.5, label="5% Target")
ax.set_xticks(x)
ax.set_xticklabels([f"s={s}" for s in skews])
ax.set_ylabel("Median Scan Overhead (%)")
ax.set_title("Pure-JVM Scan Overhead: Unoptimized vs. Fused Scala Sketches & 2M Parquet")
ax.legend()
ax.grid(axis="y", alpha=0.3)
fig.tight_layout()
fig.savefig(OUT_DIR / "python_vs_jvm_overhead.png", dpi=150)
plt.close(fig)

# 2. Python Stride Trade-off (F1 vs Additive Overhead vs Parse)
rows = list(csv.DictReader(open(OUT_DIR / "python_sub5_results.csv")))
s1_def = [r for r in rows if float(r["skew"]) == 1.0 and r["config"] == "default_w4096_d5_p12_k1024"]
s1_bal = [r for r in rows if float(r["skew"]) == 1.0 and r["config"] == "balanced_w2048_d3_p10_k512"]

fig, ax = plt.subplots(figsize=(9, 5.5))
ax.plot(
    [float(r["additive_overhead_vs_parse_pct"]) for r in s1_def],
    [float(r["f1"]) for r in s1_def],
    marker="o", linewidth=2, label="Default (w=4096, d=5, p=12, k=1024)",
)
for r in s1_def:
    ax.annotate(f"st={r['stride']}", (float(r["additive_overhead_vs_parse_pct"]), float(r["f1"])),
                textcoords="offset points", xytext=(5, 5), fontsize=8)

ax.plot(
    [float(r["additive_overhead_vs_parse_pct"]) for r in s1_bal],
    [float(r["f1"]) for r in s1_bal],
    marker="s", linewidth=2, label="Balanced (w=2048, d=3, p=10, k=512)",
)
for r in s1_bal:
    ax.annotate(f"st={r['stride']}", (float(r["additive_overhead_vs_parse_pct"]), float(r["f1"])),
                textcoords="offset points", xytext=(5, -10), fontsize=8)

ax.axvline(5.0, color="#d9534f", linestyle="--", linewidth=1.5, label="5% Overhead Target")
ax.set_xlabel("Additive Scan Overhead vs. CSV-Parse Loop (%)")
ax.set_ylabel("Heavy-Key F1 Score (s=1.0, N=1M)")
ax.set_title("Python Fused-Hash & Strided Sampling: Accuracy vs. Overhead (s=1.0)")
ax.legend()
ax.grid(True, alpha=0.3)
fig.tight_layout()
fig.savefig(OUT_DIR / "python_stride_tradeoff.png", dpi=150)
plt.close(fig)
print("✓ Updated python_vs_jvm_overhead.png and python_stride_tradeoff.png")
