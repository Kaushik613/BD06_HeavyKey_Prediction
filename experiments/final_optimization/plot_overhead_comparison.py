#!/usr/bin/env python3
"""Generate comparison chart for Python (before/after) and Pure-JVM scan overhead."""
from __future__ import annotations

from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

OUT_DIR = Path(__file__).resolve().parent

skews = ["0.5", "1.0", "1.5", "2.0"]
x = np.arange(len(skews))
width = 0.25

# From scan_overhead_results.csv and jvm_scan_overhead_results.csv
py_indiv = [1682.61, 1641.30, 2071.31, 2337.69]
py_batch = [1311.37, 1179.79, 1600.66, 1802.09]
jvm_median = [32.49, 45.80, 43.80, 56.59]

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))

# Left: Python Individual vs Batch
ax1.bar(x - width/2, py_indiv, width, label="Python Individual API", color="#d9534f")
ax1.bar(x + width/2, py_batch, width, label="Python Batch API", color="#f0ad4e")
ax1.set_xticks(x)
ax1.set_xticklabels([f"s={s}" for s in skews])
ax1.set_ylabel("Scan Overhead (%) vs. dict loop")
ax1.set_title("Optimized Python Sketch Overhead (N=1M)")
ax1.legend()
ax1.grid(axis="y", alpha=0.3)

# Right: Pure-JVM Median Overhead vs <5% Target
ax2.bar(x, jvm_median, 0.45, label="Pure-JVM Median Overhead", color="#5cb85c")
ax2.axhline(5.0, color="#0275d8", linestyle="--", linewidth=1.5, label="5% Target (vs. full scan)")
ax2.set_xticks(x)
ax2.set_xticklabels([f"s={s}" for s in skews])
ax2.set_ylabel("Scan Overhead (%) vs. in-memory string scan")
ax2.set_title("Pure-JVM Sketch Overhead (N=500k cached)")
ax2.legend()
ax2.grid(axis="y", alpha=0.3)

fig.tight_layout()
out_path = OUT_DIR / "python_vs_jvm_overhead.png"
fig.savefig(out_path, dpi=150)
plt.close(fig)
print(f"✓ Saved: {out_path}")
