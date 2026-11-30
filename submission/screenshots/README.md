# Screenshots Guide

If your academic submission requires live execution screenshots, capture the following manually:

1. **Test Suite Execution (`pytest tests/ -v`)** — Showing all 64 tests passing in Windows PowerShell.
2. **Python Pilot Pipeline (`experiments/run_experiments.py`)** — Terminal output showing precision, recall, F1, and scan overhead across skew levels.
3. **Spark Predictor Integration (`experiments/scripts/spark_predictor_integration.py`)** — WSL terminal output showing `ALL INTEGRATION CORRECTNESS CHECKS PASSED` and summary table.
4. **Generated Visualizations** — Sample plots from `figures/` (e.g., `predictor_quality_vs_skew.png`, `predictor_spark_partition_load.png`, `predictor_spark_runtime_improvement.png`).

