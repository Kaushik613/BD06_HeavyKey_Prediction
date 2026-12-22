# BD-06 Clean Reproducibility Guide (Windows & WSL2)

## 1. Environment Separation & Compatible Versions

| Component | Windows Environment | WSL2 Ubuntu Spark Environment |
|---|---|---|
| **Purpose** | Unit tests (pure Python), Python benchmarks, plots, DOCX/ZIP packaging | Scala/Maven builds, Spark `3.5.4` Standalone cluster, Pure-JVM Parquet & live PySpark DataFrame tests |
| **Python** | Python `3.12` / `3.13` (`requirements.txt` pins `pyspark==3.5.4`) | Python `3.12.x` in a dedicated venv (e.g., `.venv-wsl`) |
| **Java** | OpenJDK `17` (Temurin `17.0.21.1`) | OpenJDK `17` |
| **Apache Spark** | Not used for Standalone execution (use WSL2) | `spark-3.5.4-bin-hadoop3` (`$HOME/tools/spark-3.5.4-bin-hadoop3`) |
| **Scala / Maven** | — | Scala `2.12.18`, Maven `3.9.9` (`$HOME/tools/apache-maven-3.9.9`) |

> **Important:** The repository's original `.venv` and `.venv-wsl` folders are intentionally excluded from Git and submission ZIPs. Recreate them with the commands below on a clean machine.

## 2. Windows Setup & Python Tests (Verified)

```powershell
cd D:\BD06_HeavyKey_Prediction

# 1. Create virtual environment and install dependencies
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# 2. Run the Python unit test suite (100 passed, 3 Spark-worker tests skipped on Windows)
.\.venv\Scripts\python.exe -m pytest tests/ -v --tb=short
```

*(In our 2026-12-22 verification run using Windows Python `3.12.10` / `pytest 9.1.1`, `100 passed, 3 skipped in 1.82s`. The 3 skipped tests are `TestSparkPerKeySalting`, which require Linux/WSL2 PySpark worker IPC.)*

## 3. Running Python Benchmarks (Windows or WSL2)

```powershell
# Tuning / D2 baseline pipeline (Python-only)
.\.venv\Scripts\python.exe experiments\run_experiments.py --records 100000 --distinct 10000 --repeats 3

# Optimized Python scan overhead & stride trade-off (1M records)
.\.venv\Scripts\python.exe experiments\final_optimization\python_sub5_benchmark.py

# Pareto trade-off sweep (60 configs, N=200k, s=1.0)
.\.venv\Scripts\python.exe experiments\final_optimization\pareto_tradeoff.py

# TPC-DS SF=0.1 simulation (requires duckdb)
.\.venv\Scripts\python.exe experiments\final_optimization\tpcds_scaled_experiment.py
```

## 4. WSL2 Ubuntu Setup, Scala Build/Test & Extension JAR

```bash
export PATH="$HOME/tools/apache-maven-3.9.9/bin:$PATH"
export SPARK_HOME="$HOME/tools/spark-3.5.4-bin-hadoop3"
cd /mnt/d/BD06_HeavyKey_Prediction

# Build, run all 5 ScalaTest specs, and package the Spark 3.5.4 extension JAR
mvn -f src/scala/pom.xml test package -B
# Output JAR: src/scala/target/heavy-key-sketch-extension-1.0.0.jar
```

## 5. Running Spark 3.5.4 Standalone Cluster Benchmarks (WSL2)

Ensure a WSL2 Python venv exists at `.venv-wsl` with `pyspark==3.5.4`, `numpy`, `mmh3`, and `duckdb`:

```bash
# Create .venv-wsl if absent
python3 -m venv /mnt/d/BD06_HeavyKey_Prediction/.venv-wsl
/mnt/d/BD06_HeavyKey_Prediction/.venv-wsl/bin/pip install numpy mmh3 duckdb pyspark==3.5.4

# Run Standalone smoke test + GroupBy / Join / TPC-DS SF=0.1 benchmark (1 Master + 2 Workers)
sed -i 's/\r$//' experiments/final_optimization/run_standalone_cluster.sh
chmod +x experiments/final_optimization/run_standalone_cluster.sh
./experiments/final_optimization/run_standalone_cluster.sh

# Run Adaptive Per-Key Salting benchmark on spark://127.0.0.1:7077
sed -i 's/\r$//' experiments/final_optimization/run_adaptive_benchmark.sh
chmod +x experiments/final_optimization/run_adaptive_benchmark.sh
./experiments/final_optimization/run_adaptive_benchmark.sh
```

## 6. Pure-JVM 2M Parquet Scan-Overhead Benchmark (WSL2)

```bash
$SPARK_HOME/bin/spark-submit \
  --master "local[*]" \
  --driver-memory 3g \
  --jars src/scala/target/heavy-key-sketch-extension-1.0.0.jar \
  --conf spark.sql.extensions=com.bd06.spark.HeavyKeySketchExtension \
  experiments/final_optimization/jvm_parquet_2m_benchmark.py
```

## 7. Known Environment Caveats

- **Windows PySpark worker IPC:** Windows PySpark workers frequently fail with `WinError 10038` / `Python worker exited unexpectedly`; `TestSparkPerKeySalting` therefore auto-skips on `win32` and runs on WSL2 Spark `3.5.4`.
- **Single-host topology:** The Standalone cluster (`spark://127.0.0.1:7077`) runs 1 Master + 2 Workers on the same WSL2 machine (loopback TCP, not a physical multi-rack cluster).
