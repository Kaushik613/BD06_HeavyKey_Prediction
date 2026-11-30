# BD-06: Sketch-Based Heavy-Key Prediction Before the Shuffle

**Base Reference:** Yang et al., *"A Real-Time Partition Generation Mechanism for Data Skew Mitigation in Spark Computing Environment (BPAG)"*, Journal of Grid Computing, Springer, 2023 ([DOI: 10.1007/s10723-023-09700-y](https://doi.org/10.1007/s10723-023-09700-y)).

## Overview
This repository implements a lightweight streaming sketch pipeline (**Count-Min Sketch + HyperLogLog + Vitter's Algorithm-L Reservoir Sampler**) that predicts heavy join and group-by keys during the scan stage—before the shuffle—and applies selective salting to mitigate data skew in Apache Spark.

### Key Components
- **Python Sketches (`src/python/sketches/`):** Optimized CMS (Kirsch-Mitzenmacher double hashing via `mmh3.hash64`, native `list[list[int]]`, bitmasking), HLL (`bytearray`, `int.bit_length()`), and Algorithm-L Reservoir Sampler.
- **Heavy-Key Predictor & Salting (`src/python/predictor/`, `src/python/salting/`):** Estimates heavy-key threshold $\alpha \cdot (N / \hat{C})$ and assigns confidence scores.
- **BPAG Approximation (`src/python/bpag/`):** Documented approximation of BPAG step-size sampling and HWKP/LWKP partitioning (`docs/BPAG_REPRODUCTION_NOTES.md`).
- **Scala Spark 3.5.4 SQL Extension (`src/scala/`):** Catalyst optimizer rule (`HeavyKeySketchExtension`), flat 1-D single-hash CMS+HLL+Algorithm-L profiler (`HeavyKeySketchProfiler`), `StageMetricsCollector`, and `PureJvmScanBenchmark`.

## Reproducible Verification Commands
```powershell
# 1. Run Python test suite (75 tests)
.\.venv\Scripts\python.exe -m pytest tests/ -q

# 2. Run Python fair scan-overhead & strided sampling benchmarks
.\.venv\Scripts\python.exe experiments\final_optimization\scan_overhead_benchmark.py
.\.venv\Scripts\python.exe experiments\final_optimization\python_sub5_benchmark.py

# 3. Run Pareto trade-off & scaled TPC-DS (SF=0.1) experiments
.\.venv\Scripts\python.exe experiments\final_optimization\pareto_tradeoff.py
.\.venv\Scripts\python.exe experiments\final_optimization\tpcds_scaled_experiment.py
```

```bash
# 4. Build & test Scala Spark SQL extension (5 ScalaTest specs)
mvn -f src/scala/pom.xml test -B && mvn -f src/scala/pom.xml package -q -DskipTests

# 5. Run Pure-JVM 2M-row Parquet scan overhead & AQE skew-join verification (Spark 3.5.4)
$SPARK_HOME/bin/spark-submit --master "local[*]" --driver-memory 3g \
  --jars src/scala/target/heavy-key-sketch-extension-1.0.0.jar \
  --conf spark.sql.extensions=com.bd06.spark.HeavyKeySketchExtension \
  experiments/final_optimization/jvm_parquet_2m_benchmark.py
```

## Key Reports
- [Heavy_Key_Prediction_Final_Optimization_Report.md](Heavy_Key_Prediction_Final_Optimization_Report.md) / `.docx`
- [Heavy_Key_Prediction_Rubric_Remediation_Report.md](Heavy_Key_Prediction_Rubric_Remediation_Report.md)
- [docs/FINAL_RUBRIC_VERIFICATION.md](docs/FINAL_RUBRIC_VERIFICATION.md)
