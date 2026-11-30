# Reproducibility & Environment Setup — BD-06

## 1. Python Environment (Windows 11)
```powershell
cd D:\BD06_HeavyKey_Prediction
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## 2. Run Unit Tests
```powershell
.\.venv\Scripts\python.exe -m pytest tests/ -v
```
Expected: 64 tests pass.

## 3. Run Python Pilot Pipeline
```powershell
.\.venv\Scripts\python.exe experiments\run_experiments.py --records 100000 --distinct 10000 --repeats 2
```
Outputs:
- `experiments/results/python_pipeline_results.csv`
- `experiments/results/python_pipeline_summary.csv`
- `outputs/*.png`

## 4. Spark Integration (WSL Ubuntu, Local Mode `local[*]`)
Spark experiments require WSL Ubuntu with Java 17 and PySpark installed in `.venv-wsl`:
```bash
cd /mnt/d/BD06_HeavyKey_Prediction
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
.venv-wsl/bin/python experiments/scripts/spark_test.py
.venv-wsl/bin/python experiments/scripts/spark_salt_benchmark.py
.venv-wsl/bin/python experiments/scripts/spark_predictor_integration.py
```
Outputs:
- `experiments/results/spark_salt_benchmark.csv`
- `experiments/results/spark_salt_summary.csv`
- `experiments/results/spark_predictor_integration_results.csv`
- `experiments/results/spark_predictor_integration_summary.csv`
- `experiments/outputs/*.png`

