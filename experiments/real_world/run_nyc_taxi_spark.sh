#!/usr/bin/env bash
set -euo pipefail

export SPARK_HOME="${SPARK_HOME:-$HOME/tools/spark-3.5.4-bin-hadoop3}"
export SPARK_MASTER_HOST=127.0.0.1
export SPARK_MASTER_PORT=7077
export SPARK_MASTER_WEBUI_PORT=8080
export SPARK_WORKER_INSTANCES=2
export SPARK_WORKER_CORES=4
export SPARK_WORKER_MEMORY=1536m
export SPARK_LOCAL_IP=127.0.0.1

PROJECT_DIR=/mnt/d/BD06_HeavyKey_Prediction
OUT_DIR="$PROJECT_DIR/results/real_world/nyc_taxi_spark"
EVIDENCE="$OUT_DIR/spark_cluster_evidence.txt"
JAR="$PROJECT_DIR/src/scala/target/heavy-key-sketch-extension-1.0.0.jar"
VENV="$PROJECT_DIR/.venv-wsl"

mkdir -p "$OUT_DIR"

# Create minimal isolated WSL2 Python venv (does not modify Windows Python or system Spark)
if [ ! -x "$VENV/bin/python" ]; then
  echo "=== Creating .venv-wsl ==="
  python3 -m venv "$VENV"
fi
if ! "$VENV/bin/python" -c "import numpy" >/dev/null 2>&1; then
  echo "=== Installing numpy into .venv-wsl ==="
  "$VENV/bin/pip" install -q numpy
fi

export PYSPARK_PYTHON="$VENV/bin/python"
export PYSPARK_DRIVER_PYTHON="$VENV/bin/python"

cleanup() {
  "$SPARK_HOME/sbin/stop-all.sh" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cleanup
"$SPARK_HOME/sbin/start-master.sh"
sleep 3
"$SPARK_HOME/sbin/start-worker.sh" spark://127.0.0.1:7077
sleep 4

{
  echo "=== JAVA & PYTHON ==="
  java -version 2>&1
  "$PYSPARK_PYTHON" --version
  echo ""
  echo "=== SPARK STANDALONE PROCESSES (jps) ==="
  jps
  echo ""
  echo "=== MASTER REST JSON (http://127.0.0.1:8080/json/) ==="
  curl -s http://127.0.0.1:8080/json/ | "$PYSPARK_PYTHON" -c "import json,sys; d=json.load(sys.stdin); print('url:', d.get('url'), 'status:', d.get('status'), 'aliveworkers:', d.get('aliveworkers')); [print('  worker:', w['id'], w['host'], w['port'], 'cores=', w['cores'], 'mem=', w['memory'], 'state=', w['state']) for w in d.get('workers', [])]"
} > "$EVIDENCE"

cat "$EVIDENCE"
echo "=== RUNNING SPARK 3.5.4 NYC YELLOW TAXI BENCHMARK ==="
cd "$PROJECT_DIR"
"$SPARK_HOME/bin/spark-submit" \
  --master spark://127.0.0.1:7077 \
  --driver-memory 2g \
  --jars "$JAR" \
  --conf spark.sql.extensions=com.bd06.spark.HeavyKeySketchExtension \
  experiments/real_world/nyc_taxi_spark_benchmark.py 2>&1 | grep -v " INFO "
