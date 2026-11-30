#!/usr/bin/env bash
set -euo pipefail

export SPARK_HOME=/home/kaushik/tools/spark-3.5.4-bin-hadoop3
export SPARK_MASTER_HOST=127.0.0.1
export SPARK_MASTER_PORT=7077
export SPARK_MASTER_WEBUI_PORT=8080
export SPARK_WORKER_INSTANCES=2
export SPARK_WORKER_CORES=4
export SPARK_WORKER_MEMORY=1536m
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON=/mnt/d/BD06_HeavyKey_Prediction/.venv-wsl/bin/python
export PYSPARK_DRIVER_PYTHON=/mnt/d/BD06_HeavyKey_Prediction/.venv-wsl/bin/python

PROJECT_DIR=/mnt/d/BD06_HeavyKey_Prediction
OUT_DIR="$PROJECT_DIR/experiments/final_optimization"
EVIDENCE="$OUT_DIR/standalone_cluster_evidence.txt"
JAR="$PROJECT_DIR/src/scala/target/heavy-key-sketch-extension-1.0.0.jar"

cleanup() {
  "$SPARK_HOME/sbin/stop-all.sh" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cleanup
"$SPARK_HOME/sbin/start-master.sh"
sleep 2
"$SPARK_HOME/sbin/start-worker.sh" spark://127.0.0.1:7077
sleep 3

{
  echo "=== SPARK STANDALONE CLUSTER PROCESSES ==="
  jps
  echo ""
  echo "=== MASTER REST JSON (http://127.0.0.1:8080/json/) ==="
  curl -s http://127.0.0.1:8080/json/ | "$PYSPARK_PYTHON" -c "import json,sys; d=json.load(sys.stdin); print('url:', d.get('url'), 'status:', d.get('status'), 'aliveworkers:', d.get('aliveworkers')); [print('  worker:', w['id'], w['host'], w['port'], 'cores=', w['cores'], 'mem=', w['memory'], 'state=', w['state']) for w in d.get('workers', [])]"
  echo ""
  echo "=== SMOKE TEST OUTPUT ==="
} > "$EVIDENCE"

cd "$PROJECT_DIR"
"$SPARK_HOME/bin/spark-submit" \
  --master spark://127.0.0.1:7077 \
  --driver-memory 1g \
  --jars "$JAR" \
  --conf spark.sql.extensions=com.bd06.spark.HeavyKeySketchExtension \
  experiments/final_optimization/standalone_smoke_test.py 2>&1 | grep -v " INFO " >> "$EVIDENCE"

echo "" >> "$EVIDENCE"
echo "=== MASTER LOG TAIL ===" >> "$EVIDENCE"
tail -n 20 "$SPARK_HOME"/logs/spark-*-Master-*.out >> "$EVIDENCE" 2>/dev/null || true

echo "=== SMOKE TEST COMPLETE ==="
cat "$EVIDENCE"

echo "=== RUNNING FULL STANDALONE BENCHMARK ==="
"$SPARK_HOME/bin/spark-submit" \
  --master spark://127.0.0.1:7077 \
  --driver-memory 1g \
  --jars "$JAR" \
  --conf spark.sql.extensions=com.bd06.spark.HeavyKeySketchExtension \
  experiments/final_optimization/standalone_full_benchmark.py 2>&1 | grep -v " INFO "
