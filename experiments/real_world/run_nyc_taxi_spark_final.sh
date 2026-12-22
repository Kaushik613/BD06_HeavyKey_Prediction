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
OUT_DIR="$PROJECT_DIR/results/real_world/nyc_taxi_spark_final"
EVENT_DIR="$OUT_DIR/event_logs"
EVIDENCE="$OUT_DIR/spark_cluster_evidence.txt"
JAR="$PROJECT_DIR/src/scala/target/heavy-key-sketch-extension-1.0.0.jar"
VENV="$PROJECT_DIR/.venv-wsl"

mkdir -p "$OUT_DIR" "$EVENT_DIR"

if [ ! -x "$VENV/bin/python" ]; then
  echo "ERROR: Expected .venv-wsl at $VENV" >&2
  exit 1
fi
if [ ! -f "$JAR" ]; then
  echo "ERROR: Expected compiled JAR at $JAR" >&2
  exit 1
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
  echo "=== TIMESTAMP ==="
  date -u +"%Y-%m-%dT%H:%M:%SZ"
  echo ""
  echo "=== HOST RESOURCES (WSL2) ==="
  nproc
  free -h
  echo ""
  echo "=== JAVA & PYTHON ==="
  java -version 2>&1
  "$PYSPARK_PYTHON" --version
  echo ""
  echo "=== SPARK STANDALONE CONFIG ==="
  echo "SPARK_HOME=$SPARK_HOME"
  echo "SPARK_MASTER_HOST=$SPARK_MASTER_HOST"
  echo "SPARK_MASTER_PORT=$SPARK_MASTER_PORT"
  echo "SPARK_WORKER_INSTANCES=$SPARK_WORKER_INSTANCES"
  echo "SPARK_WORKER_CORES=$SPARK_WORKER_CORES"
  echo "SPARK_WORKER_MEMORY=$SPARK_WORKER_MEMORY"
  echo "spark.executor.cores=4 spark.executor.memory=1g spark.cores.max=8 spark.driver.memory=2g"
  echo "spark.eventLog.enabled=true spark.eventLog.dir=file://$EVENT_DIR"
  echo ""
  echo "=== PRE-RUN SPARK STANDALONE PROCESSES (jps -l) ==="
  jps -l
  echo ""
  echo "=== PRE-RUN MASTER REST JSON (http://127.0.0.1:8080/json/) ==="
  curl -s http://127.0.0.1:8080/json/ | "$PYSPARK_PYTHON" -c "import json,sys; d=json.load(sys.stdin); print('url:', d.get('url'), 'status:', d.get('status'), 'aliveworkers:', d.get('aliveworkers'), 'cores:', d.get('cores'), 'memory:', d.get('memory')); [print('  worker:', w['id'], w['host'], w['port'], 'cores=', w['cores'], 'mem=', w['memory'], 'state=', w['state']) for w in d.get('workers', [])]"
} > "$EVIDENCE"

cat "$EVIDENCE"
echo "=== RUNNING FINAL 7-REPEAT SPARK 3.5.4 NYC YELLOW TAXI BENCHMARK ==="
cd "$PROJECT_DIR"
"$SPARK_HOME/bin/spark-submit" \
  --master spark://127.0.0.1:7077 \
  --driver-memory 2g \
  --executor-cores 4 \
  --executor-memory 1g \
  --conf spark.cores.max=8 \
  --jars "$JAR" \
  --conf spark.sql.extensions=com.bd06.spark.HeavyKeySketchExtension \
  --conf spark.eventLog.enabled=true \
  --conf "spark.eventLog.dir=file://$EVENT_DIR" \
  experiments/real_world/nyc_taxi_spark_final_benchmark.py 2>&1 | grep -v " INFO "

{
  echo ""
  echo "=== EVENT LOG FILES ==="
  ls -lh "$EVENT_DIR"
} >> "$EVIDENCE"
echo "=== DONE ==="
