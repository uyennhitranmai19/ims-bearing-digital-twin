#!/usr/bin/env bash
set -euo pipefail

[ -f config/settings.env ] && { set -a; source config/settings.env; set +a; }
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export PATH="$JAVA_HOME/bin:$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH"

if [ -d "$HOME/spark-venv" ]; then
  PY_BIN="$HOME/spark-venv/bin/python"
elif [ -d .venv ]; then
  PY_BIN="$(pwd)/.venv/bin/python"
else
  PY_BIN="$(which python3)"
fi
export PYSPARK_PYTHON="$PY_BIN"
export PYSPARK_DRIVER_PYTHON="$PY_BIN"

spark-submit \
  --master "${SPARK_MASTER_URL:-local[*]}" \
  --packages "${GRAPHFRAMES_PKG:-io.graphframes:graphframes-spark4_2.13:0.11.0}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-1g}" \
  --executor-memory "${SPARK_EXECUTOR_MEMORY:-1g}" \
  --conf spark.sql.shuffle.partitions="${SPARK_SHUFFLE_PARTITIONS:-8}" \
  src/graph/bearing_graph.py
