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

SPARK_VER="${SPARK_VERSION:-4.3.0}"
SCALA_VER="${SCALA_BINARY_VERSION:-2.13}"

spark-submit \
  --master "${SPARK_MASTER_URL:-local[*]}" \
  --packages "org.apache.spark:spark-sql-kafka-0-10_${SCALA_VER}:${SPARK_VER}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-1g}" \
  --executor-memory "${SPARK_EXECUTOR_MEMORY:-1g}" \
  --executor-cores "${SPARK_EXECUTOR_CORES:-2}" \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.shuffle.partitions="${SPARK_SHUFFLE_PARTITIONS:-8}" \
  src/streaming/stream_to_influx.py
