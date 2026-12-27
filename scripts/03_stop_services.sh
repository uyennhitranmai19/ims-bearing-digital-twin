#!/usr/bin/env bash
set -euo pipefail

[ -f config/settings.env ] && { set -a; source config/settings.env; set +a; }
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export KAFKA_HOME="${KAFKA_HOME:-$HOME/bigdata-tools/kafka}"
export PATH="$JAVA_HOME/bin:$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH"

echo "=== Stopping Kafka ==="
[ -x "$KAFKA_HOME/bin/kafka-server-stop.sh" ] && "$KAFKA_HOME/bin/kafka-server-stop.sh" || true

echo "=== Stopping InfluxDB ==="
pkill -f "influxd" || true

echo "=== Stopping Spark Standalone (optional: comment out if keeping Spark running) ==="
[ -x "$SPARK_HOME/sbin/stop-worker.sh" ] && "$SPARK_HOME/sbin/stop-worker.sh" || true
[ -x "$SPARK_HOME/sbin/stop-master.sh" ] && "$SPARK_HOME/sbin/stop-master.sh" || true

echo "=== Done ==="
