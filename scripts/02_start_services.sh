#!/usr/bin/env bash
set -euo pipefail

[ -f config/settings.env ] && { set -a; source config/settings.env; set +a; }
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export KAFKA_HOME="${KAFKA_HOME:-$HOME/bigdata-tools/kafka}"
export INFLUX_BIN="${INFLUX_BIN:-$HOME/bigdata-tools/influxdb2/influxd}"
export INFLUX_DATA="${INFLUX_DATA:-$HOME/bigdata-tools/influxdb2-data}"
export PATH="$JAVA_HOME/bin:$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH"

mkdir -p logs "$INFLUX_DATA"

echo "=== [1/3] Spark Standalone ==="
if pgrep -f "org.apache.spark.deploy.master.Master" >/dev/null 2>&1; then
  echo "[OK] Spark Master already running."
elif [ -x "$SPARK_HOME/sbin/start-master.sh" ]; then
  "$SPARK_HOME/sbin/start-master.sh"
  "$SPARK_HOME/sbin/start-worker.sh" "${SPARK_MASTER_URL:-spark://$(hostname -I | awk '{print $1}'):7077}"
else
  echo "[SKIP] $SPARK_HOME/sbin/start-master.sh not found."
fi

echo "=== [2/3] InfluxDB v2 ==="
if pgrep -f "influxd" >/dev/null 2>&1; then
  echo "[OK] InfluxDB already running."
elif [ -x "$INFLUX_BIN" ]; then
  nohup "$INFLUX_BIN" \
    --bolt-path "$INFLUX_DATA/influxd.bolt" \
    --engine-path "$INFLUX_DATA/engine" \
    --http-bind-address :8086 \
    > logs/influxdb.log 2>&1 < /dev/null &
  echo "[OK] Started user-space influxd (port 8086)."
elif command -v systemctl >/dev/null; then
  sudo systemctl start influxdb || true
fi

echo "=== [3/3] Apache Kafka (KRaft mode) ==="
if pgrep -f "kafka.Kafka" >/dev/null 2>&1; then
  echo "[OK] Kafka already running."
elif [ -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]; then
  if [ -f "$KAFKA_HOME/config/server.properties" ]; then
    KAFKA_CFG="$KAFKA_HOME/config/server.properties"
  else
    KAFKA_CFG="$KAFKA_HOME/config/kraft/server.properties"
  fi
  export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xmx512M -Xms256M}"
  nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_CFG" > logs/kafka.log 2>&1 < /dev/null &
  sleep 5
  "$KAFKA_HOME/bin/kafka-topics.sh" --create --if-not-exists \
    --topic "${KAFKA_TOPIC:-ims-bearing-telemetry}" \
    --bootstrap-server "${KAFKA_BOOTSTRAP:-localhost:9092}" \
    --partitions 4 --replication-factor 1 || true
else
  echo "[SKIP] Kafka not found at $KAFKA_HOME"
fi

echo "=== Startup complete ==="
