#!/usr/bin/env bash
set -euo pipefail

echo "=== [1/3] Creating Python virtual environment (.venv) ==="
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

echo "=== [2/3] Checking core tools on Ubuntu ==="
command -v java >/dev/null && java -version || echo "[WARN] Java not found (install openjdk-17-jdk or openjdk-21-jdk)"
command -v spark-submit >/dev/null && spark-submit --version 2>&1 | head -n 5 || echo "[WARN] spark-submit not in PATH (check SPARK_HOME)"
command -v influx >/dev/null || echo "[INFO] InfluxDB CLI not found. Install InfluxDB v2 OSS: https://docs.influxdata.com/influxdb/v2/install/"
[ -d "${KAFKA_HOME:-/opt/kafka}" ] && echo "[OK] Kafka found at ${KAFKA_HOME:-/opt/kafka}" || echo "[INFO] Kafka not found at ${KAFKA_HOME:-/opt/kafka}. Download Kafka 3.9+/4.x (KRaft mode) and extract to /opt/kafka."

echo "=== [3/3] Next steps ==="
echo "1. Copy config/settings.env.example -> config/settings.env and fill in SPARK_MASTER_URL & INFLUX_TOKEN."
echo "2. Start services with: bash scripts/02_start_services.sh"
