#!/usr/bin/env bash
# Cách dùng:
#   scripts/stream_demo.sh prepare            # ETL + train (chỉ cần 1 lần)
#   scripts/stream_demo.sh stream             # Terminal 1: Spark Structured Streaming
#   scripts/stream_demo.sh produce set2       # Terminal 2: Producer (set1 | set2 | set3)
set -euo pipefail
cd "$(dirname "$0")/.."

submit() {
  docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy2 \
    --conf spark.sql.shuffle.partitions=8 "$@"
}

case "${1:-}" in
  prepare)
    submit src/etl/etl_features_csv.py
    submit src/ml/train_pipeline.py ;;
  stream)
    submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 src/streaming/stream_to_influx.py ;;
  produce)
    set_name="${2:-set2}"; shift $(( $# > 1 ? 2 : 1 ))
    docker compose exec spark-master python3 src/streaming/kafka_producer.py \
      --set "$set_name" --stride 5 --interval 0.05 --bootstrap kafka:29092 "$@" ;;
  *) sed -n '2,5p' "$0"; exit 1 ;;
esac
