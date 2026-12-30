#!/usr/bin/env bash
# Khởi chạy cụm 5 container, chờ sẵn sàng, tạo topic. Thêm --clean để XÓA volume và làm lại từ đầu.
set -euo pipefail
cd "$(dirname "$0")/.."

[ "${1:-}" = "--clean" ] && docker compose down -v
docker compose up -d --build

wait_for() {  # tên, url
  for _ in $(seq 1 60); do
    curl -fs -o /dev/null "$2" && { echo "[OK] $1"; return 0; }
    sleep 2
  done
  echo "[LỖI] $1 không phản hồi: xem 'docker compose logs'"; exit 1
}
wait_for "Spark Master" http://localhost:8080
wait_for "Spark Worker" http://localhost:8081
wait_for "InfluxDB"     http://localhost:8086/health
wait_for "MinIO"        http://localhost:9000/minio/health/live

for i in $(seq 1 30); do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
    --create --if-not-exists --topic ims-bearing-telemetry --partitions 4 --replication-factor 1 && break
  [ "$i" = 30 ] && { echo "[LỖI] Kafka chưa sẵn sàng"; exit 1; }
  sleep 2
done
docker compose ps
