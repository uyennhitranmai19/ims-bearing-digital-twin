#!/usr/bin/env bash
# Tạo bucket digital-twin-assets, upload mesh 3D và 1 file Parquet mẫu (chạy ETL trước).
set -euo pipefail
cd "$(dirname "$0")/.."

OBJ=dataset/5_3D_Models_Digital_Twin/roller_bearing.obj
PARQUET=$(find output/parquet/ims_features -name '*.parquet' 2>/dev/null | sed -n "1p")
[ -n "$PARQUET" ] || { echo "Chưa có Parquet: chạy scripts/stream_demo.sh prepare"; exit 1; }

docker compose cp "$OBJ" minio:/tmp/roller_bearing.obj
docker compose cp "$PARQUET" minio:/tmp/sample.parquet
docker compose exec -T minio sh -c '
  MC=$(command -v mc || command -v mcli) && $MC alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" &&
  $MC mb --ignore-existing local/digital-twin-assets &&
  $MC cp /tmp/roller_bearing.obj local/digital-twin-assets/3d/ &&
  $MC cp /tmp/sample.parquet local/digital-twin-assets/parquet/ &&
  $MC ls --recursive local/digital-twin-assets'
