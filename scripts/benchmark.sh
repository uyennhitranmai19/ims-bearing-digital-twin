#!/usr/bin/env bash
# scripts/benchmark.sh            chạy 6 cấu hình x 3 lần -> output/benchmark/results.md
# scripts/benchmark.sh ui F       chạy riêng cấu hình F, giữ :4040 trong 180 giây để chụp
set -euo pipefail
cd "$(dirname "$0")/.."

RAW_DIR=dataset/2_IMS_Bearing/2nd_test
if [ -d "$RAW_DIR" ]; then INPUT=$RAW_DIR; EXTRA=--raw; else
  INPUT="dataset/2_IMS_Bearing/processed_features/test*_features.csv"; EXTRA=""
  echo "[CẢNH BÁO] Không có $RAW_DIR: chỉ chạy thử trên CSV, đừng đưa số này vào báo cáo."
fi

# tên | shuffle.partitions | executor-memory | AQE | cache
CONFIGS=("A 200 1g false no" "B 8 1g false no" "C 4 1g false no"
         "D 200 2g false no" "E 200 1g true no" "F 200 1g false yes")

run() {  # cấu hình, hold
  read -r name parts mem aqe cache <<<"$1"
  local flag=""; [ "$cache" = yes ] && flag=--cache
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --executor-memory "$mem" --executor-cores 2 \
    --conf spark.sql.shuffle.partitions="$parts" --conf spark.sql.adaptive.enabled="$aqe" \
    scripts/benchmark_job.py --input "$INPUT" $EXTRA $flag --label "$name" --hold "$2"
}

if [ "${1:-}" = ui ]; then
  for c in "${CONFIGS[@]}"; do [ "${c%% *}" = "${2:-A}" ] && run "$c" 180; done
  exit 0
fi

OUT=output/benchmark; mkdir -p $OUT; : > $OUT/raw.csv
run "${CONFIGS[0]}" 0 > $OUT/warmup.log 2>&1 || { tail -30 $OUT/warmup.log; exit 1; }
for rep in 1 2 3; do
  for c in "${CONFIGS[@]}"; do
    name=${c%% *}
    run "$c" 0 > "$OUT/$name-$rep.log" 2>&1 || { tail -30 "$OUT/$name-$rep.log"; exit 1; }
    grep '^BENCH,' "$OUT/$name-$rep.log" | tee -a $OUT/raw.csv
  done
done

{
  echo "Dữ liệu: $INPUT"
  echo
  echo "| Cấu hình | shuffle.partitions | executor-memory | AQE | cache | Trung vị (s) | 3 lần đo (s) |"
  echo "|---|---|---|---|---|---|---|"
  for c in "${CONFIGS[@]}"; do
    read -r name parts mem aqe cache <<<"$c"
    times=$(awk -F, -v n="$name" '$2==n{print $4}' $OUT/raw.csv)
    echo "| $name | $parts | $mem | $aqe | $cache | $(echo "$times" | sort -n | sed -n 2p) | $(echo $times) |"
  done
} | tee $OUT/results.md
