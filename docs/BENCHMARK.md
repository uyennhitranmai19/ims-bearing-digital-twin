# Spark Performance Benchmark

Môi trường: Spark 4.0.0 standalone (Docker), 1 worker (2 core, 2 GB).

## 1. Kết quả đo hiệu năng (6 cấu hình x 3 lần)

Dữ liệu: dataset/2_IMS_Bearing/processed_features/test*_features.csv (khoảng 6,2 MiB)

| Cấu hình | shuffle.partitions | executor-memory | AQE | cache | Trung vị (s) | 3 lần đo (s) |
|---|---|---|---|---|---|---|
| A | 200 | 1g | false | no | 6.03 | 6.03 5.95 6.60 |
| B | 8 | 1g | false | no | 3.86 | 3.86 3.86 3.92 |
| C | 4 | 1g | false | no | 3.93 | 3.84 3.93 3.95 |
| D | 200 | 2g | false | no | 6.14 | 6.08 6.48 6.14 |
| E | 200 | 1g | true | no | 3.95 | 3.86 3.95 4.18 |
| F | 200 | 1g | false | yes | 6.34 | 6.08 6.34 6.36 |

## 2. Nhận xét
- **`spark.sql.shuffle.partitions`**: giảm từ 200 (A) xuống 8 (B) hoặc 4 (C) nhanh hơn khoảng 35%, vì với dữ liệu nhỏ, chi phí lập lịch 200 task là đáng kể.
- **AQE (E)**: nhanh hơn A khoảng 34% dù vẫn khai báo 200 partition, vì Spark tự gộp partition lúc chạy. Số task của executor giảm từ 609 (A) xuống 12 (E).
- **`--executor-memory` (D)**: tăng lên 2g không cải thiện; chênh lệch nằm trong dao động giữa các lần đo.
- **`cache()` (F)**: không cải thiện (6.34 s so với 6.03 s, vẫn trong dao động của A). Dữ liệu nhỏ và kết quả chỉ được dùng lại một lần.
- **Hạn chế**: kết luận chỉ áp dụng cho dữ liệu CSV cỡ vài MiB, chưa đại diện cho ETL raw 20 kHz.

## 3. Bằng chứng Spark UI (`:4040` và `:8080`)
- Spark Application UI (`:4040`) ghi nhận Stages, Tasks và Executors. Spark Master UI (`:8080`) cho thấy các lần đo `bench-A` đến `bench-F` đều `FINISHED`.

![Spark Application UI 4040](images/spark_ui_4040.jpg)
![Spark Master UI 8080](images/spark_master_8080.jpg)
