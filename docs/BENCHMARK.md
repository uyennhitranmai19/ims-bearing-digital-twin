# Spark Performance Benchmark

## 1. Kết quả đo hiệu năng (6 cấu hình x 3 lần)

Dữ liệu: dataset/2_IMS_Bearing/processed_features/test*_features.csv

| Cấu hình | shuffle.partitions | executor-memory | AQE | cache | Trung vị (s) | 3 lần đo (s) |
|---|---|---|---|---|---|---|
| A | 200 | 1g | false | no | 6.03 | 6.03 5.95 6.60 |
| B | 8 | 1g | false | no | 3.86 | 3.86 3.86 3.92 |
| C | 4 | 1g | false | no | 3.93 | 3.84 3.93 3.95 |
| D | 200 | 2g | false | no | 6.14 | 6.08 6.48 6.14 |
| E | 200 | 1g | true | no | 3.95 | 3.86 3.95 4.18 |
| F | 200 | 1g | false | yes | 6.34 | 6.08 6.34 6.36 |

## 2. Nhận xét nhanh
- **Ảnh hưởng của `spark.sql.shuffle.partitions`**: So sánh cấu hình A (`200`), B (`8`) và C (`4`) cho thấy giảm số partition giúp giảm overhead lập lịch task trên tập dữ liệu nhỏ/vừa.
- **Ảnh hưởng của `--executor-memory`**: So sánh cấu hình A (`1g`) và D (`2g`) đánh giá tác động của bộ nhớ executor lên thời gian xử lý.
- **Ảnh hưởng của AQE (`E`) và `cache()` (`F`)**: AQE tự động tối ưu phân vùng shuffle; `cache()` đặt sau `Window` giúp tiết kiệm tính toán ở action thứ 2 (`agg().collect()`).

## 3. Bằng chứng Spark Master UI (`:8080`)
- Đã xác nhận đủ 6 cấu hình `bench-A` đến `bench-F` hoàn thành (`FINISHED`), phân bổ đúng số core (`2`) và bộ nhớ executor (`1024 MiB` / `2.0 GiB`).
- *Ghi chú về `:4040`*: Giao diện Spark Application UI (`:4040`) không mở trực tiếp từ host qua proxy Docker Desktop trên macOS trong phiên chụp; toàn bộ bằng chứng thực thi đã được ghi nhận qua Spark Master UI (`:8080`).

![Spark Master UI 8080](images/spark_master_8080.jpg)
