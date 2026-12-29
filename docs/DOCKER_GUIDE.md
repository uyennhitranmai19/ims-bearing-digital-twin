# Hướng dẫn dùng Docker cho cả nhóm (IMS Bearing Digital Twin)

## 1. Hiểu nhanh 3 khái niệm (1 phút)
- **Image:** bản cài mẫu (giống file `.iso` / bộ cài Spark, Kafka, InfluxDB đã dựng sẵn).
- **Container:** 1 "hộp Linux" đang chạy được tạo ra từ Image (nhóm mình có 5 hộp: `spark-master`, `spark-worker`, `kafka`, `influxdb`, `minio`).
- **`docker-compose.yml`:** file danh sách dặn Docker **bật cùng lúc cả 5 hộp đó**, tự nối mạng nội bộ và gắn thư mục code `Final Project/` vào `/opt/project` trong Spark.

> **Sửa code ở đâu?** Vẫn sửa file Python ngay trên **VS Code ở Windows/Mac** bình thường — container tự nhìn thấy file mới ngay lập tức, không cần copy qua lại!
>
> **Lưu ý riêng cho máy Windows dùng Junction `dataset/` (`D:\` → `E:\`):** Docker Desktop có thể thấy `dataset/` trống khi mount xuyên Junction. Nếu gặp trường hợp đó, thêm 1 dòng mount thẳng đường dẫn ổ `E:\` vào `volumes:` hoặc clone repo ra thư mục thường (bộ CSV nhẹ & `roller_bearing.obj` đã có sẵn trong repo).

---

## 2. 5 bước chạy toàn bộ đồ án bằng Docker

> **Trước khi gõ lệnh:** mở **Docker Desktop** lên và chờ góc trái dưới báo xanh **Engine running**.

### Bước 1: Bật cụm 4 hộp (lần đầu tải image mất vài phút)
```bash
cd "Final Project"
docker compose up -d --build
```
Kiểm tra các hộp đã xanh (`Up`):
```bash
docker compose ps
```
Mở trình duyệt kiểm tra:
- **Spark Master UI:** http://localhost:8080
- **Spark Worker UI:** http://localhost:8081
- **InfluxDB UI:** http://localhost:8086 *(tự động khởi tạo sẵn ở lần chạy đầu: User `admin` / Pass `password123`, Org `uit-bigdata`, Bucket `ims_bearing`, Token mặc định `ims-dev-token-team3` — không cần bấm Get Started! Nếu muốn đổi riêng cho máy mình thì điền vào `.env`)*
- **MinIO Console (Object Storage S3):** http://localhost:9001 *(API `:9000`, User `admin` / Pass `password123`)*

### Bước 2: Chạy Batch ETL (TV1)
```bash
docker exec -it ims-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.sql.shuffle.partitions=8 \
  src/etl/etl_features_csv.py
```

### Bước 3: Train MLlib Pipeline (TV2)
```bash
docker exec -it ims-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.sql.shuffle.partitions=8 \
  src/ml/train_pipeline.py
```

### Bước 4: Chạy GraphFrames (TV2)
```bash
docker exec -it ims-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages io.graphframes:graphframes-spark4_2.13:0.11.0 \
  src/graph/bearing_graph.py
```

### Bước 5: Chạy Streaming Live + Web 3D Digital Twin (TV3 & TV4)
*(Chỉ cần điền `INFLUX_ORG`, `INFLUX_BUCKET`, `INFLUX_TOKEN` vào file `.env` — cả Spark Streaming và Web API tự động đọc, không cần dán token lên dòng lệnh)*

- **Tab 1 — Bật Web 3D & API (`http://localhost:8000`):**
  ```bash
  docker exec -d ims-spark-master python3 src/api/server.py
  ```
- **Tab 2 — Spark Streaming đọc Kafka → chấm điểm MLlib → ghi InfluxDB:**
  ```bash
  docker exec -it ims-spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 \
    src/streaming/stream_to_influx.py
  ```
- **Tab 3 — Producer bắn dữ liệu Set 2 vào Kafka:**
  ```bash
  # Demo nhanh cả vòng đời từ Khỏe -> Hỏng (~30 giây)
  docker exec -it ims-spark-master python3 src/streaming/kafka_producer.py --set set2 --stride 15 --interval 0.1 --bootstrap kafka:29092

  # Hoặc nhảy thẳng tới đoạn 85% gần lúc hỏng vòng ngoài B1
  docker exec -it ims-spark-master python3 src/streaming/kafka_producer.py --set set2 --start-pct 0.85 --stride 2 --interval 0.15 --bootstrap kafka:29092
  ```
- Mở trình duyệt vào **`http://localhost:8000`** → bấm nút **`● Live (InfluxDB)`** trên góc phải để xem trục 3D tự nóng đỏ theo kết quả chấm điểm từ Spark MLlib!

---

## 3. Các lệnh Docker hay dùng nhất
| Muốn làm gì | Lệnh |
| :--- | :--- |
| Xem hộp nào đang chạy | `docker compose ps` |
| Xem log của Kafka / InfluxDB / Spark | `docker compose logs -f kafka` |
| Đi vào bên trong terminal Linux của Spark | `docker exec -it ims-spark-master bash` |
| Tắt cụm (giữ lại dữ liệu InfluxDB/Kafka) | `docker compose down` |
| Tắt và **xóa sạch làm lại từ đầu** | `docker compose down -v` |
| Kiểm tra dùng bao nhiêu RAM/CPU | `docker stats` |
