# TIẾN ĐỘ ĐỒ ÁN — ĐỀ TÀI 19: DIGITAL TWIN 3D VÒNG BI (NASA IMS BEARING)

- **Cập nhật lần cuối:** 26/12/2026
- **Deadline nội bộ (xong 100%):** 05/01/2027 *(còn **10 ngày**)*
- **Dự kiến thuyết trình:** 06/01 – 08/01/2027
- **Repository nhóm:** https://github.com/uyennhitranmai19/ims-bearing-digital-twin.git
- **Trạng thái chung:** **Đang ở cuối CP2 / đầu CP3 — vượt kế hoạch khoảng 3 ngày** (toàn bộ luồng end-to-end Docker + GraphFrames đã chạy thông 100%, chỉ còn push GitHub, các hạng mục nâng cao ăn điểm báo cáo và làm Báo cáo/Slide/Video).

---

## 1. Tổng quan theo 4 mốc Checkpoint

| Mốc | Hạn theo kế hoạch | Trạng thái | Tiến độ | Ghi chú thực tế |
| :--- | :---: | :---: | :---: | :--- |
| **CP1 — Khung code & Hạ tầng** | 24/12/2026 | ✅ Hoàn thành | **100%** | Dataset IMS + `roller_bearing.obj`, cấu trúc repo, Docker Compose 4 container (`Spark 4.0.0`, `Kafka 4.0.0`, `InfluxDB 2.7`) + bộ script Ubuntu dự phòng. |
| **CP2 — MVP CSV → Kafka → Spark → InfluxDB → Web 3D Live** | 29/12/2026 | 🟢 Gần xong | **95%** | Toàn bộ luồng đã chạy thông 100% trên Docker (0 lỗi). Chỉ còn **push bộ khung lên GitHub** để 3 thành viên còn lại `git pull`. |
| **CP3 — Big Data Raw 20 kHz, GraphFrames & Tuning** | 02/01/2027 | 🟡 Đang làm | **30%** | **Xong `GraphFrames`** (PageRank + tách 10/10 bộ phận lưới 3D + BFS). Còn Raw 20 kHz ETL (TV1), đánh giá từng lớp lỗi (TV2), benchmark Spark UI (TV3). |
| **CP4 — Báo cáo, Slide, Video & Tổng duyệt** | 05/01/2027 | ⬜ Chưa bắt đầu | **0%** | Viết Báo cáo Word + PDF (7 mục bắt buộc), Slide PPTX, quay Video cài đặt & demo, tổng duyệt. |

---

## 2. Chi tiết những việc ĐÃ XONG (có kết quả chạy thật trên Docker Spark 4.0.0)

- [x] **Tổ chức dữ liệu & lưu trữ:** Gọn bộ dữ liệu chỉ giữ `2_IMS_Bearing/` + `roller_bearing.obj` (~1.03 GB trên ổ `E:\`, nối NTFS Junction sang `D:\` để không tốn OneDrive; `.gitignore` đã chặn sạch `.rar`, `.zip`, `.env`, `checkpoints/`, `output/`, `models/`).
- [x] **Tài liệu nền:** Hoàn thiện `docs/PROPOSAL.md`, `docs/DOCKER_GUIDE.md`, `GLOSSARY.md`, `README.md`, `docs/adr/0001-dataset-storage-junction.md`.
- [x] **Hạ tầng Docker Compose (`docker-compose.yml` + `docker/Dockerfile.spark`):**
  - 4 container chạy ổn định: `ims-spark-master` (`:8080`, `:7077`, `:4040`, `:8000`), `ims-spark-worker` (`:8081`, 2 cores / 2G RAM), `ims-kafka` (`:9092` KRaft), `ims-influxdb` (`:8086`, Org `Team 3`, Bucket `ims_bearing`).
  - *(Dự phòng)* Cụm máy ảo Ubuntu (`ubuntu-spark`) cũng đã cài sẵn Spark 4.3.0, Kafka 4.4.0, InfluxDB 2.8.0 và chạy pass Batch ETL / MLlib / GraphFrames.
- [x] **Batch ETL (`src/etl/etl_features_csv.py`):**
  - Đọc CSV, tính Window Functions (`SMA5`, `lag`), truy vấn Spark SQL CTE, ghi **37.844 dòng** ra Parquet phân vùng theo `test_set` (`output/parquet/ims_features/`).
- [x] **Huấn luyện MLlib Pipeline (`src/ml/train_pipeline.py`):**
  - `KMeans (k=3)` đạt **Silhouette = 0.7684** (Cluster 0 Khỏe `n=27.439`, Cluster 1 Cảnh báo `n=10.017`, Cluster 2 Nguy hiểm `n=388`).
  - `RandomForestClassifier` đạt **Accuracy = 98.41%**, **F1 = 0.9843**. Đã lưu 2 `PipelineModel` tại `models/bearing_pipeline/`.
- [x] **GraphFrames (`src/graph/bearing_graph.py`):**
  - Đồ thị 4 vòng bi trên trục: `PageRank` (`B2, B3 = 1.2982`; `B1, B4 = 0.7018`).
  - Đồ thị lưới 3D `roller_bearing.obj` (480 đỉnh, 2.496 cạnh có hướng): `ConnectedComponents` tự tách chuẩn **10/10 bộ phận** (`outer=144`, `inner=144`, `roller_0..7=24`) + `BFS` chạy pass (đã fix checkpoint dùng chung + `shuffle.partitions=4`).
- [x] **Streaming Live End-to-End (`src/streaming/kafka_producer.py` → `stream_to_influx.py` → `src/api/server.py`):**
  - Bắn thành công 60/60 sự kiện thật từ Set 2 vào Kafka topic `ims-bearing-telemetry`.
  - Spark Structured Streaming nạp `PipelineModel`, chấm điểm real-time và ghi đủ **60/60 điểm** vào InfluxDB (`Team 3 / ims_bearing`).
  - `GET http://localhost:8000/api/latest` trả JSON trực tiếp (`B1: Outer_Race_Fault`, `B4: Healthy`).
  - Producer đã hỗ trợ `--stride` và `--start-pct` để tua nhanh vòng đời Khỏe → Hỏng trong ~25 giây khi thuyết trình.
- [x] **Web 3D Digital Twin (`web_demo/index.html` + `web_demo/data.js`):**
  - Dựng sẵn 3D bằng HTML5 Canvas thuần (không phụ thuộc CDN): xoay 360°, zoom, xem cụm 4 vòng bi hoặc soi riêng 1 vòng bi, biểu đồ `RMS`/`Kurtosis`.
  - Đã tích hợp **2 chế độ chuyển đổi trực tiếp**: **`● Live (InfluxDB)`** (gọi `/api/latest` mỗi 1,5 giây, tô đỏ đúng *Outer / Inner / 8 Rollers* theo dự đoán thật của Spark MLlib) và **`Offline Demo`** (dự phòng an toàn lúc thuyết trình).

---

## 3. Việc CÒN LẠI (xếp theo thứ tự ưu tiên)

### Việc chung (làm ngay hôm nay — 26/12)
- [ ] **Push bộ khung code sạch lên GitHub nhóm** (`origin/main`) sau khi kiểm tra không lọt `.env`, `checkpoints/`, `output/`, `models/`, file `.rar`.
- [ ] Gửi `docs/DOCKER_GUIDE.md` + `docs/PROGRESS.md` để 3 bạn còn lại clone repo, bật `docker compose up -d` và chạy thử 1 lượt.

### Việc nâng cao ăn điểm Big Data & Báo cáo (27/12 → 02/01 — CP3)
- [ ] **TV1 — ETL dữ liệu thô 20 kHz (`src/etl/etl_raw_20khz.py`):** Giải nén `2nd_test.rar` (984 file, >100 MB), viết PySpark RDD/DataFrame đọc dữ liệu thô tính `rms`, `kurtosis`, `skewness`, `variance`, `peak2peak` *(tùy chọn thêm FFT)* để minh họa xử lý dữ liệu lớn thật trên Spark UI.
- [ ] **TV2 — Hoàn thiện đánh giá MLlib (`src/ml/train_pipeline.py`):** In thêm **Confusion Matrix** và **Precision / Recall / F1 riêng từng lớp lỗi (`1, 2, 3`)** (do lớp `Healthy` chiếm ~93%, chỉ báo Accuracy tổng sẽ dễ bị hỏi vặn lúc vấn đáp) + xuất biểu đồ kết quả.
- [ ] **TV3 — Benchmark tinh chỉnh tham số Spark & chụp Spark UI:** Chạy so sánh 2–3 cấu hình `spark-submit` (`spark.sql.shuffle.partitions`, `--executor-memory`, `AQE`, `cache()`), lập bảng thời gian thực thi + chụp ảnh **Spark UI (`:8080`, `:4040`)** và **InfluxDB Data Explorer (`:8086`)**.
- [ ] **TV4 — Tinh chỉnh giao diện Web 3D & chuẩn bị khung Báo cáo/Slide:** Test kịch bản demo live 25 giây từ Khỏe → Cảnh báo → Hỏng vòng ngoài B1 (và thử Set 1 nếu kịp); dựng dàn ý Word + Slide PowerPoint.

### Giai đoạn hoàn thiện sản phẩm nộp (03/01 → 05/01 — CP4)
- [ ] **Báo cáo (Word + PDF)** phủ đủ **7 mục bắt buộc** theo `Yeu cau thuyet trinh_v4.pdf`:
  - [ ] 1. Phát biểu bài toán Big Data & mô tả bộ dữ liệu NASA IMS Bearing (+ giải thích giới hạn ảnh nhiệt suy diễn từ RMS).
  - [ ] 2. Tổng quan HQT NoSQL (**InfluxDB**) và hệ sinh thái công cụ (Spark, Kafka, GraphFrames).
  - [ ] 3. Ưu / khuyết điểm, so sánh InfluxDB với MySQL / MongoDB cho chuỗi thời gian IoT.
  - [ ] 4. Case study thực tế (Digital Twin + bảo trì dự đoán trong công nghiệp).
  - [ ] 5. Mô hình kiến trúc hệ thống tổng thể (Batch + Streaming + 3D Digital Twin).
  - [ ] 6. Hướng dẫn cài đặt Linux/Docker, kết nối Spark, tinh chỉnh tham số & ảnh chụp Spark UI.
  - [ ] 7. Minh họa chạy xử lý dữ liệu lớn & kết quả chẩn đoán thực nghiệm.
- [ ] **Slide thuyết trình (PowerPoint)** ngắn gọn, trực quan, nhiều hình kiến trúc & ảnh chạy thật.
- [ ] **Gói mã nguồn & dữ liệu minh họa** sạch, có `README.md` rõ ràng để thầy có thể chạy lại.
- [ ] **Video hướng dẫn cài đặt & demo chạy live** (dự phòng khi thuyết trình trên lớp).
- [ ] **Tổng duyệt nhóm (05/01):** Chạy thử thuyết trình 15–20 phút + chuẩn bị câu hỏi Q&A.
