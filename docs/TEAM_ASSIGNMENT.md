# PHÂN CÔNG CÔNG VIỆC NHÓM (3 THÀNH VIÊN) — ĐỀ TÀI 19: IMS BEARING DIGITAL TWIN

- **Môn học:** Công nghệ phân tích dữ liệu lớn (UIT — ThS. Nguyễn Hồ Duy Trí)
- **Nhóm thực hiện:** **Cường (PM)**, **Nhi**, **Hương**
- **Cập nhật:** 27/12/2026
- **Deadline nội bộ (hoàn thiện 100%):** **05/01/2027** *(còn 9 ngày)*
- **Dự kiến thuyết trình:** **06/01 – 08/01/2027**
- **Repo GitHub nhóm:** https://github.com/uyennhitranmai19/ims-bearing-digital-twin.git
- **Link Google Drive tải Full Dataset RAW (~1.02 GB):** https://drive.google.com/drive/folders/1GKvltro-X4DDqGP1MMBy30caH1p2T0p7
- **Hướng dẫn chạy Docker 5 container:** [`docs/DOCKER_GUIDE.md`](./DOCKER_GUIDE.md)

> **Lưu ý đầu vào chung:** Bộ khung MVP (Docker 5 container, ETL CSV, MLlib cơ bản, GraphFrames, Streaming Live, Web 3D) đã chạy thông. Từ mốc này, **3 thành viên làm song song trên 3 nhánh Git riêng**, không sửa trùng file nhau và nghiệm thu theo **Data Contract** ở Mục 3.

---

## 1. Sơ đồ ranh giới công việc của 3 người

```mermaid
flowchart LR
    subgraph P1 ["Nhi: Batch Big Data 20 kHz & MLlib"]
        RAW["2nd_test.rar (20 kHz)\n~20 triệu dòng"] --> ETL["src/etl/\nPySpark RDD/DF -> Parquet"]
        ETL --> ML["src/ml/\nMLlib: KMeans + RF\nConfusion Matrix & So sánh"]
    end

    subgraph P2 ["Hương: Hạ tầng, Streaming & Spark Tuning"]
        INFRA["Docker 5 containers\nSpark 4.0 + Kafka + InfluxDB + MinIO"]
        STR["src/streaming/\nKafka -> Spark Streaming -> InfluxDB"]
        TUNE["docs/BENCHMARK.md\nTuning Spark + Ảnh Spark UI"]
    end

    subgraph PM ["Cường (PM): Web 3D & Data Control Plane"]
        GF["src/graph/\nGraphFrames 3D + PageRank"]
        API["src/api/server.py\n/api/latest, /api/history, /api/system-status"]
        WEB["web_demo/index.html\n3D Digital Twin + Bảng giám sát Data"]
    end

    ML -->|"PipelineModel (Data Contract #1)"| STR
    STR -->|"InfluxDB bearing_telemetry (Data Contract #2)"| API
    INFRA -->|"Health Spark/Influx/MinIO"| API
    GF -->|"graph_stats.json"| WEB
    API --> WEB
```

---

## 2. Chi tiết nhiệm vụ từng thành viên

### 2.1. Cường (PM) — Web 3D Digital Twin, Data Control Plane & GraphFrames
- **Nhánh Git:** `feat/cuong-web-control`
- **Thư mục sở hữu:** `src/graph/`, `src/api/`, `web_demo/`
- **Nhiệm vụ kỹ thuật (FE + đụng tay vào Data thật):**
  - [ ] **GraphFrames (`src/graph/bearing_graph.py`):** Chạy và xuất kết quả `PageRank` (4 vòng bi), `ConnectedComponents` (tách 10 bộ phận lưới 3D `roller_bearing.obj`) và `BFS` ra `web_demo/graph_stats.json`.
  - [ ] **InfluxDB Flux & API giám sát (`src/api/server.py`):**
    - Viết truy vấn **Flux** bổ sung endpoint `GET /api/history` (lấy 50–100 điểm lịch sử gần nhất từ InfluxDB để vẽ đồ thị ngay khi mở trang).
    - Bổ sung endpoint `GET /api/system-status` kiểm tra sống/chết thật của **Spark Master (`:8080`)**, **InfluxDB (`:8086`)**, **MinIO (`:9000`)** và kiểm tra sự tồn tại của Parquet / `PipelineModel`.
  - [ ] **Web 3D Control Panel (`web_demo/index.html`):**
    - Nối `/api/history` + `/api/system-status` (hiển thị thanh trạng thái hệ thống Xanh/Đỏ ngay trên giao diện).
    - Hiển thị thẻ kết quả **GraphFrames thật** (`PageRank` từng vòng bi & 10 bộ phận tách từ lưới 3D).
    - Kiểm thử hiển thị rõ nét trên máy chiếu cho cả 2 chế độ **Live (InfluxDB)** và **Offline Demo dự phòng**.
- **Nhiệm vụ quản lý (PM):**
  - [ ] Kiểm tra & bấm Merge Pull Request của **Nhi** và **Hương** theo **Data Contract** (Mục 3).
  - [ ] Theo dõi 3 mốc chốt ngày `29/12`, `02/01`, `05/01`.
- **Phần Báo cáo, Slide & Thuyết trình (~5–6 phút):**
  - [ ] Viết **Mục 4 (Case study thực tế):** ứng dụng Digital Twin + bảo trì dự đoán ngoài công nghiệp (Siemens / GE / SKF...).
  - [ ] Viết phần **GraphFrames & Giao diện Web 3D Digital Twin**, Kết luận & Hướng phát triển.
  - [ ] Điều khiển trực tiếp màn hình Web 3D lúc demo live & tổng hợp gói nộp Classroom cuối cùng.

---

### 2.2. Nhi — Batch Big Data 20 kHz & MLlib
- **Nhánh Git:** `feat/nhi-etl-mllib`
- **Thư mục sở hữu:** `src/etl/`, `src/ml/`
- **Nhiệm vụ kỹ thuật:**
  - [ ] **ETL dữ liệu thô 20 kHz (`src/etl/etl_raw_20khz.py`):**
    - Tải `2nd_test.rar` (`81.6 MB`) từ Google Drive nhóm, giải nén (984 file × 20.480 điểm = **>20 triệu mẫu**).
    - Viết PySpark RDD/DataFrame đọc trực tiếp dữ liệu raw 20 kHz, trích xuất `rms`, `kurtosis`, `skewness`, `variance`, `peak2peak` *(cộng điểm nếu thêm FFT cơ bản)*, Window Functions (`rms_sma5`, `kurt_sma5`) và lưu ra Parquet.
    - Ghi bảng so sánh dung lượng & thời gian đọc giữa **Raw/CSV vs Parquet** + chạy các truy vấn **Spark SQL** thống kê suy thoái theo ngày.
  - [ ] **Nâng cấp đánh giá & so sánh MLlib (`src/ml/train_pipeline.py`):**
    - Xuất **Confusion Matrix** và **Precision / Recall / F1 riêng từng lớp lỗi (`0, 1, 2, 3`)** (giải thích bài toán mất cân bằng lớp vì `Healthy` chiếm ~93%).
    - Thử nghiệm & lập bảng so sánh ít nhất **2 mô hình phân loại MLlib** (VD: `RandomForestClassifier` vs `DecisionTreeClassifier` hoặc `LogisticRegression`) và thử `KMeans` với `k = 2, 3, 4` (so sánh `Silhouette Score`) để chứng minh lý do chọn cấu hình cuối.
    - Lưu lại bộ `PipelineModel` tốt nhất vào `models/bearing_pipeline/{kmeans, rf_classifier}`.
- **Phần Báo cáo, Slide & Thuyết trình (~5–6 phút):**
  - [ ] Viết **Mục 1:** Phát biểu bài toán Big Data, mô tả chi tiết dữ liệu NASA IMS Bearing (ghi rõ ảnh nhiệt 3D được suy diễn từ năng lượng rung RMS).
  - [ ] Viết **Mục 7 (phần Batch & AI):** Minh họa kết quả ETL 20 triệu dòng, so sánh CSV vs Parquet, bảng đánh giá & so sánh mô hình MLlib.

---

### 2.3. Hương — Hạ tầng Docker, Kafka Streaming, MinIO & Spark Tuning
- **Nhánh Git:** `feat/huong-infra-tuning`
- **Thư mục sở hữu:** `docker-compose.yml`, `src/streaming/`, `scripts/`, `docs/BENCHMARK.md`
- **Nhiệm vụ kỹ thuật:**
  - [ ] **Hạ tầng 5 container & MinIO:**
    - Kiểm thử khởi chạy sạch cụm 5 container (`ims-spark-master`, `ims-spark-worker`, `ims-kafka`, `ims-influxdb`, `ims-minio`).
    - Mở **MinIO Console (`http://localhost:9001`)**, tạo bucket mẫu (VD: `digital-twin-assets`), upload `roller_bearing.obj` + 1 file Parquet mẫu và chụp ảnh minh họa Object Storage cho báo cáo.
  - [ ] **Streaming Live & NoSQL InfluxDB (`src/streaming/`):**
    - Kiểm thử chạy ổn định luồng **Kafka → Spark Structured Streaming → InfluxDB** cho cả **Set 2** (hỏng vòng ngoài B1) và **Set 1** (hỏng vòng trong B3 + con lăn B4).
    - Chạy truy vấn **Flux** & chụp biểu đồ chuỗi thời gian trên **InfluxDB Data Explorer (`http://localhost:8086`)**.
    - Lập bảng so sánh ưu/nhược điểm **InfluxDB vs MySQL vs MongoDB** cho dữ liệu chuỗi thời gian IoT.
  - [ ] **Benchmark tinh chỉnh tham số Spark (`docs/BENCHMARK.md`):**
    - Chạy cùng 1 job (ETL raw 20 kHz của Nhi hoặc ETL/MLlib) với ít nhất **3 cấu hình `spark-submit` khác nhau**: thay đổi `spark.sql.shuffle.partitions` (`200` vs `8` vs `4`), `--executor-memory` (`1G` vs `2G`), bật/tắt `AQE` (`spark.sql.adaptive.enabled`) và `cache()`.
    - Ghi bảng đo thời gian thực thi và **chụp ảnh Spark UI (`:8080`, `:4040`)** thể hiện Stages / Tasks / Executor.
- **Phần Báo cáo, Slide & Thuyết trình (~5–6 phút):**
  - [ ] Viết **Mục 2 & 3:** Tổng quan HQT NoSQL (**InfluxDB**) và công cụ sử dụng (Spark, Kafka, MinIO); ưu/khuyết điểm so với sản phẩm cùng loại.
  - [ ] Viết **Mục 5 & 6:** Kiến trúc hệ thống tổng thể, hướng dẫn cài đặt Docker/Linux, kết nối Spark và **kết quả tinh chỉnh tham số kèm ảnh Spark UI**.
  - [ ] Phụ trách bấm chạy phần Backend (Kafka Producer + Spark Streaming) khi quay Video & demo trên lớp.

---

## 3. Data Contract — Quy chuẩn nghiệm thu của PM Cường (Bắt buộc giữ đúng)

Để 3 phần ghép lại **chạy thông không lỗi**, **Nhi** và **Hương** giữ đúng chuẩn đầu ra sau:

1. **Contract #1 — Parquet & MLlib Model (Nhi giao):**
   - Thư mục Parquet: `output/parquet/ims_features` (partition theo `test_set`), bắt buộc giữ đủ 10 cột:
     `test_set, timestamp, bearing, rms, kurtosis, skewness, variance, peak2peak, rms_sma5, kurt_sma5`.
   - Thư mục Model: `models/bearing_pipeline/kmeans` (cột đầu ra `cluster` nhận giá trị `0, 1, 2`) và `models/bearing_pipeline/rf_classifier` (cột đầu ra `prediction` nhận giá trị `0=Healthy, 1=Outer_Race_Fault, 2=Inner_Race_Fault, 3=Roller_Fault`).
2. **Contract #2 — InfluxDB Schema (Hương giao cho Web của Cường):**
   - Measurement: `bearing_telemetry`
   - Tags: `test_set` (`set1`/`set2`/`set3`), `bearing` (`B1`..`B4`), `fault_type` (`Healthy`, `Outer_Race_Fault`, `Inner_Race_Fault`, `Roller_Fault`)
   - Fields: `rms`, `kurtosis`, `skewness`, `variance`, `peak2peak`, `cluster`, `pred_code`
   - Cấu hình mặc định Docker: Org `uit-bigdata`, Bucket `ims_bearing` *(hoặc override bằng file `.env` cục bộ — không commit `.env`)*.

---

## 4. Lịch các mốc chốt 9 ngày (`27/12/2026 → 05/01/2027`)

| Mốc ngày | Mục tiêu chung | Cường (PM — Web 3D & Control) | Nhi (ETL 20 kHz & MLlib) | Hương (Infra, Streaming & Tuning) |
| :--- | :--- | :--- | :--- | :--- |
| **27/12** | **Khởi động đồng bộ** | Review/merge PR nền vào `main`, tạo nhánh `feat/cuong-web-control` | `git pull`, tải `2nd_test.rar`, bắt đầu `etl_raw_20khz.py` | `git pull`, chạy đủ 5 container + check MinIO & InfluxDB |
| **28–29/12** | **Chốt kỹ thuật lần 1** *(29/12 tối họp 15p)* | Xong `/api/history`, `/api/system-status` & xuất `graph_stats.json` | Chạy pass `etl_raw_20khz.py` + đo CSV vs Parquet | Test Stream cả Set 1 & Set 2 + chụp ảnh MinIO & InfluxDB UI |
| **30/12 – 01/01** | **Hoàn thiện thực nghiệm** | Gắn Control Panel + GraphFrames lên Web 3D; viết Mục 4 (Case study) | Xong Confusion Matrix, F1 từng lớp & so sánh 2 model MLlib | Chạy xong Benchmark 3 cấu hình Spark + chụp ảnh Spark UI |
| **02/01** | **Đóng băng code (Code Freeze)** | Review & Merge 2 PR của Nhi, Hương vào `main`; test chạy toàn hệ thống | Merge PR `feat/nhi-etl-mllib`; nộp bản thảo Word + Slide (Mục 1, 7) | Merge PR `feat/huong-infra-tuning`; nộp bản thảo Word + Slide (Mục 2, 3, 5, 6) |
| **03–04/01** | **Đóng gói 4 sản phẩm nộp** | Ghép đồng nhất Báo cáo (**Word + PDF**) & **Slide PPTX**; quay màn hình Web 3D | Rà soát số liệu ETL/MLlib trong Báo cáo & Slide | Chạy Backend quay **Video hướng dẫn cài đặt & demo live** |
| **05/01** | **DEADLINE NỘI BỘ** | **Cả 3 (Cường, Nhi, Hương) tổng duyệt 15–20 phút + tập Q&A + kiểm tra đủ 4 file nộp Google Classroom** | | |

---

## 5. Checklist 4 sản phẩm nộp Classroom & 7 mục Báo cáo

- **4 file bắt buộc nộp:** (1) Báo cáo **Word + PDF**, (2) **Slide PowerPoint**, (3) **Mã nguồn & dữ liệu minh họa**, (4) **Video cài đặt & demo**.
- **7 mục bắt buộc trong Báo cáo/Slide:**
  1. Bài toán Big Data & mô tả dữ liệu *(Nhi)*
  2. Tổng quan HQT NoSQL (InfluxDB) & công cụ *(Hương)*
  3. Ưu/khuyết điểm so với sản phẩm cùng loại *(Hương)*
  4. Case study thực tế áp dụng *(Cường)*
  5. Mô hình kiến trúc hệ thống *(Hương)*
  6. Cài đặt Linux/Docker, kết nối Spark & tinh chỉnh tham số + Spark UI *(Hương)*
  7. Minh họa xử lý dữ liệu lớn & Demo Digital Twin 3D *(Nhi: Batch/AI + Cường: GraphFrames/Web 3D + Hương: Streaming)*

---

## 6. Quy trình Git 4 lệnh chuẩn cho cả 3 bạn

```bash
# 1. Kéo bản main mới nhất
git checkout main && git pull origin main

# 2. Tách nhánh riêng của mình (Nhi: feat/nhi-etl-mllib | Hương: feat/huong-infra-tuning | Cường: feat/cuong-web-control)
git checkout -b feat/nhi-etl-mllib

# 3. Lưu & đẩy code lên nhánh riêng (KHÔNG commit .env, .rar, output/, models/, checkpoints/)
git add .
git commit -m "feat(etl): add raw 20khz pyspark etl and csv vs parquet benchmark"
git push -u origin feat/nhi-etl-mllib

# 4. Vào GitHub tạo Pull Request -> tag Cường (PM) review & Merge vào main
```
