# IMS Bearing Digital Twin — Predictive Maintenance (Big Data UIT)

Đề tài 19 môn **Công nghệ phân tích dữ liệu lớn** (ThS. Nguyễn Hồ Duy Trí — Khoa HTTT, UIT).  
Triển khai bằng **Docker Compose (ưu tiên cho cả nhóm 4 máy giống hệt nhau)** — vẫn hỗ trợ chạy **thuần Ubuntu/Linux (`scripts/*.sh`)** trên cùng 1 bộ code `src/`.

- Hướng dẫn Docker từng bước (khuyên dùng): [`docs/DOCKER_GUIDE.md`](./docs/DOCKER_GUIDE.md)
- Kế hoạch chi tiết, link tải & phân công 4 người: [`docs/PROPOSAL.md`](./docs/PROPOSAL.md)
- Theo dõi tiến độ hiện tại: [`docs/PROGRESS.md`](./docs/PROGRESS.md)
- Từ điển thuật ngữ: [`GLOSSARY.md`](./GLOSSARY.md)
- Repo nhóm: https://github.com/uyennhitranmai19/ims-bearing-digital-twin.git
- **Link Google Drive tải Full Dataset RAW (~1.02 GB):** https://drive.google.com/drive/folders/1GKvltro-X4DDqGP1MMBy30caH1p2T0p7

---

## Cấu trúc thư mục

```text
.
├── config/
│   └── settings.env.example       # Mẫu biến môi trường (copy thành settings.env)
├── dataset/
│   ├── 2_IMS_Bearing/
│   │   ├── processed_features/    # CSV nhẹ (~7.8 MB) có sẵn trong repo để chạy MVP ngay
│   │   └── Readme Document for IMS Bearing Data.pdf
│   └── 5_3D_Models_Digital_Twin/
│       └── roller_bearing.obj     # Mesh 3D vòng bi (Outer / Inner / 8 Rollers)
├── docs/
│   ├── PROPOSAL.md                # Kế hoạch tổng thể & lịch 24/12 -> 05/01
│   └── adr/                       # Architectural Decision Records
├── scripts/
│   ├── 01_setup_ubuntu.sh         # Hướng dẫn / cài Python venv + biến môi trường
│   ├── 02_start_services.sh       # Bật Spark Standalone, Kafka (KRaft), InfluxDB
│   ├── 03_stop_services.sh        # Tắt dịch vụ gọn gàng
│   ├── run_etl.sh                 # spark-submit ETL Batch (TV1)
│   ├── run_train.sh               # spark-submit MLlib Pipeline (TV2)
│   ├── run_graph.sh               # spark-submit GraphFrames (TV2)
│   └── run_stream.sh              # spark-submit Structured Streaming (TV3)
├── src/
│   ├── etl/etl_features_csv.py    # DataFrame + Window (SMA, lag) + Spark SQL -> Parquet
│   ├── ml/train_pipeline.py       # KMeans + RandomForestClassifier -> lưu PipelineModel
│   ├── graph/bearing_graph.py     # GraphFrames trên trục 4 vòng bi & roller_bearing.obj
│   ├── streaming/
│   │   ├── kafka_producer.py      # Giả lập cảm biến bắn CSV vào Kafka
│   │   └── stream_to_influx.py    # Spark Streaming -> MLlib -> InfluxDB
│   └── api/server.py              # API cầu nối nhẹ đọc InfluxDB cho Web 3D
└── web_demo/                      # Giao diện Digital Twin 3D (chạy offline được)
```

---

## Bắt đầu nhanh bằng Docker Compose (Khuyên dùng — 5 container)

```bash
docker compose up -d --build
```
- **Spark Master / Worker UI:** `http://localhost:8080` / `http://localhost:8081`
- **InfluxDB UI:** `http://localhost:8086` *(tự tạo sẵn Org `uit-bigdata`, Bucket `ims_bearing`, User `admin` / `password123`)*
- **MinIO Console (S3):** `http://localhost:9001` *(User `admin` / `password123`)*
- **Web 3D Digital Twin:** `http://localhost:8000` *(chạy `docker exec -d ims-spark-master python3 src/api/server.py`)*

Xem lệnh chạy từng bước (ETL, MLlib, GraphFrames, Streaming Live) tại [`docs/DOCKER_GUIDE.md`](./docs/DOCKER_GUIDE.md).

---

## Bắt đầu nhanh trên Ubuntu / Linux (dự phòng không dùng Docker)

### 1. Chuẩn bị môi trường
```bash
cp config/settings.env.example config/settings.env
nano config/settings.env   # sửa SPARK_MASTER_URL (vd: spark://192.168.240.134:7077) & INFLUX_TOKEN
bash scripts/01_setup_ubuntu.sh
```

> **Lưu ý dữ liệu gốc RAW (~1.02 GB):** Không push file `.rar` lên GitHub. Bộ CSV nhẹ (~7.8 MB) và `roller_bearing.obj` đã có sẵn trong repo; riêng 3 file `.rar` RAW tải tại **Google Drive nhóm:** https://drive.google.com/drive/folders/1GKvltro-X4DDqGP1MMBy30caH1p2T0p7 và đặt vào `dataset/2_IMS_Bearing/`.

### 2. Bật dịch vụ (Spark Standalone + Kafka + InfluxDB)
```bash
bash scripts/02_start_services.sh
```
Kiểm tra Spark UI tại `http://<MASTER_IP>:8080` và InfluxDB UI tại `http://localhost:8086`.

### 3. Chạy MVP từ đầu đến cuối
```bash
# Bước 1: ETL Batch (CSV -> Parquet) [TV1]
bash scripts/run_etl.sh

# Bước 2: Train MLlib Pipeline (KMeans + RandomForestClassifier) [TV2]
bash scripts/run_train.sh

# Bước 3: Phân tích đồ thị GraphFrames [TV2]
bash scripts/run_graph.sh

# Bước 4 (Terminal A): Bật Spark Structured Streaming [TV3]
bash scripts/run_stream.sh

# Bước 5 (Terminal B): Chạy giả lập cảm biến bắn vào Kafka [TV3]
source .venv/bin/activate
python3 src/streaming/kafka_producer.py --set set2 --interval 0.5

# Bước 6 (Terminal C): Xem Web 3D Demo [TV4]
python3 src/api/server.py
# Mở trình duyệt: http://localhost:8000 (hoặc mở trực tiếp web_demo/index.html)
```

---

## Quy tắc Git của nhóm
- **Không** commit file `.rar`, `.zip`, `.parquet`, `output/`, `models/`, `.env`, `config/settings.env`.
- Mỗi bạn làm trên nhánh riêng (`feat/etl`, `feat/ml-graph`, `feat/streaming`, `feat/web-3d`) rồi tạo Pull Request vào `main`.
- **Deadline nội bộ:** 05/01/2027 (thuyết trình dự kiến 06–08/01/2027).
