# KẾ HOẠCH ĐỒ ÁN: ĐỀ TÀI 19 — BẢO TRÌ DỰ ĐOÁN BẢN SAO SỐ (DIGITAL TWIN) CHO VÒNG BI CÔNG NGHIỆP (NASA IMS BEARING)

- **Môn học:** Công nghệ phân tích dữ liệu lớn (Big Data Analytics Technology) — Khoa HTTT, UIT (ĐHQG-HCM)
- **Giảng viên hướng dẫn:** ThS. Nguyễn Hồ Duy Trí
- **Repository nhóm:** https://github.com/uyennhitranmai19/ims-bearing-digital-twin.git
- **Môi trường triển khai:** **Docker Compose (`docker-compose.yml`: Spark 4.0 + Kafka 4.0 + InfluxDB 2.7)** *(bên trong container vẫn là Linux; nhóm giữ song song `scripts/*.sh` cho máy ảo Ubuntu TH1/TH2)*
- **Quy mô nhóm:** 4 thành viên (TV1, TV2, TV3, TV4)
- **Cập nhật ngày:** 24/12/2026
- **Deadline nội bộ (xong 100%):** **05/01/2027 (Thứ Ba)**
- **Dự kiến thuyết trình:** **06/01 – 08/01/2027 (Thứ Tư – Thứ Sáu)**

---

## 1. Tóm tắt nhanh cho cả nhóm (Brief)

**Chúng ta làm cái gì?**
Xây dựng hệ thống **Big Data bảo trì dự đoán & Bản sao số 3D (Digital Twin)** cho **cụm 4 vòng bi công nghiệp** (`Rexnord ZA-2115` chạy liên tục đến lúc hỏng).
- **Đầu vào:** Luồng dữ liệu rung động 20 kHz thật của NASA IMS Bearing (dữ liệu gốc ~1.03 GB nén, 7,588 file) + mô hình lưới 3D `roller_bearing.obj`.
- **Xử lý lõi (Apache Spark 4.x trên Ubuntu):**
  - *Batch ETL:* Đọc dữ liệu rung → trích xuất đặc trưng (`rms`, `kurtosis_pearson`, `skewness`, `variance`, `peak2peak`, *tùy chọn FFT*) → Window Functions (`SMA`, `lag`) → lưu **Parquet** cục bộ / HDFS & truy vấn **Spark SQL**.
  - *MLlib (`pyspark.ml` Pipeline):* Huấn luyện `KMeans` (mức nguy hiểm) + `RandomForestClassifier` (chẩn đoán loại lỗi: khỏe / hỏng vòng ngoài / hỏng vòng trong / hỏng con lăn) → lưu `PipelineModel`.
  - *GraphFrames:* Mô hình hóa đồ thị lưới 3D `roller_bearing.obj` (`BFS`, `ConnectedComponents`) và đồ thị truyền rung trên 4 vòng bi cùng trục (`PageRank`).
  - *Streaming:* Python Producer phát lại dữ liệu theo thời gian vào **Apache Kafka** → **Spark Structured Streaming** nạp `PipelineModel` chấm điểm real-time → ghi vào **InfluxDB** (NoSQL time-series).
- **Đầu ra (Digital Twin 3D):** Giao diện Web (`web_demo/`) nạp `roller_bearing.obj`, đọc dữ liệu từ InfluxDB (qua API cầu nối nhẹ) để xoay mô hình 3D, hiển thị biểu đồ `RMS`/`Kurtosis` live và **tô màu đúng bộ phận lỗi** (**Xanh → Vàng → Đỏ** trên *Outer Ring*, *Inner Ring* hoặc *Rollers*).

**Vì sao chọn thuần Ubuntu + bỏ Docker & MinIO?**
- Bám sát **100%** nội dung **TH1 & TH2** của thầy (`JAVA_HOME`, `SPARK_HOME`, `sbin/start-master.sh`, `sbin/start-worker.sh`, `spark-submit`).
- Nhẹ RAM hơn rất nhiều trên máy ảo Ubuntu (VMware/VirtualBox), tái sử dụng luôn cụm Spark Standalone đang chạy tốt của nhóm.
- Lưu trực tiếp file Parquet & `roller_bearing.obj` trên đĩa local / HDFS (vẫn đúng yêu cầu đề vì thầy ghi rõ các phần mềm trong đề chỉ là gợi ý).

**Lưu ý minh bạch khi viết báo cáo:**
- Bộ IMS Bearing không có ảnh camera nhiệt hồng ngoại thật, nên **bản đồ nhiệt 3D** được suy diễn/mô phỏng từ **năng lượng rung động ma sát (`RMS`)** — ghi rõ đây là giới hạn & hướng mở rộng.
- Bộ IMS không có nhãn lỗi từng phút và không có cột RUL gốc (chỉ có kết quả hỏng khi dừng máy).

---

## 2. Yêu cầu bắt buộc từ đề bài (`Yeu cau thuyet trinh_v4.pdf`)

### 2.1. 4 sản phẩm bắt buộc nộp lên Google Classroom
1. **File báo cáo** (nộp đủ cả **PDF** và **MS Word** hoặc LaTeX…).
2. **File trình chiếu** (PowerPoint).
3. **Dữ liệu và mã nguồn minh họa**.
4. **Video hướng dẫn cài đặt và minh họa** (rất quan trọng để tránh rủi ro khi demo live).

### 2.2. 7 nội dung bắt buộc phải có trong Báo cáo & Slide
1. Phát biểu bài toán dữ liệu lớn, mô tả dữ liệu.
2. Thông tin chung về **HQT NoSQL** và các công cụ sử dụng (**InfluxDB**, Kafka, Spark…).
3. **Ưu / khuyết điểm**, đặc điểm nổi bật so với sản phẩm cùng loại (VD: vì sao chọn InfluxDB thay vì MySQL/MongoDB cho time-series).
4. **Case study thực tế** đã áp dụng (VD: nhà máy/hãng công nghiệp ứng dụng Digital Twin + Predictive Maintenance trên vòng bi/máy quay).
5. Trình bày **mô hình hệ thống** (kiến trúc tổng thể).
6. Cách **cài đặt trên Linux/Ubuntu, kết nối với Spark, cách điều chỉnh các tham số** (`--executor-memory`, `--executor-cores`, `spark.sql.shuffle.partitions`, `AQE`, `cache()`, kèm ảnh chụp Spark UI).
7. **Minh họa xử lý dữ liệu lớn** (demo chạy thật).

---

## 3. Link tải dữ liệu & tài nguyên

### 3.1. Bộ dữ liệu chính — Vòng bi NASA IMS Bearing
| Mục | Dung lượng | Link tải / nguồn | Ghi chú |
| :--- | :---: | :--- | :--- |
| **Repo GitHub nhóm** | — | https://github.com/uyennhitranmai19/ims-bearing-digital-twin.git | Đã chứa code, docs, CSV nhẹ (~7.8 MB) và `roller_bearing.obj` |
| **Google Drive nhóm (Full IMS Bearing)** ⭐ | ~1.02 GB | https://drive.google.com/drive/folders/1GKvltro-X4DDqGP1MMBy30caH1p2T0p7 | Link tải nhanh cho cả nhóm (gồm 3 file `.rar` RAW + CSV + PDF + `.obj`) |
| **RAW gốc NASA S3** (`4.+Bearings.zip`) | ~1.03 GB | https://phm-datasets.s3.amazonaws.com/NASA/4.+Bearings.zip | Link gốc NASA (đôi khi bị lỗi/chậm, ưu tiên dùng Drive nhóm ở trên) |
| **Kaggle Mirror** (dự phòng) | ~1 GB | https://www.kaggle.com/datasets/vinayak123tyagi/nasa-bearing-dataset | Dùng nếu tải S3 chậm |
| **CSV `processed_features`** | ~7.8 MB | https://github.com/bhavjeetsinghh/ims-bearing-label-free-early-warning | Đã đưa sẵn vào `dataset/2_IMS_Bearing/processed_features/` để chạy MVP nhanh |
| **Notebook EDA tham khảo** | — | https://github.com/bhutto17/Bearing-Anomaly-Detection-Project | Tham khảo khám phá dữ liệu & mô hình không giám sát |
| **Trang chủ NASA PCoE** | — | https://www.nasa.gov/intelligent-systems-division/discovery-and-systems-health/pcoe/pcoe-data-set-repository/ | Lấy thông tin gốc & citation cho báo cáo |

### 3.2. Mô hình 3D (Digital Twin)
| Mục | Link tải / vị trí | Ghi chú |
| :--- | :--- | :--- |
| **ABC 3D Dataset** *(link trong đề)* | https://deep-geometry.github.io/abc-dataset/ | Tham khảo/mở rộng kho mesh CAD 3D |
| **File `roller_bearing.obj`** | `dataset/5_3D_Models_Digital_Twin/roller_bearing.obj` | Đã có sẵn trong repo (23 KB), tách riêng *Outer / Inner / 8 Rollers* |

### 3.3. Nhãn hỏng thật từ Readme của NASA (IMS Bearing)
- **Thiết lập:** 4 vòng bi `Rexnord ZA-2115` trên 1 trục quay **2,000 RPM**, tải hướng tâm **6,000 lbs**, tần số lấy mẫu **20 kHz** (mỗi file 1 giây = **20,480 điểm mẫu**, chụp mỗi 10 phút; 43 file đầu Set 1 mỗi 5 phút).
- **Set No. 1** (`1st_test.rar` — 2,156 file, 8 kênh x/y): **B3** nứt vòng trong (*Inner Race Defect*), **B4** hỏng con lăn (*Roller Element Defect*).
- **Set No. 2** (`2nd_test.rar` — 984 file, 4 kênh): **B1** hỏng vòng ngoài (*Outer Race Failure*).
- **Set No. 3** (`3rd_test.rar` — 4,448 file, 4 kênh): **B3** hỏng vòng ngoài (*Outer Race Failure*).

---

## 4. Kiến trúc hệ thống thuần Ubuntu / Linux

```mermaid
flowchart LR
    subgraph DATA ["1. Dữ liệu nguồn (Local / HDFS)"]
        RAW["IMS Bearing RAW\n(20 kHz ASCII / 2nd_test)"]
        CSV["processed_features CSV\n(Chạy thông MVP trước)"]
        OBJ["roller_bearing.obj\n(3D CAD Mesh)"]
    end

    subgraph BATCH ["2. Batch ETL & MLlib (PySpark Standalone)"]
        ETL["Spark RDD / DataFrame\nRMS, Kurtosis, Skewness, Peak2Peak\nWindow (SMA, lag) + Spark SQL"]
        PARQ["Parquet Storage\n(output/parquet/)"]
        ML["spark.ml Pipeline\nKMeans + RandomForestClassifier"]
        GF["GraphFrames\nLưới 3D (BFS, CC) + 4 vòng bi (PageRank)"]
    end

    subgraph STREAM ["3. Streaming thời gian thực (Ubuntu)"]
        PROD["Python Producer\n(Giả lập luồng cảm biến)"]
        KAFKA["Apache Kafka\n(KRaft mode — không cần ZooKeeper)"]
        SS["Spark Structured Streaming\n(Load PipelineModel chấm điểm)"]
        INFLUX["InfluxDB\n(NoSQL Time-Series)"]
    end

    subgraph UI ["4. Digital Twin 3D"]
        API["Python API (server.py)"]
        WEB["Web 3D Dashboard\n- Xoay 4 vòng bi / soi roller_bearing.obj\n- Tô màu Outer / Inner / Rollers\n- Biểu đồ RMS / Kurtosis live"]
    end

    RAW --> ETL --> PARQ
    CSV --> ETL
    ETL --> ML --> SS
    OBJ --> GF --> WEB
    CSV --> PROD --> KAFKA --> SS --> INFLUX --> API --> WEB
```

### Ánh xạ kiến thức trên lớp của Thầy Trí
| Kiến thức trên lớp | Áp dụng cụ thể trong đồ án |
| :--- | :--- |
| **TH1 & TH2** (Ubuntu + `spark-submit`) | Cụm Spark Standalone (`spark://<MASTER_IP>:7077`), chạy script bằng `spark-submit`, tinh chỉnh tham số & chụp **Spark UI** (`:8080` / `:4040`). |
| **Slide 2.1, 2.2 & Ôn tập TH** | Đọc raw 20 kHz bằng **RDD (`reduceByKey`)** & **DataFrame API**, làm sạch (tránh UDF), **Window Functions** (`lag`, `SMA`), **Spark SQL CTE**, lưu **Parquet**. |
| **TH3 & Slide MLlib** (`pyspark.ml`) | **ML Pipeline** (`VectorAssembler` → `StandardScaler` → `KMeans` & `RandomForestClassifier`), đánh giá **Silhouette / F1 / Accuracy**, lưu & load `PipelineModel`. |
| **TH3_GraphFrames** (`spark4_2.13:0.11.0`) | Tạo `GraphFrame(v, e)` từ lưới `roller_bearing.obj` (`BFS`, `ConnectedComponents`) và đồ thị 4 vòng bi trên trục (`PageRank`). |
| **Streaming + NoSQL** | Đọc luồng **Kafka** → suy luận real-time → ghi **InfluxDB**; bật **AQE** (`spark.sql.adaptive.enabled=true`). |

---

## 5. Phân chia vai trò nhóm 4 thành viên

| Thành viên | Vai trò | Nhiệm vụ chính | Sản phẩm bàn giao |
| :--- | :--- | :--- | :--- |
| **TV1** | **Data & Feature Engineering** | Viết PySpark RDD/DataFrame đọc CSV & raw `2nd_test.rar` (20 kHz), trích xuất `RMS`, `Kurtosis`, `Skewness`, `Peak2Peak` (*tùy chọn FFT*), Window Functions (`SMA`, `lag`), Spark SQL CTE, lưu Parquet. | `src/etl/` + dữ liệu Parquet sạch + mục mô tả dữ liệu trong báo cáo. |
| **TV2** | **MLlib & GraphFrames** | Gán nhãn 4 trạng thái (`Healthy`, `Outer_Race_Fault`, `Inner_Race_Fault`, `Roller_Fault`), train & đánh giá `KMeans` + `RandomForestClassifier` (lưu `PipelineModel`); chạy `GraphFrames` trên `roller_bearing.obj` & 4 vòng bi. | `src/ml/`, `src/graph/` + `PipelineModel` + bảng đánh giá & đồ thị. |
| **TV3** | **Ubuntu Infra, Kafka & Streaming** | Cấu hình Spark Standalone + Kafka (KRaft) + InfluxDB trên Ubuntu (`scripts/*.sh`), Python Producer replay dữ liệu vào Kafka, Spark Structured Streaming nạp `PipelineModel` ghi vào InfluxDB; benchmark `spark-submit` & chụp **Spark UI**. | `scripts/`, `src/streaming/` + bảng benchmark tham số Spark. |
| **TV4** | **Web 3D Digital Twin & Docs** | Nâng cấp `web_demo/` đọc live từ InfluxDB qua `src/api/server.py` (4 vòng bi trên trục, đổi màu riêng Outer / Inner / Rollers + biểu đồ `RMS`/`Kurtosis`); tổng hợp **Báo cáo (Word + PDF)**, **Slide PPTX**, **Video cài đặt & demo**. | `web_demo/`, `src/api/` + đủ bộ Báo cáo, Slide, Video nộp Classroom. |

---

## 6. Lộ trình nước rút 13 ngày còn lại (24/12/2026 → 05/01/2027)

```mermaid
flowchart LR
    P0["24/12\nCP1: Git + Khung code + Ubuntu"]
    P1["26/12 - 29/12\nCP2: MVP chạy thông CSV → 3D"]
    P2["30/12 - 02/01\nCP3: Raw 20kHz + GraphFrames + Tuning"]
    P3["03/01 - 05/01\nBáo cáo, Slide, Video & Tập dượt"]
    TT["06/01 - 08/01\nThuyết trình"]

    P0 --> P1 --> P2 --> P3 --> TT
```

| Ngày | Thứ | Mục tiêu chung | TV1 (Data & ETL) | TV2 (MLlib & Graph) | TV3 (Ubuntu & Stream) | TV4 (Web 3D & Docs) |
| :--- | :---: | :--- | :--- | :--- | :--- | :--- |
| **24/12** | T5 | **CP1 — Khung code & Hạ tầng** | Pull repo, test `etl_features_csv.py` | Test `train_pipeline.py` draft | Cài Kafka + InfluxDB trên Ubuntu, bật Spark | Test `web_demo/index.html`, chốt template Word/Slide |
| *25/12* | *T6* | *Noel (nghỉ nhẹ)* | *Bù tiến độ nếu nợ* | *Bù tiến độ nếu nợ* | *Bù tiến độ nếu nợ* | *Viết trước mục 1–2 Báo cáo* |
| **26/12** | T7 | Sprint MVP | Window (`SMA`, `lag`), Spark SQL CTE, Parquet | Train `KMeans` + `RandomForestClassifier` | Chạy `kafka_producer.py` bắn CSV vào Kafka | Dựng API đọc InfluxDB (`src/api/server.py`) |
| **27/12** | CN | Sprint MVP | Đóng gói ETL CSV sạch | Đánh giá (`F1`, `Silhouette`), lưu `PipelineModel` | `stream_to_influx.py` ghi InfluxDB thật | Nối Web 3D đọc API live |
| **28/12** | T2 | Ghép luồng | Hỗ trợ debug schema với TV2/TV3 | Phối hợp TV3 load `PipelineModel` trong Stream | Chạy trọn luồng Spark Streaming → InfluxDB | Check màu **Xanh → Vàng → Đỏ** nhảy live |
| **29/12** | T3 | **CP2 — MVP Done!** | Verify dữ liệu đầu-cuối | Kiểm tra độ trễ inference | Chạy thông **CSV → Kafka → Spark → InfluxDB → 3D** | Check demo Set 1 & Set 2 |
| **30/12** | T4 | Nâng cấp Big Data | Giải nén `2nd_test.rar`, Spark RDD/DF đọc raw 20 kHz | Chạy **GraphFrames** (`roller_bearing.obj` + 4 vòng bi) | Chuẩn bị script benchmark `spark-submit` | Hoàn thiện UI & nhãn cảnh báo chi tiết |
| **31/12** | T5 | Tuning & Spark UI | Chốt Parquet raw + *(tùy chọn)* FFT cơ bản | Chạy `BFS`/`PageRank`/`CC`, xuất hình | Benchmark 2–3 cấu hình + chụp **Spark UI** | Viết mục 3–6 Báo cáo (NoSQL, ưu/nhược, case study) |
| *01/01* | *T6* | *Tết DL (nghỉ nhẹ)* | *Fix bug nhỏ nếu có* | *Fix bug nhỏ nếu có* | *Kiểm tra lại scripts* | *Rà soát hình ảnh / biểu đồ* |
| **02/01** | T7 | **CP3 — Đóng băng code** | Push script cuối & dữ liệu mẫu | Chốt số liệu & bảng đánh giá model | Test chạy lại từ đầu theo `README.md` | Hoàn thiện Web 3D, quay clip nháp từng phần |
| **03/01** | CN | Báo cáo & Slide | Góp mục ETL & mô tả dữ liệu | Góp mục MLlib & GraphFrames | Góp mục cài đặt Ubuntu, `spark-submit`, Spark UI | Tổng hợp **Báo cáo (Word + PDF)** & **Slide PPTX** |
| **04/01** | T2 | **Video & Kiểm tra nộp** | Review code + `README.md` | Review slide AI/Graph | Demo chạy live trên Ubuntu để quay màn hình | Dựng **Video cài đặt & demo** + check đủ 4 file |
| **05/01** | T3 | **DEADLINE NỘI BỘ** | Tập nói + Q&A | Tập nói + Q&A | Tập nói + Q&A | **Tổng duyệt 15–20 phút** + check gói nộp Classroom |

### Nguyên tắc cắt phạm vi nếu trễ tiến độ
- **Có thể cắt nếu sát giờ:** Giải nén full `3rd_test.rar` (609 MB nén), FFT nâng cao, `RocksDBStateStoreProvider`, hiệu ứng raycasting vertex phức tạp.
- **Tuyệt đối giữ:** Luồng end-to-end (**CSV → Kafka → Spark Streaming → MLlib `KMeans`+`RF` → InfluxDB → Web 3D**) + 1 lần chạy Spark ETL trên `2nd_test` raw + benchmark **Spark UI** + đủ **4 file nộp Classroom**.

---

## 7. Phụ lục: Toàn cảnh 21 dataset trên NASA PCoE (dùng cho mục Khảo sát dữ liệu)

| STT | Tên Dataset NASA | Đối tượng | Dữ liệu đo đạc | Dung lượng S3 | Link tham khảo |
| :---: | :--- | :--- | :--- | :---: | :--- |
| 1 | Algae Raceway | Hồ vi tảo sinh khối | Sinh khối, pH, ánh sáng, nhiệt độ | 9.7 MB | https://phm-datasets.s3.amazonaws.com/NASA/1.+Algae+Raceway.zip |
| 2 | CFRP Composites | Vật liệu sợi Carbon | Sóng siêu âm Lamb wave | 4.42 GB | https://phm-datasets.s3.amazonaws.com/NASA/2.+Composites.zip |
| 3 | Milling | Dao phay máy CNC | Âm thanh AE, rung động, mòn dao `VB` | 14.1 MB | https://phm-datasets.s3.amazonaws.com/NASA/3.+Milling.zip |
| **4** | **Bearings (IMS)** ⭐ | **4 Vòng bi công nghiệp** | **Rung động gia tốc 20 kHz (Run-to-failure)** | **1.03 GB** | https://phm-datasets.s3.amazonaws.com/NASA/4.+Bearings.zip |
| 5 | Batteries | Pin Lithium-ion 18650 | Điện áp, dòng điện, trở kháng EIS, nhiệt | 200 MB | https://phm-datasets.s3.amazonaws.com/NASA/5.+Battery+Data+Set.zip |
| 6 | Turbofan (C-MAPSS) | Động cơ phản lực | 21 cảm biến áp suất, nhiệt, vòng tua | 11.9 MB | https://phm-datasets.s3.amazonaws.com/NASA/6.+Turbofan+Engine+Degradation+Simulation+Data+Set.zip |
| 7 | PHM08 Challenge | Động cơ phản lực (2008) | Tập con của C-MAPSS #6 | — | *(Liên hệ NASA PCoE)* |
| 8 | IGBT Accelerated Aging | Transistor bán dẫn IGBT | Điện áp cổng, dòng thu, quá nhiệt | 229.4 MB | https://phm-datasets.s3.amazonaws.com/NASA/8.+IGBT+Accelerated+Aging.zip |
| 9 | Trebuchet | Máy bắn đá cơ học | Video & quỹ đạo vật thể | — | *(Liên hệ tác giả)* |
| 10 | FEMTO Bearing | Vòng bi PRONOSTIA (Pháp) | Rung động ngang/dọc dưới tải | 1.10 GB | https://phm-datasets.s3.amazonaws.com/NASA/10.+FEMTO+Bearing.zip |
| 11 | Randomized Battery Usage | Pin Li-ion tải ngẫu nhiên | Chu kỳ dòng tải biến thiên | 1.02 GB | https://phm-datasets.s3.amazonaws.com/NASA/11.+Randomized+Battery+Usage+Data+Set.zip |
| 12 | Capacitor Electrical Stress | Tụ điện chịu quá áp | Phổ EIS & nạp/xả ở 10–14V | 4.81 GB | https://phm-datasets.s3.amazonaws.com/NASA/12.+Capacitor+Electrical+Stress.zip |
| 13 | MOSFET Thermal Overstress | Chip Power MOSFET | Dòng rò, điện trở dẫn, quá nhiệt | 7.49 GB | https://phm-datasets.s3.amazonaws.com/NASA/13.+MOSFET+Thermal+Overstress+Aging.zip |
| 14 | Capacitor Stress-2 | Tụ điện hóa đợt 2 | Quá tải điện áp 10V | — | *(PDF kỹ thuật trên NASA PCoE)* |
| 15 | HIRF Battery | Pin máy bay Edge 540 | Pin trong buồng bức xạ cao tần | 1.04 GB | https://phm-datasets.s3.amazonaws.com/NASA/15.+HIRF+Battery+Data+Set.zip |
| 16 | Small Satellite Power | Pin vệ tinh nhỏ BP930 | Mô phỏng sạc/xả quỹ đạo | — | *(PDF kỹ thuật trên NASA PCoE)* |
| 17 | Turbofan-2 (N-CMAPSS) | Động cơ phản lực mới | Chu kỳ bay thật tới lúc hỏng | 15.03 GB | https://phm-datasets.s3.amazonaws.com/NASA/17.+Turbofan+Engine+Degradation+Simulation+Data+Set+2.zip |
| 18 | Fatigue Crack in Lap Joint | Tấm nhôm vỏ máy bay | Sóng Lamb wave qua vết nứt mỏi | — | *(Liên hệ tác giả)* |
| 19 | CNC Milling Machine | Máy phay CNC (PHM 2010) | Lực cắt, rung động, âm thanh | — | https://phmsociety.org/phm_competition/2010-phm-society-conference-data-challenge/ |
| 20 | Anemometer | Cảm biến đo gió (PHM 2011) | Tốc độ quay & rung trục | — | https://phmsociety.org/phm_competition/2011-phm-society-conference-data-challenge/ |
| 21 | Accelerated Battery Life | Cụm pack 2 pin Li-ion | Dải tải trọng rộng (2023) | — | *(DOI Paper trên NASA PCoE)* |

---

*Ghi chú nội bộ: Thuật ngữ nghiệp vụ xem tại `GLOSSARY.md`. Quyết định lưu trữ `dataset/` (NTFS Junction `D:\...\Final Project\dataset` → `E:\Studying Drive\...\Final Project\dataset`) xem tại `docs/adr/0001-dataset-storage-junction.md`.*
