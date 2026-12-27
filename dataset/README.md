# NASA IMS Bearing & 3D Digital Twin Dataset

**Môn học:** Công nghệ phân tích dữ liệu lớn (Big Data Analytics Technology) — UIT  
**Đề tài 19:** Bảo trì dự đoán Bản sao số (Digital Twin) từ Mô hình Mesh 3D, Ảnh nhiệt và Phổ Rung động  
**Phạm vi dữ liệu đã chọn:** **Vòng bi công nghiệp (NASA IMS Bearing)** + mô hình lưới 3D `roller_bearing.obj`

---

## Cấu trúc thư mục

```text
dataset/
├── 2_IMS_Bearing/                                 # ~1,029.8 MB (Dữ liệu rung động cao tần 20 kHz Run-to-Failure)
│   ├── 1st_test.rar                               # Set 1: 2,156 file, 8 kênh (B3: Inner Race, B4: Roller)
│   ├── 2nd_test.rar                               # Set 2: 984 file, 4 kênh (B1: Outer Race)
│   ├── 3rd_test.rar                               # Set 3: 4,448 file, 4 kênh (B3: Outer Race)
│   ├── Readme Document for IMS Bearing Data.pdf   # Tài liệu mô tả thí nghiệm gốc từ IMS & NASA
│   ├── processed_features/                        # Đặc trưng thời gian đã trích xuất sẵn (~7.8 MB CSV)
│   │   ├── test1_features.csv
│   │   ├── test2_features.csv
│   │   ├── test3_features.csv
│   │   └── bearing3_features.csv
│   └── 01–08 Jupyter Notebooks                    # Tham khảo EDA & phát hiện bất thường
│
└── 5_3D_Models_Digital_Twin/
    └── roller_bearing.obj                         # Mesh 3D vòng bi (Outer ring, Inner ring, 8 Rollers)
```

---

## Nguồn tải

- **Google Drive nhóm (Full bộ IMS Bearing ~1.02 GB — khuyên dùng vì link NASA S3 hay lỗi):** https://drive.google.com/drive/folders/1GKvltro-X4DDqGP1MMBy30caH1p2T0p7
- **RAW gốc NASA S3 (`4.+Bearings.zip`):** https://phm-datasets.s3.amazonaws.com/NASA/4.+Bearings.zip
- **Kaggle mirror:** https://www.kaggle.com/datasets/vinayak123tyagi/nasa-bearing-dataset
- **CSV `processed_features`:** https://github.com/bhavjeetsinghh/ims-bearing-label-free-early-warning
- **Notebook tham khảo:** https://github.com/bhutto17/Bearing-Anomaly-Detection-Project
- **Trang chủ NASA PCoE:** https://www.nasa.gov/intelligent-systems-division/discovery-and-systems-health/pcoe/pcoe-data-set-repository/

---

## Ghi chú kỹ thuật

- **Thông số thí nghiệm:** 4 vòng bi `Rexnord ZA-2115` trên 1 trục quay 2,000 RPM, tải hướng tâm 6,000 lbs, tần số lấy mẫu 20 kHz (mỗi file 1 giây = 20,480 điểm mẫu).
- **Ảnh nhiệt:** Bộ IMS không có ảnh camera nhiệt hồng ngoại thật; bản đồ nhiệt 3D trên Digital Twin được suy diễn/mô phỏng từ mức năng lượng rung động (`RMS`).
