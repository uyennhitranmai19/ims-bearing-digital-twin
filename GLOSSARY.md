# Digital Twin Predictive Maintenance (Đề tài 19)

Hệ thống bảo trì dự đoán và bản sao số công nghiệp dựa trên phân tích dữ liệu lớn (Apache Spark), luồng cảm biến thời gian thực và mô hình hình học 3D.

## Language

### Core Domain

**Digital Twin**:
Một mô hình ảo hóa kỹ thuật số phản ánh chính xác trạng thái vật lý, cấu trúc hình học và hành vi vận hành thời gian thực của máy móc công nghiệp.
_Avoid_: Simulation model, 3D animation, CAD viewer

**Predictive Maintenance**:
Chiến lược bảo trì chủ động dựa trên việc phân tích dữ liệu cảm biến để dự báo trước thời điểm hỏng hóc trước khi sự cố thực sự xảy ra.
_Avoid_: Reactive maintenance, preventive maintenance, repair schedule

**Remaining Useful Life**:
Khoảng thời gian hoặc số chu kỳ vận hành còn lại của một thiết bị trước khi nó đạt ngưỡng hư hỏng không thể hoạt động an toàn.
_Avoid_: Lifespan, expiration time, downtime duration

**Run-to-Failure**:
Quá trình vận hành một thiết bị liên tục từ trạng thái hoàn toàn bình thường cho đến khi hư hỏng hoàn toàn mà không can thiệp sửa chữa.
_Avoid_: Lifetime cycle, crash test, destructive test

### Sensing & Signals

**Vibration Spectrum**:
Tín hiệu dao động cơ học đa trục tần số cao được đo bằng cảm biến gia tốc, phản ánh các xung động bất thường do nứt, mòn hoặc mất cân bằng.
_Avoid_: Sound wave, shaking rate, oscillation noise

**Acoustic Emission**:
Sóng âm thanh tần số siêu âm sinh ra tự phát bên trong vật liệu khi xuất hiện biến dạng dẻo, rạn nứt hoặc mài mòn tế vi.
_Avoid_: Noise recording, machine audio, sound decibel

**Thermal Signature**:
Phân bố nhiệt độ bề mặt được đo qua cảm biến hồng ngoại, thể hiện các điểm nóng cục bộ do ma sát hoặc quá tải.
_Avoid_: Temperature map, heat photo, thermal image

**Flank Wear**:
Độ mòn cơ học trên mặt sau của lưỡi dao cắt gọt kim loại sinh ra trong quá trình ma sát với phôi gia công.
_Avoid_: Tool damage, cutter sharpness loss, blade crack

**Fatigue Crack**:
Vết rạn nứt cấu trúc xuất hiện và lan truyền dần trong kim loại do tác động của tải trọng tuần hoàn kéo dài.
_Avoid_: Broken part, metal fracture, surface scratch

### Telemetry & Ingestion

**Telemetry Stream**:
Dòng dữ liệu đo lường liên tục theo chuỗi thời gian được phát ra từ mạng lưới cảm biến gắn trên máy móc công nghiệp.
_Avoid_: Log file, sensor dump, data export
