# Kịch bản quay FinObs trong 4 phút

Chạy `make demo` từ gốc repo và mở [FastAPI Swagger UI](http://127.0.0.1:8090/docs). API dựng snapshot từ replay tổng hợp ngay lúc khởi động. Có thể dùng `python -m uvicorn api.main:app --host 127.0.0.1 --port 8090` khi đã cài `requirements-test.txt`. Dùng Ctrl+C để dừng sau khi quay.

| Thời gian | Thao tác | Điều cần thấy và lời dẫn |
|---|---|---|
| 0:00–0:40 | Chạy `make demo`, gọi `GET /health` | `synthetic_replay`. Replay ba sàn có năm phút Coinbase lệch giá 5%. |
| 0:40–1:40 | Gọi `GET /incidents` | Hiện `demo-001` từ detector C1. Giải thích cách dùng các sàn còn lại làm tham chiếu. |
| 1:40–2:50 | Gọi `GET /incidents/demo-001?k=3` | Xem bằng chứng cảnh báo và bảng xếp hạng hybrid. Coinbase đứng đầu. |
| 2:50–3:30 | Gọi `GET /sources/trust` và `GET /slo` | Hiện điểm tin cậy theo nguồn và mục tiêu SLO đã cấu hình. |
| 3:30–4:00 | Mở [bảng kết quả Sprint 8](../sprint8/results.md) | Nêu rõ phạm vi fixture, capture sơ bộ và các phép đo còn thiếu. |
