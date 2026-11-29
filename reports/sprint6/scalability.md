# Thử khả năng mở rộng bằng replay — Sprint 6 (PL-6)

- Dữ liệu: `data/real/2026-11-25`, 3 phút, 29569 bản ghi gốc; mã thêm là bản sao tổng hợp (`SYNTHxxx`) của mã thật.
- Replay vào `DryRunSink` (không Kafka), tốc độ tối đa, namespace `replay`.
- "Xử lý / phút dữ liệu" = (dựng metric + chạy detector) / số phút dữ liệu; detector-runner chạy mỗi 60 s.
- **Chưa đo**: độ trễ Kafka -> bronze (cần stack đầy đủ trên máy không thu dữ liệu).

| Số mã | Sự kiện | Replay (sự kiện/s) | RAM replay (MB) | Observation | Xử lý / phút dữ liệu (s) | RAM detector (MB) |
|---|---|---|---|---|---|---|
| 10 | 16514 | 2901 | 0.5 | 236 | 1.206 | 3.8 |
| 100 | 118276 | 2884 | 3.7 | 2372 | 7.474 | 16.9 |
| 500 | 591380 | 2855 | 18.6 | 11860 | 39.576 | 77.5 |
