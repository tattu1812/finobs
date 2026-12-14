# Pilot BTC ngày 05/12/2026

**Đường dữ liệu PASS.** Đã phát đúng một lần vào `finobs-it` ngày 14/12/2026. Mẫu lấy theo **thời gian nhận từ 11:00 đến trước 12:00 UTC** của ngày dữ liệu. Đã giữ thời gian sự kiện, thời gian nhận, nội dung và số lần lặp. Kết quả xác nhận xử lý đúng tập đầu vào đã chọn. Khoảng hở Binance và hai ca FT06 được ghi riêng tại [vấn đề còn mở](known-issues.md).

## Phạm vi và cách thực hiện

1. Kiểm tra [môi trường](environment-audit.md), [snapshot ghim](snapshot-validation.md) và sức khỏe lõi trước khi phát. Chạy kế hoạch cho `laptop-dir-20261212`. Chọn 46 file mỗi sàn, tổng 20.973.334 byte và 770.543 bản ghi của mọi mã trước lọc.
2. Đọc 92 Parquet theo index đã khớp SHA-256, chuyển BTC thành hai tệp gzip tổng 8.281.997 byte. Kiểm tra độc lập [từng payload](evidence/input.json) và [contract](evidence/verify.json) hoàn tất trước replay. Hai phép đọc gói này chạy gối nhau. Cả hai trả mã 0.
3. [Baseline](evidence/baseline.json) ghi schema, partition, snapshot, số dòng và watermark. Có dữ liệu test cũ ở thời điểm khác. Trong cửa sổ sự kiện mở rộng [10:59, 12:00) UTC của hai mã, cả bốn bảng đích đều có 0 dòng. Kiểm lại ngay trước replay. Không đổi bất kỳ offset hoặc checkpoint nào bằng tay.
4. Cờ `--confirm-real-data` chỉ cho phép topic `synth.*` của test. Dùng SQLite tạm để sắp theo event time, sequence, thứ tự đọc khi trùng. Đây là thứ tự phát lại, khác thứ tự nhận của gói và có thể khác Kafka gốc. Giữ `KafkaSink` của replayer và kiểm tra contract khi gửi. Broker yêu cầu thử lại lúc lấy mã producer do coordinator đang tải. Sau khi tự thử lại, callback xác nhận đủ, 0 lỗi giao.
5. Chờ Bronze, Silver, OHLCV, tổng giao dịch và spread. Kiểm từng giao dịch và từng ô Gold qua Trino, đọc trực tiếp Parquet trên MinIO, xác minh các checkpoint đã commit. Xem [đối soát chi tiết](reconciliation-report.md) và [thời gian đo](performance-report.md).

| Tầng | Expected | Actual | Kết quả |
|---|---:|---:|---|
| Parquet → gói sau lọc | 504.754 | 504.754 | PASS |
| Vi phạm contract | 0 | 0 | PASS |
| Kafka hợp lệ | 504.754 | 504.754 | PASS |
| DLQ tăng thêm | 0 | 0 | PASS |
| Bronze | 504.754 | 504.754 | PASS |
| Bản trùng Silver cần loại | 27 | 27 | PASS |
| Silver | 504.727 | 504.727 | PASS |
| Nến Gold | 114 | 114 | PASS |
| Tổng trade_count | 504.727 | 504.727 | PASS |
| Spread | 53 | 53 | PASS |

[Nhật ký mã thoát đã lọc](evidence/steps.json) ghi từng bước. Kết quả đầy đủ trên máy nằm dưới `reports/integration/pilot-20261205T1100Z-laptop-dir-20261212/`. [Runbook](runbook.md) phân biệt cách đọc lại với cách chạy mới để tránh nhân đôi dữ liệu.

## Giao diện đọc cho Streamlit

- [Hợp đồng API](../dashboard-api-contract.md) có tham số, đơn vị, ví dụ, lỗi, phân trang. Đã thử [bốn liên kết trong tài liệu và 13 route OpenAPI](evidence/api-contract.json). [22/22 kiểm tra HTTP](evidence/api-smoke.json) đạt sau khi khởi động lại hai tiến trình Spark. `/health` trả live, `/slo` có 7 mục tiêu. `/incidents`, `/alerts`, `/sources/trust` trả rỗng ở cửa sổ mặc định tại lần đo. Chi tiết ID chưa biết trả 404.
- [Kiểm tra dữ liệu đã lưu](evidence/api-existing-incidents.json) bằng TestClient live với lookback 523 phút có 2 incident và chi tiết trả 200, đúng ID và giới hạn k=3. HTTP tra lịch sử có 3 cảnh báo ở trang thử. Đây là dữ liệu test cũ. Không đổi lookback API đang chạy.
- [Kiểm theo cửa sổ](evidence/api-window.json) xác nhận 112 nến theo giờ sự kiện hoặc 114 nến trong toàn gói. Prometheus trả 9 chuỗi `up` và 3 chuỗi `finobs_stream_offsets_behind_latest`. Lag kiểm theo partition ở [báo cáo storage](evidence/storage.json).
- Chọn `pilot=pilot-20261205T1100Z-laptop-dir-20261212`. Trang hồi cứu có 5.766 dòng metric, 60 mẫu phút đối chứng Binance cho chuỗi đã kiểm và 12 kịch bản. Xem [đánh giá hồi cứu](observability-evaluation.md) trước khi diễn giải cảnh báo.
