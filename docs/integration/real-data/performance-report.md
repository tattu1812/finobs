# Chi phí xử lý một giờ BTC

**Đo trên máy 15,70 GiB RAM, Docker WSL2 giới hạn 4 CPU và 7,76 GiB.** Mẫu 504.754 bản ghi, 92 Parquet, hai mã. Một lần phát thành công. Các số liệu là quan sát trong môi trường có sẵn dữ liệu test. Chưa đo nhiều lần để suy ra độ biến động.

## Thời gian và tốc độ

| Bước | Giây | Bản ghi đầu vào mỗi giây |
|---|---:|---:|
| Chuyển Parquet và kiểm contract | 330,694 | 1.526 |
| Đọc kiểm lại đầu vào | 13,513 | 37.353 |
| Verify gói | 258,764 | 1.951 |
| Sắp xếp và phát Kafka | 288,863 | 1.747 |
| Trong đó gửi và flush | 267,969 | 1.884 |
| Chờ đối soát sau replay | 34,974 | — |
| So từng bản ghi, nến và spread | 86,455 | 5.838 |
| Đọc trực tiếp MinIO và checkpoint | 31,304 | — |
| Thử MERGE hai lần với một phút riêng | 56,330 | — |
| Đánh giá hồi cứu 12 ca, chạy độc lập | 329,928 | — |

- [Số đo từng lệnh](evidence/steps.json) và [producer](evidence/replay.json) cho thời gian replay cộng reconcile 323,837 giây, khoảng 1.559 bản ghi/giây. [Mốc xử lý](evidence/times.json) từ Kafka đầu lúc 00:28:07.452 đến updated_at cuối của spread lúc 00:32:55.427 UTC ngày 14/12/2026 là 287,975 giây. Thời điểm ghi cột có thể trước thời điểm commit.
- Cộng tuần tự bảy bước từ chuyển đổi đến kiểm MinIO, không cộng hai lần gửi Kafka, được 1.044,567 giây, tương đương 17,41 phút hay 483,2 bản ghi/giây. Thực tế từ bắt đầu convert đến xong lần kiểm MinIO đầu khoảng 17 phút 23 giây. Input và verify chạy gối nhau, có thời gian kiểm tra giữa lệnh. Không cộng setup, benchmark, thử MERGE hoặc khởi động lại vào dự báo.
- Chi phí chuyển và verify chiếm khoảng 56% thời gian tuần tự. Giảm kiểm tra contract có thể bỏ lọt lỗi. Đề xuất đo riêng chi phí đọc, parse, contract và UDF Decimal trên mẫu tiếp theo trước khi tối ưu.

## Tài nguyên

[72 mẫu trong pilot](evidence/resources.json) lấy cách nhau xấp xỉ 13 giây, gồm 25 mẫu trong replay và reconcile. [103 mẫu đến sau thử lại](evidence/resources-through-retry.json) gồm các lần kiểm tra bổ sung. Tổng RAM của các container finobs-it đạt 6.406,9 MiB khi phát, trung vị 6.295,8 MiB lúc phát và cao nhất 6.418,2 MiB trong chuỗi dài. Phép cộng không bao gồm Python Windows hay container Spark local tạm. Python benchmark đo riêng đạt 382,6 MiB. RAM trống thấp nhất trên máy chỉ 332,6 MiB. Mẫu cuối còn 1.844,7 MiB. Không thể loại trừ đỉnh ngắn giữa hai mẫu.

CPU toàn máy cao nhất 51%. Đỉnh riêng Kafka 333,39%, Trino 239,68% và Spark worker 208,01% theo Docker với 100% ứng một CPU logic. Tổng các số đọc container cùng lượt cao nhất 562,96%. Khoảng tính CPU của từng container không đồng bộ, không dùng tổng này để suy ra số lõi có sẵn. Chưa thấy OOM hoặc restart ngoài dự kiến trong lượt phát.

## Lưu trữ

[du theo KiB](evidence/disk-kib.json) gồm phiên bản cũ, metadata, độ lớn khối và phần phát sinh trong khoảng đo. [Tệp active](evidence/storage.json) là số byte của Parquet kiểm qua MinIO. Hai cột này có phần trùng, không cộng hai lần.

| Thành phần | Trước → sau (KiB) | Tăng (KiB) | Dữ liệu active thêm |
|---|---:|---:|---|
| Thư mục Kafka đang ghi | 53.364 → 78.384 | 25.020 | 243.343.717 byte payload trước nén |
| Mount Kafka | 4 → 4 | 0 | Partition nằm ngoài mount |
| Bronze | 59.244 → 76.324 | 17.080 | 54 file, 12.473.368 byte |
| Silver | 31.768 → 41.832 | 10.064 | 16 file, 7.633.786 byte |
| Gold | 49.204 → 54.892 | 5.688 | OHLCV 1 file 12.563 byte và spread 4 file 13.699 byte |
| Catalog Iceberg | 5.108 → 5.408 | 300 | 27 snapshot Bronze và 16 mỗi bảng còn lại |
| Checkpoint Bronze | 1.652 → 1.652 | 0 | Batch 266 |
| Checkpoint Silver/Gold | 1.656 → 1.656 | 0 | Batch 188 |

Kafka, warehouse và catalog cộng lại tăng 58.152 KiB, khoảng 56,79 MiB. Số đo checkpoint đứng yên trong một lần chạy ngắn dù batch tiến lên. Cần theo dõi cả retention và kích thước file offset khi mở rộng. Bronze có file nhỏ nhất 7.323 byte, spread 2.928 byte. Thêm snapshot liên tục và MERGE có thể khiến lượng ghi thực tăng nhanh hơn số dòng cuối.

VHDX tăng từ 46.499.102.720 lên 46.599.766.016 byte, tức 96 MiB. Còn trống ít nhất 16,73 GiB trên C trong đoạn đo. Còn có gói gzip 7,90 MiB ở worktree và SQLite tạm trong khi sắp xếp. Chưa đo đỉnh kích thước file SQLite riêng. Không ngoại suy đơn lẻ kích thước gói nén thành dung lượng Docker cần cấp. Xem [kịch bản mở rộng](full-import-plan.md).
