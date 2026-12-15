# Xác minh Bronze nguồn

**PASS cho snapshot 194418672198530857** theo profile `laptop-dir-20261212`. Đã mở thư mục `A:\finobs-data\bronze_snapshot_final` ở chế độ đọc. Không restore TAR, thay manifest, dựng lại index hay đổi checksum đăng ký.

| Nguồn | File active | Bản ghi theo manifest | Byte |
|---|---:|---:|---:|
| Binance | 26.210 | 90.296.287 | 2.251.104.925 |
| Coinbase | 26.424 | 33.239.615 | 1.313.327.027 |
| Tổng | 52.634 | 123.535.902 | 3.564.431.952 |

- Metadata số 31.434 vẫn chứa snapshot ghim, sequence 26.191, thời điểm 07/12/2026 08:56:17.272 UTC. Bảng có 12 cột như DDL Bronze, partition theo source và ngày UTC của event_ts. Đã đọc 26.191 manifest của snapshot ghim. Số tệp và số dòng cùng khớp summary. Không thiếu manifest, không thiếu file, không sai kích thước, không trùng đường dẫn trong index. Có 10.795 file trên đĩa ngoài tập active, không đưa vào pilot.
- Khoảng event time theo bounds từ 23/11 21:27:32.543 đến 07/12 08:55:04.622 UTC năm 2026. Khoảng ingest từ 26/11 08:06:31.902 đến 07/12 08:55:04.671. Hai mốc đầu khác nhau, không suy ra dữ liệu liên tục từ min/max.
- Snapshot hiện hành 4083171805643766355 vẫn thiếu manifest list. Có 26.191 trong 31.434 manifest list. Không đăng ký metadata mới nhất trực tiếp vào catalog.
- SHA-256 của metadata, manifest list, active index và provenance khớp các giá trị đã ghim. [Các digest đầy đủ](evidence/index-and-isolation.json) lần lượt bắt đầu bằng `f698c96e`, `8a0ce85e`, `e7eb3120`, `88fae795`. Profile thư mục không có archive checksum. Lượt này không quét lại cả TAR 26 GB.

## Giới hạn của đối chiếu

[Preflight](evidence/snapshot.json) kiểm tra mọi đường dẫn và kích thước trong tập active, không giải mã toàn bộ 123 triệu dòng. [Đối chiếu đầu vào](evidence/input.json) mở cả 92 Parquet được chọn, kiểm schema, số dòng, nguồn, SHA-256 từng file so với manifest mới của converter và so từng payload BTC bằng đa tập SHA-256. Profile không chứa hash gốc cho từng Parquet nên phép kiểm hash file chứng minh tính nhất quán giữa hai lần đọc pilot. Không khẳng định đã xác minh từng byte của các file chưa chọn.

| Nguồn | File | Mọi mã | BTC trước lọc giờ | BTC sau lọc giờ | Thiếu / thừa |
|---|---:|---:|---:|---:|---:|
| Binance BTCUSDT | 46 | 489.676 | 284.793 | 281.023 | 0 / 0 |
| Coinbase BTC-USD | 46 | 280.867 | 228.064 | 223.731 | 0 / 0 |

Danh sách mã trong 92 file nằm trong [input.json](evidence/input.json). Cửa sổ converter dùng ingest_time từ 11:00 đến trước 12:00 UTC ngày 05/12/2026. Chênh lệch 8.103 dòng BTC đến từ hai biên file. Thời gian sự kiện gốc được giữ nguyên.
