# Dữ liệu bổ sung Kraken và VNStock ngày 14/12/2026

Lượt ghi trực tiếp từ 13 giờ 30 phút 34 giây đến 13 giờ 35 phút 34 giây theo giờ Việt Nam. Dùng danh sách mã trong `config/symbols.json`, WebSocket v2 của Kraken và REST của Vietcap qua adapter VNStock. Lượt thu đã dừng. Có thêm một lượt snapshot Kraken, một lượt snapshot VCI và tối đa 10 trang VCI cũ hơn cho mỗi mã. Phân trang dùng mốc truncTime của lệnh cũ nhất trang trước. Lệnh cùng giây ở ranh giới trang có thể bị bỏ sót.

| Nguồn | Nhận được | Trùng | Duy nhất | Nhận trực tiếp | Chỉ có trong snapshot |
|---|---:|---:|---:|---:|---:|
| Kraken | 1.035 | 84 | 951 | 535 | 416 |
| VNStock | 12.691 | 1.357 | 11.334 | 933 | 10.401 |

- Cả hai nguồn có dữ liệu của 10 mã. BAND/USD, CELR/USD và CTSI/USD chỉ có snapshot. VIC gặp một lần hết thời gian chờ lúc 13 giờ 33 phút 58 giây, sau đó nhận thêm 8 lệnh trực tiếp. Dữ liệu có phạm vi khác nhau tùy mã, không đại diện cho toàn phiên.
- Kiểm tra schema Kraken, vỏ sự kiện chung của VNStock, mã, ID, giá, lượng và thời gian VCI. Khử trùng theo ID gồm nguồn, mã và số thứ tự. Giữ bản trực tiếp nếu cùng xuất hiện trong snapshot. Không áp bộ lọc trễ của Silver. Giữ giá Kraken bằng USD và giá VCI bằng VND.
- Bảng riêng `iceberg.supplemental.trades_20261214_1330` có snapshot `3624804241104038026`. Spark đọc các bản ghi đã kiểm tra, để trống các trường Kafka vì dữ liệu đến trực tiếp từ recorder. Đã đọc lại 12.285 dòng qua Trino và so khớp ID, mã, hai mốc thời gian và SHA-256 của từng vỏ sự kiện. Bốn snapshot lịch sử và SHA-256 DuckDB giữ nguyên. [Dashboard bốn nguồn](four-markets.md) đọc riêng bảng này qua API thị trường.
- Thư mục máy `data/extra-20261214-1330/` có các thư mục `raw`, `snapshots`, `earlier` và `verified`. Bản xuất gồm `trades.csv`, `trades.parquet`, `symbols.csv`, `summary.json` và các vỏ dữ liệu `envelopes.txt`. Mọi tệp dữ liệu nằm ngoài Git.

## Truy vấn Trino

```sql
SELECT source, symbol, count(*) AS trades,
       count_if(json_extract_scalar(payload, '$.transport.is_snapshot') = 'false') AS live,
       min(event_ts) AS first_event, max(event_ts) AS last_event
FROM iceberg.supplemental.trades_20261214_1330
GROUP BY source, symbol
ORDER BY source, symbol
```

## Thu lượt mới

Dùng các biến PowerShell và môi trường trong [hướng dẫn batch](spark-batch.md). Lệnh dưới đây thu trực tiếp 5 phút theo adapter hiện có. VNStock chỉ chạy trong phiên, có snapshot đầu tiên. Các lượt lấy thêm lịch sử riêng ở trên không tự chạy trong ví dụ này.

```powershell
$id = Get-Date -Format yyyyMMdd_HHmm
$folder = "data/extra-$id"
if (Test-Path $folder) { throw "Capture already exists" }
& $py platform/ingest/record.py --minutes 5 --sources kraken,vnstock --symbols config/symbols.json --out "$folder/raw"
if ($LASTEXITCODE) { throw "Capture failed" }
& $py -m tools.e2e.capture_export $folder
if ($LASTEXITCODE) { throw "Export failed" }
docker @dc run --rm --no-deps -e "CAPTURE_TABLE=iceberg.supplemental.trades_$id" -v "${PWD}/$folder/verified:/capture:ro" history --master "local[2]" --driver-memory 1200m --conf spark.sql.shuffle.partitions=4 --conf spark.ui.enabled=false /opt/finobs/platform/streaming/capture_batch.py
```
