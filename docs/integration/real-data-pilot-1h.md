# Quy trình pilot dữ liệu thật một giờ

Đã chạy ngày 14/12/2026 với snapshot `194418672198530857` và profile `laptop-dir-20261212`. [Kết quả](real-data/pilot-1h-results.md) đạt đối soát dữ liệu. [Đánh giá hồi cứu](real-data/observability-evaluation.md) còn hai ca FT06 chưa đạt.

**Không phát lại vào stack hiện có.** Xem [runbook](real-data/runbook.md) để chuẩn bị, kiểm tra cách ly và đọc kết quả. Các bước dưới đây mô tả lệnh cho lần chạy mới trong môi trường thử nghiệm đã chuẩn bị riêng. Mỗi bước phải có mã thoát 0 trước khi tiếp tục. Cửa sổ lấy theo thời gian nhận UTC ngày 05/12/2026, từ 11:00 đến trước 12:00, gồm Binance BTCUSDT và Coinbase BTC-USD.

## Bước 1 — Lập kế hoạch (chỉ đọc index, không mở Parquet)

```powershell
.venv-it\Scripts\python tools\e2e\real_pilot.py plan --provenance reports\snapshot-index\194418672198530857-laptop-dir-20261212\provenance.json --start 2026-12-05T11:00:00Z --end 2026-12-05T12:00:00Z
```

Kết quả đã chạy thử (2026-12-13): **92 file**, binance 489 676 + coinbase 280 867 bản ghi (mọi mã trong
các file đó; gói chỉ giữ BTC), 11,6 MB + 9,4 MB. File: `reports\integration\pilot-20261205T1100Z\plan.json`.

## Bước 2 — Chuyển đổi thư mục nguồn chỉ đọc

```powershell
.venv-it\Scripts\python -m evaluation.bench.bronze_convert --archive A:\finobs-data\bronze_snapshot_final --index reports\snapshot-index\194418672198530857-laptop-dir-20261212\active_index.csv --provenance reports\snapshot-index\194418672198530857-laptop-dir-20261212\provenance.json --output data\pilot\20261205T1100Z-laptop-dir-20261212 --start 2026-12-05T11:00:00Z --end 2026-12-05T12:00:00Z --binance-symbol BTCUSDT --coinbase-symbol BTC-USD
```

Converter: chỉ nhận profile đã đăng ký (`snapshot_profiles.json`, SHA-256 provenance), kiểm SHA-256 index,
so kích thước từng file với index, kiểm contract từng bản ghi và khớp envelope ↔ cột Parquet, giữ bản trùng,
ghi `manifest.json` (SHA-256 từng file Parquet đã đọc, `dataset_profile`, `provenance_sha256`). Từ chối ghi đè.

## Bước 3 — Kiểm gói + đáp án độc lập

```powershell
.venv-it\Scripts\python tools\e2e\real_pilot.py verify --pack data\pilot\20261205T1100Z-laptop-dir-20261212
```

Xác nhận `contract_invalid=0` và lưu đáp án số lượng trước replay. Đối chiếu payload đầu vào và ghi trạng thái ban đầu.

```powershell
$pack = "data/pilot/20261205T1100Z-laptop-dir-20261212"
$py = ".\.venv-it\Scripts\python.exe"
& $py tools/e2e/pilot_input.py --pack $pack --provenance reports/snapshot-index/194418672198530857-laptop-dir-20261212/provenance.json
& $py tools/e2e/real_audit.py baseline --pack $pack
```

Cả `input.json` và `baseline.json` phải PASS. Bốn bảng phải rỗng trong cửa sổ sự kiện mở rộng từ 10:59 UTC.

## Bước 4 — Phát vào Kafka test (cần cờ xác nhận)

```powershell
.venv-it\Scripts\python tools\e2e\real_pilot.py replay --pack data\pilot\20261205T1100Z-laptop-dir-20261212 --confirm-real-data
```

Topic `synth.binance.trade`, `synth.coinbase.trade` của `finobs-it` (replayer từ chối namespace `raw`).
Ghi watermark Kafka trước/sau vào `replay-state.json` để đối soát đúng lần phát này.

## Bước 5 — Đối soát

```powershell
.venv-it\Scripts\python tools\e2e\real_pilot.py reconcile --pack data\pilot\20261205T1100Z-laptop-dir-20261212
```

Yêu cầu 7 dòng PASS trong `reconcile.csv`. Chờ Silver/Gold commit batch cuối. Kiểm tra tiếp các giá trị bằng Python Decimal, Trino, MinIO và checkpoint Spark.

```powershell
& $py tools/e2e/real_audit.py check --pack $pack
& $py tools/e2e/pilot_storage.py --pack $pack
```

Gói theo thời gian nhận, phát lại theo thời gian sự kiện rồi sequence. Bronze giữ trùng và Silver khử trùng. Đọc [báo cáo đối soát](real-data/reconciliation-report.md) để phân biệt số lượng theo hai đồng hồ. Giữ nguyên container Kafka, volume và checkpoint. Khi cần dừng, xem [hướng dẫn vận hành](real-data/runbook.md).
