# Quy trình pilot dữ liệu thật — 1 giờ (chưa chạy)

Mục tiêu: lần đầu đưa **1 giờ dữ liệu thật** (snapshot ghim `194418672198530857`) qua pipeline **test**
`finobs-it` và đối soát từng tầng với đáp án tính độc lập. Không đụng stack thật, không ghi vào
`A:\finobs-data`. Mỗi bước do bạn chạy và xem kết quả trước khi sang bước sau; không bước nào tự gọi bước kế.

| | Giá trị đề xuất |
|---|---|
| Cửa sổ | `2026-12-05T11:00:00Z` → `2026-12-05T12:00:00Z` (ngày có mật độ đều: 2 200 file trong ngày) |
| Mã | binance `BTCUSDT`, coinbase `BTC-USD` |
| Profile | `laptop-dir-20261212` (thư mục đã giải nén: chỉ đọc đúng 92 file được chọn, ~21 MB Parquet). Thay bằng `laptop-tar-20261212` nếu muốn đọc từ TAR (đọc tuần tự cả 26 GB, ~2–5 phút) |
| Gói ra | `data\pilot\20261205T1100Z-laptop-dir-20261212\` (gitignore) |
| Báo cáo | `reports\integration\pilot-20261205T1100Z-laptop-dir-20261212\` |
| Thời gian | chuyển đổi 1–3 phút; verify < 1 phút; replay 1–2 phút; đối soát ≤ 15 phút |
| Tài nguyên | stack test lõi (~4,5–5,5 GB RAM, không bật `-Ops`); C: hiện 8,7 GB (dưới mức khuyên 10 GB — gói pilot ghi vào D:, chỉ ~vài chục MB); D: ≥ 2 GB |

## Bước 0 — Điều kiện

Stack test đã được dừng (giữ dữ liệu) cuối phiên 2026-12-13; bật lại (~3–5 phút, tự chờ health):

```powershell
.\scripts\finobs.ps1 up-test
```

```powershell
.\scripts\finobs.ps1 health
```

Phải `ready: true`. Stack thật `finobs` vẫn dừng. Không có lần chạy E2E nào đang phát.

```powershell
New-Item -ItemType Directory -Force data\pilot
```

## Bước 1 — Lập kế hoạch (chỉ đọc index, không mở Parquet)

```powershell
.venv-it\Scripts\python tools\e2e\real_pilot.py plan --provenance reports\snapshot-index\194418672198530857-laptop-dir-20261212\provenance.json --start 2026-12-05T11:00:00Z --end 2026-12-05T12:00:00Z
```

Kết quả đã chạy thử (2026-12-13): **92 file**, binance 489 676 + coinbase 280 867 bản ghi (mọi mã trong
các file đó; gói chỉ giữ BTC), 11,6 MB + 9,4 MB. File: `reports\integration\pilot-20261205T1100Z\plan.json`.

## Bước 2 — Chuyển đổi (ĐỌC dữ liệu thật — bước cần bạn quyết định)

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

Xem `verify.json`: `contract_invalid` phải = 0; ghi lại `expected` (bronze, silver, gold_ohlcv_rows…) — đây là
đáp án tính bằng Python/Decimal, cùng hàm với bộ golden.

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

Poll (không sleep cố định) tới khi Bronze/Silver/Gold đạt đáp án hoặc hết 15 phút. `reconcile.csv`:
Kafka, DLQ, Bronze (theo offset), Silver, Gold OHLCV — Expected vs Actual. Exit 0 chỉ khi mọi dòng PASS.

## Diễn giải và giới hạn

- Thứ tự phát là thứ tự tái dựng theo `ingest_time` (manifest ghi rõ), không phải thứ tự Kafka gốc.
- Event time của gói là 05/12: **metric/detector live không đánh giá được** trên pilot này (collector tính theo
  thời gian thực; detector cần lịch sử liên tục). Pilot này kiểm **đường dữ liệu** và đúng đắn Silver/Gold
  trên dữ liệu thật; đánh giá detector trên dữ liệu thật thuộc benchmark FinObs-Bench (gói ngày → kịch bản).
- Bản trùng trong dữ liệu thật được giữ ở Bronze và khử ở Silver — số trùng nằm trong `verify.json`.
- Sai lệch nào cũng phải giải thích bằng bản ghi cụ thể trước khi mở rộng sang nhiều giờ/nhiều mã.

## Dọn sau pilot (chỉ dữ liệu test)

Gói `data\pilot\...` có thể xóa tay khi không cần. Dữ liệu đã phát nằm trong volume `finobs-it_*`;
`.\scripts\finobs.ps1 down-test -Volumes` xóa **chỉ** volume test.
