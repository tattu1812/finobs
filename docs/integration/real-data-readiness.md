# Sẵn sàng cho dữ liệu thật (Phase 14)

Nguyên tắc: không import, không giải nén, không ghi vào `A:\finobs-data`. Mọi kiểm tra dưới đây chỉ đọc
(`open(..., "rb")`, `os.scandir`, đọc header TAR ở chế độ luồng), báo cáo ghi trong repo
(`reports/integration/20261213-real-data-preflight/`). Tool từ chối ghi báo cáo vào thư mục dữ liệu thật.

```powershell
.venv-it\Scripts\python tools\e2e\real_data_preflight.py --tar-scan
```

## Hiện trạng dữ liệu (đo 2026-12-13, chỉ đọc)

| Hạng mục | Giá trị | Nhận xét |
|---|---|---|
| `bronze_snapshot_final.tar` | 26 217 318 400 byte, **tar thường** (byte đầu `trades_raw/`), mtime 2026-12-12 17:58Z | xem dòng "SHA-256" |
| Thư mục đã giải nén `bronze_snapshot_final/trades_raw` | 63 429 file data (5,10 GB; binance 31 520, coinbase 31 909); metadata: 138 `*.metadata.json`, 26 191 manifest list, 27 210 manifest, 5 file khác | do người dùng giải nén trước nhiệm vụ này |
| metadata mới nhất | seq 31 434, 31 434 snapshot, schema 12 cột **khớp** `bronze_trades.py`, phân vùng `source`, `event_ts_day` | |
| Snapshot mới nhất `4083171805643766355` (seq 31 434, 177 806 381 bản ghi theo summary) | **thiếu manifest list** trên đĩa | không đăng ký được bảng ở trạng thái mới nhất → WARN |
| Snapshot ghim trong `evaluation/bench/bronze_convert.py` `194418672198530857` (metadata version 26 191, 2026-12-07 08:56Z) | manifest list có; 26 191/26 191 manifest có; **52 634/52 634 data file có, đúng kích thước**; **123 535 902 bản ghi = summary** (binance 90 296 287, coinbase 33 239 615) | **PASS** — snapshot đã xác minh còn nguyên vẹn |
| File thừa trên đĩa | 10 795 (các lần append sau mốc ghim, seq > 26 191) | không ảnh hưởng snapshot ghim |
| Quét TAR (1 lượt, 92 s, không giải nén) | 116 973 file; 53 544 metadata + 63 429 data — **khớp 100 % thư mục đã giải nén** (0 thiếu mỗi chiều); 52 634/52 634 file của snapshot ghim có trong TAR | TAR và thư mục giải nén nhất quán |
| SHA-256 TAR | `e1dc391b859a375be9112883b9808be9bc32bd6523fb28961facdf432351be70` | **khác** `ARCHIVE_SHA256` ghim (`918ef36a…`) vì đó là archive **gzip** (`mode r|gz`). Ghi lại để làm checksum mới nếu nhóm xác nhận |
| Index CSV gốc (`INDEX_SHA256` ghim) | **không có** trong `A:\finobs-data` | profile gốc không dùng được; thay bằng dataset profile mới (dưới) |
| **Active index mới** (`evaluation/bench/snapshot_index.py`, profile `laptop-tar-20261212`) | 52 634 file / 123 535 902 bản ghi = summary; binance 26 210 file · 90 296 287 bản ghi, coinbase 26 424 file · 33 239 615 bản ghi; 0 thiếu, 0 trùng, 0 file lỗi; 100 % `present_in_archive=True`; ingest 2026-11-26 08:06Z → 2026-12-07 08:55Z | **consistent = true**. `index_sha256 = e7eb3120…7908fb3`, `provenance_sha256 = e755c0f0…3080db3c`, đã đăng ký trong `evaluation/bench/snapshot_profiles.json`. Bounds lấy từ manifest, **không mở Parquet** |

## Active file index và dataset profile (mới)

`bronze_convert.py` gốc chỉ nhận archive **gzip** + index CSV có checksum ghim (`ARCHIVE_SHA256`, `INDEX_SHA256`),
cả hai không có trên A:. Thay vì sửa hằng số ghim, nhiệm vụ này thêm **dataset profile**:

1. `evaluation/bench/snapshot_index.py` đọc `metadata.json` → manifest list → 26 191 manifest (Avro), bỏ entry
   `DELETED`, lấy `record_count`, `file_size_in_bytes`, phân vùng `source` và min/max `ingest_ts`/`event_ts` từ
   lower/upper bounds trong manifest (không đọc Parquet). Kiểm từng file: có trong TAR (quét luồng, không giải
   nén) hoặc trên đĩa (`stat`), đúng kích thước, đường dẫn an toàn, có bound. Ghi `active_index.csv` (cột đầu
   tương thích `bronze_convert.select`) + `provenance.json` (SHA-256 metadata, manifest list, index, archive;
   tổng theo nguồn; danh sách thiếu/trùng/lỗi). Exit 0 chỉ khi `consistent = true`. Từ chối ghi vào thư mục dữ liệu thật.
2. Profile chỉ được dùng khi **đăng ký** trong `evaluation/bench/snapshot_profiles.json` với đúng SHA-256 của
   provenance (sửa 1 byte → bị từ chối). Profile gốc `original-tgz-20261207` + checksum ghim **giữ nguyên** và là mặc định.
3. `bronze_convert.py --provenance <provenance.json>`: profile `archive` đọc TAR thường (`r|`) hoặc gzip (`r|gz`)
   theo provenance và so SHA-256 archive; profile `directory` đọc **đúng các file được chọn** từ thư mục đã giải nén,
   so kích thước với index, ghi SHA-256 từng file vào manifest gói. Manifest gói ghi `dataset_profile`,
   `provenance_sha256`; `generate_bronze_scenarios.validate_pack` chấp nhận gói của profile đã đăng ký.
4. Thử chọn (không đọc Parquet): cửa sổ 2026-12-05 11:00–12:00Z, 2 nguồn → **92 file, 770 543 bản ghi** theo manifest.

```powershell
.venv-it\Scripts\python -m evaluation.bench.snapshot_index --table-dir A:\finobs-data\bronze_snapshot_final\trades_raw --tar A:\finobs-data\bronze_snapshot_final.tar --profile laptop-tar-20261212
```

Bằng chứng: `reports/snapshot-index/194418672198530857-laptop-tar-20261212/` (ngoài Git),
`reports/integration/snapshot-index.console.txt`; test `tests/test_integration_tooling.py::SnapshotProfileTest`
(bảng Iceberg giả: index từ bounds, profile thư mục, profile TAR thường, provenance bị sửa/chưa đăng ký bị từ chối,
checksum ghim cũ không đổi).

## Ba luồng dữ liệu thật

| Luồng | Mô tả | Trạng thái | Điều kiện còn thiếu |
|---|---|---|---|
| **A** – Đăng ký snapshot vào catalog **riêng** (MinIO/Iceberg REST của `finobs-it` hoặc stack pilot), truy vấn bằng Trino | `register_table` trỏ metadata seq 26 191 trên bản sao | **BLOCKED** | (1) chép (không di chuyển) `trades_raw` sang bucket test — ~3,6 GB file tham chiếu, cần người dùng cho phép; (2) metadata ghi `location s3://finobs-warehouse/...` nên phải dùng đúng bucket/đường dẫn hoặc viết lại metadata **trên bản sao**; (3) stack test chạy được (đã PASS sau khi dừng stack thật) |
| **B** – Dựng gói ngày cho benchmark (`evaluation/bench/bronze_convert.py --provenance …` → `evaluation/bench/preflight_s6.py --verify-sha256`) | đọc archive dạng luồng (hoặc đúng file đã chọn trong thư mục), chọn file theo index, ghi gói ngày + manifest SHA-256 | **READY (chưa chạy)** | Công cụ + profile `laptop-tar-20261212` đã có và đã kiểm trên dữ liệu thật (index). **Chưa chạy chuyển đổi trên dữ liệu thật** vì nhiệm vụ cấm tự động nhập dữ liệu thật; cần người dùng cho phép một cửa sổ pilot |
| **C** – Phát lại gói ngày qua pipeline test (`infra/replay/replayer.py --kafka`, namespace `replay`/`synth`) để đo detector trên dữ liệu thật | KafkaSink kiểm contract, topic cách ly | **READY (chưa chạy)** — phụ thuộc B | gói ngày từ B; stack test đã PASS E2E; `--num-symbols` đã dùng được (BUG-12 đã sửa) |

## Quy trình nhập theo giai đoạn (khi điều kiện đủ)

1. **Kiểm**: `real_data_preflight.py --tar-scan` → PASS cho snapshot ghim; ghi SHA-256 vào biên bản.
2. **Bản sao**: chép (không di chuyển) dữ liệu cần dùng sang ổ có ≥ 2× dung lượng trống; thư mục gốc chỉ đọc.
3. **Pilot 1 cửa sổ**: B với 1 giờ, 1 mã mỗi sàn → `preflight_s6.py --verify-sha256 --verify-coverage`.
4. **Pilot pipeline**: C phát lại gói 1 giờ vào stack test; đối soát Kafka → Bronze → Silver như golden.
5. **Mở rộng**: tăng cửa sổ theo ngày; mỗi bước lưu manifest, commit, cấu hình, kết quả.
6. **Full import**: chỉ khi 1–5 PASS và có quyết định của nhóm về bucket/catalog đích.

## Kết luận

- Snapshot đã ghim **còn nguyên vẹn** trên đĩa (bằng chứng: đối chiếu manifest ↔ file ↔ kích thước ↔ số bản ghi).
- Đã có active index + provenance + checksum riêng cho TAR hiện tại; luồng B không còn bị chặn về công cụ.
- **READY FOR FULL REAL DATA IMPORT: KHÔNG.** Snapshot mới nhất thiếu manifest list (chỉ snapshot ghim dùng được);
  chưa có pilot trên dữ liệu thật; quyết định bucket/catalog đích chưa có.
- **READY FOR REAL DATA PILOT: CÓ ĐIỀU KIỆN** — kỹ thuật sẵn sàng (index consistent, profile đã đăng ký, E2E
  Docker trên stack test PASS); cần người dùng cho phép chạy pilot 1 cửa sổ (bước 3–4 ở trên). Quy trình chi tiết từng lệnh:
  `real-data-pilot-1h.md`.
