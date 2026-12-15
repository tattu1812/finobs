# Trạng thái cuối — tích hợp, E2E và ổn định hóa FinObs (2026-12-13)

Nhãn: **PASS** (đã chạy thật, đạt) · **FAIL** · **BLOCKED** · **NOT RUN** · **SIMULATED** (thành phần giả: fake LLM).
Mọi kết quả dưới đây chạy trên stack test cách ly `finobs-it` (Docker Desktop, VM 4 CPU / 7,76 GiB). Stack
thật `finobs` đã được lưu trạng thái rồi **dừng** (không xóa gì) theo cho phép của người dùng; VM Azure không bị chạm.
Bằng chứng: `reports/integration/<run-id>/` (ngoài Git).

## 1. Lỗi đã sửa

22 mục BUG trong `bug-fix-report.md`: **20 FIXED** (mỗi mục có test hồi quy hoặc bằng chứng chạy thật), BUG-13
WONTFIX có lý do (+ test khóa tên lineage), BUG-14 không phải lỗi; thêm ALG-01 (giới hạn thuật toán, không sửa),
OBS-03 (checkpoint stack thật, chờ quyết định). Lỗi phát hiện và sửa **trong lượt E2E này**:

| ID | Mức | Tóm tắt |
|---|---|---|
| BUG-15 | P0 | Restart loop stack thật: SQLite catalog + pool nhiều kết nối → `SQLITE_BUSY_SNAPSHOT` → 500 → job Spark chết. Sửa `CATALOG_CLIENTS: "1"`. Tái hiện A/B có đối chứng |
| BUG-19 | P1 | Gold ngừng cập nhật khi trigger < 30 s (cache Iceberg của session khác) → C1 mất đầu vào. Sửa: dùng session của batch + `refreshTable` |
| BUG-20/21/22 | P2 | Harness: ID tổng hợp ngẫu nhiên theo seed, ghép alert sai cột thời gian, lần chạy sau chồng lên lần trước |
| BUG-16/17/18 | P2–P3 | probe health, script PowerShell, công cụ dựng gói từ TAR/thư mục (dataset profile) |
| BUG-12 | P2 | Clone `--num-symbols` luôn vào DLQ (2 nguyên nhân, nguyên nhân thứ hai do test mới phát hiện) |

## 2. Nguyên nhân restart loop (bronze-stream 61, silver-gold 95 lần)

`iceberg-rest` (tabulario 1.6.0) dùng `JdbcCatalog` trên SQLite (WAL) với **pool nhiều kết nối**. Bronze commit
mỗi micro-batch, silver-gold `refresh_symbol_map`/MERGE commit song song → hai kết nối cùng ghi → SQLite trả
`SQLITE_BUSY_SNAPSHOT` (busy handler/`busy_timeout` **không áp dụng** cho mã này) → REST 500 →
`CommitStateUnknownException`/`ServiceFailureException` → streaming query chết → Python ném lỗi → container thoát
→ `restart: unless-stopped` dựng lại → lặp. Log bảo toàn: 361 lần khởi tạo Spark ở bronze (356 lỗi 500), 544 ở
silver-gold (539 traceback tại `refresh_symbol_map → overwritePartitions`).

Sửa: `CATALOG_CLIENTS: "1"` (pool 1 kết nối, mọi truy cập catalog xếp hàng). Không tắt restart, không thêm sleep.

**Bằng chứng A/B** (`reports/integration/20261213-catalog-ab/ab-summary.md`): pool 1 → 150/150 commit đồng thời,
0 `SQLITE_BUSY`; pool 4 → treo > 600 s, 185 `SQLITE_BUSY_SNAPSHOT`, 189 HTTP 500, silver-gold crash 11 lần (10 lần
500 tại đúng `refresh_symbol_map → overwritePartitions` như stack thật, 1 lần do chính thao tác dựng lại container)
và hết `on-failure:10`; khôi phục pool 1 → 150/150, 0 lỗi. Suốt ~2,5 giờ chạy E2E với bản sửa: **0 restart,
0 `SQLITE_BUSY`, 0 lỗi 500** ở mọi container test.

Nguyên nhân thứ hai chỉ có ở stack thật (OBS-03): checkpoint silver-gold trỏ tới snapshot bronze đã bị
`expire_snapshots` (7 ngày) xóa vì stack laptop tắt > 7 ngày → cần rebuild + checkpoint mới (quyết định của bạn).

## 3. Kết quả thực tế từng tầng (E2E-2, `--suite all`, seed 31: 35 PASS · 1 FAIL · 1 SIMULATED)

| Tầng | Kết quả | Số liệu |
|---|---|---|
| Synthetic → Kafka | PASS | golden 1 087 sinh = 1 087 giao, DLQ 2; faults 30 793 hợp lệ |
| Kafka → Bronze (Spark, exactly-once) | PASS | Bronze = Kafka hợp lệ (1 085; 30 793; 198 364 khi tải), 0 offset trùng |
| Bronze → Silver | PASS | 1 039, khử trùng 3, bỏ trễ 2, 0 khóa trùng, vnstock 0 |
| Silver → Gold | PASS | OHLCV 30/30, spread 10/10 khớp đáp án Decimal độc lập, 0 sai lệch |
| Trino | PASS | mọi đối soát đi qua Trino |
| Collector → PostgreSQL | PASS | collector bắt kịp cửa sổ (sau BUG-19), đủ metric gồm 3 metric trade_id và `close_price_1m` |
| Detector | **FAIL 10/11** (FT06 = ALG-01), 0 FP trong cửa sổ | mục 5 |
| Alert → Alertmanager → receiver cục bộ | PASS | không có receiver Telegram |
| RCA live | PASS | AC@1 0,636 · AC@3 1,000 · Avg@5 0,927 (11 sự cố), 602 ms; lineage tĩnh khi Marquez tắt; cửa sổ không alert → rỗng |
| FastAPI live / snapshot | PASS | live đọc metric store; snapshot giữ nguyên hành vi |
| Agent tools live | PASS | `list_alerts`, `query_metric` |
| ReAct agent | **SIMULATED** | fake LLM; LLM thật NOT RUN (không gọi API trả phí) |
| Prometheus | PASS | 7/9 target up (producer thật cố ý tắt) |
| Grafana / Marquez / Airflow / API container (profile ops, kiểm riêng) | PASS 8/8 | 5 dashboard; Marquez nhận lineage `bronze_trades`, `silver_trades`, `gold_ohlcv`; 3 DAG, 0 import error; API `mode: live` (`reports/integration/20261213-ops/ops-check.json`) |

## 4. Expected vs Actual (golden)

| Tầng | Expected | E2E-1 | E2E-2 lần 1 | E2E-2 lần 2 (idempotent) |
|---|---|---|---|---|
| Generated | 1 087 | 1 087 | 1 087 | 1 087 |
| DLQ | 2 | 2 | 2 | 2 |
| Bronze | 1 085 | 1 085 | 1 085 | 1 085 |
| Silver | 1 039 | 1 039 | 1 039 | 1 039 |
| Gold OHLCV | 30 | 30 | 30 | 30 |
| Gold Spread | 10 | 10 | 10 | 10 |

Golden chạy 4 lần trên cùng stack (gồm `20261213-golden-1`): không phát sinh trùng ở Silver/Gold. Giá trị kỳ vọng
không bị chỉnh.

## 5. Fault injection

| Lỗi | Detector kỳ vọng | E2E-1 | faults-3* | E2E-2 | MTTD giờ thật E2E-2 |
|---|---|---|---|---|---|
| FT07 schema drift | rule | PASS | PASS | PASS | (phần lịch sử) |
| FT12 null spike | rule | PASS | PASS | PASS | (phần lịch sử) |
| FT08 type/precision | rule | PASS | PASS | PASS | (phần lịch sử) |
| FT02 volume loss | zscore\|rule | PASS | PASS | PASS | 19 s |
| FT03 duplicate | rule | PASS | PASS | PASS | 84 s |
| FT05 late/out-of-order | bounds\|rule | PASS | PASS | PASS | 266 s |
| **FT06 clock skew** | historical_bounds | **PASS** | **FAIL** | **FAIL** | — |
| FT10 cross-source | **C1** | PASS bằng rule (C1 không chạy: BUG-19) | **C1** | **C1** | 210 s |
| FT01 stale feed | rule | PASS | PASS | PASS | 242 s |
| FT04 history replay | rule | PASS | PASS | PASS | 86 s |
| FT09 value anomaly | **C1** | PASS bằng rule+zscore (BUG-19) | **C1** | **C1** | 216 s |
| Market shock SOL (đối chứng) | không alert C1 | PASS | PASS | PASS | — |

\* faults-3 chấm lại bằng code đã sửa (BUG-21) trên alert còn trong DB (`rescored-*.csv`). faults-2 không đưa vào bảng:
6 mục được ghép nhầm với alert nhiễu trước khi chạy (độ trễ âm) — chính là lý do sửa BUG-20/21; nó vẫn là bằng chứng
đầu tiên C1 bắn đúng FT09/FT10 sau BUG-19.

- **BUG-01 xác minh**: luật trade_id bắn live cho FT02/FT03/FT04/FT05. **BUG-02 xác minh**: C1 bắt FT09/FT10 ở mọi lần
  sau BUG-19 và **không** bắn với market shock.
- **Dương tính giả**: E2E-2 0 trong cửa sổ tiêm lỗi; 166 alert "trước khi chạy" (độ tươi khi stack im lặng chờ
  cách ly) được phân loại và giữ trong `faults-false-positives.json` (không xóa).
- **Phần mềm vs thuật toán**: BUG-19/20/21/22 là lỗi phần mềm (đã sửa). **FT06 = ALG-01, giới hạn thuật toán**:
  `historical_bounds` fit quantile trên 180 phút **gồm cả điểm đã bị alert**; FT06 của lần trước (−2 946 ms) nằm trong
  lịch sử nên biên thành [−5 952; 3 066] và −2 942 ms không vượt. Chạy lại offline đúng code + cấu hình
  (`20261213-e2e-2/alg01-historical-bounds-offline.txt`): bỏ 4 điểm FT06 cũ → biên [22; 79] → bắt được. E2E-1 (lịch
  sử sạch) bắt được. Không đổi ngưỡng; đề xuất cho nhóm: loại điểm đã alert khỏi tập fit.

## 6. Recovery (E2E-2)

| Kịch bản | Kết quả | Số liệu |
|---|---|---|
| Restart bronze-stream + collector + detector giữa luồng | PASS | Kafka hợp lệ 2 773 = Bronze 2 773, 0 offset trùng; restart 15,9 s; bắt kịp 13,4 s |
| PostgreSQL mất 70 s | PASS | collector/detector ghi log lỗi, không crash; phục hồi sau 60,4 s; 12 dòng metric cho các phút mất kết nối được ghi bù |
| Restart silver-gold | PASS | lên lại 21,7 s, 0 khóa Silver trùng (MERGE idempotent) |
| Idempotency golden chạy lại | PASS | mục 4 |
| Restart loop catalog (A/B) | PASS với bản sửa | mục 2 |

## 7. Performance (E2E-2, profile load, trigger 10 s, laptop)

| Chỉ số | Giá trị |
|---|---|
| Kafka nhận | 198 364 sự kiện (producer gửi 2 938 sự kiện/s, gồm kiểm contract) |
| Thông lượng Kafka → Bronze end-to-end | 2 727 sự kiện/s |
| Độ trễ Kafka → Bronze p50 / p95 / p99 | 6,4 s / 20,2 s / 22,3 s |
| Độ trễ Bronze → Silver p50 / p95 | 48,6 s / 62,0 s |
| Silver → Gold p50 | 10,2 s |
| Chu kỳ detector (180 phút × 16 chuỗi, offline) | 1,6 s |
| Đỉnh CPU khi tải | spark-worker 98 %, trino 83 %, kafka 45 % |

Độ trễ chủ yếu do trigger micro-batch 10 s và bronze → silver đọc theo snapshot Iceberg; với trigger 60 s của
stack thật, mỗi tầng cộng thêm tối đa ~60 s.

## 8. Khả năng ingest snapshot thật

| Hạng mục | Trạng thái |
|---|---|
| Snapshot ghim `194418672198530857` nguyên vẹn | PASS: 52 634/52 634 file đúng kích thước, 123 535 902 bản ghi = summary |
| Active index từ manifest (không mở Parquet) | PASS: 2 profile `laptop-tar-20261212`, `laptop-dir-20261212`; cùng `index_sha256 e7eb3120…`; 0 thiếu/trùng/lỗi |
| Checksum + provenance riêng, đăng ký | PASS: `evaluation/bench/snapshot_profiles.json`; checksum ghim cũ không đổi |
| `bronze_convert` đọc TAR thường / thư mục đã giải nén | PASS (test trên bảng Iceberg giả) — **chưa chạy trên dữ liệu thật** (cấm tự động nhập) |
| Quy trình pilot 1 giờ | Sẵn sàng: `real-data-pilot-1h.md`, `tools/e2e/real_pilot.py` (bước plan đã chạy: 92 file) |
| Snapshot mới nhất `4083171805643766355` | WARN: thiếu manifest list — không dùng |

## 9. Vấn đề còn lại

| Mục | Mức | Hành động |
|---|---|---|
| ALG-01 FT06 sau sự cố lặp | thuật toán | nhóm quyết định cách làm sạch baseline; không đổi ngưỡng |
| OBS-03 checkpoint silver-gold thật trỏ snapshot đã expire | dữ liệu stack thật | khi bật lại: rebuild silver/gold khoảng thiếu, checkpoint mới; cân nhắc giữ snapshot ≥ thời gian tắt tối đa |
| Stack thật chưa có `CATALOG_CLIENTS: "1"` | P0 khi bật lại | đưa thay đổi `infra/docker-compose.yml` sang `~/finobs` (WSL) trước `up -d` |
| C: còn 8,7 GB (< 10 GB khuyến nghị) | môi trường | mục 11 |
| LLM thật, Telegram thật | NOT RUN (cố ý) | cần cho phép + chi phí |
| Pilot dữ liệu thật | NOT RUN (cố ý) | theo `real-data-pilot-1h.md` |
| Chưa commit | — | toàn bộ thay đổi nằm trong worktree, chưa commit/push |

## 10. Lệnh PowerShell chạy lại từ đầu

`end-to-end-guide.md`, mục 6 "Chạy lại từ đầu".

## 11. Tài nguyên

| Hạng mục | Đo được |
|---|---|
| RAM stack test lõi | ~4,4–5,6 GiB (Trino 1,2–1,5 GiB, spark-worker 0,6–1,9 GiB) |
| RAM lõi + ops | ~6,3 GiB / 7,76 GiB VM — chỉ bật ops khi cần |
| Volume `finobs-it_*` | ~370 MB |
| Đĩa sau phiên | C: 8,7 GB trống (giảm ~2,6 GB trong phiên do VHDX Docker lớn lên), D: 11,7 GB, A: 44,8 GB |
| RAM Windows sau khi dừng stack | 0,6 GB trống / 15,7 GB (VM WSL chưa trả bộ nhớ) |
| Thời gian | golden ~2 phút; faults ~25 phút (+ tới 16 phút chờ cách ly); recovery ~10 phút; performance ~10 phút; `--suite all` ~1,5–2 giờ |

## Mức sẵn sàng

| Mức | Kết luận |
|---|---|
| READY FOR SYNTHETIC TEST | **ĐẠT** — E2E Docker hai lượt (E2E-1, E2E-2 `--suite all`) + faults-2/3; luồng lõi PASS; chỉ FT06 (thuật toán) |
| READY FOR REAL DATA PILOT | **ĐẠT CÓ ĐIỀU KIỆN** — công cụ + index + quy trình sẵn sàng; cần bạn cho phép bước chuyển đổi/replay |
| READY FOR FULL REAL DATA IMPORT | **CHƯA** — cần pilot PASS, quyết định catalog đích, xử lý OBS-03 |
