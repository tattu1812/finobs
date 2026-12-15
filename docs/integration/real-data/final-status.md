# Bàn giao FinObs ngày 14/12/2026

**Cập nhật ngày 15/12/2026.** Xem [kết quả C1–C3](research-results.md), [kho Spark Batch, Iceberg, Trino](spark-batch.md) và [dashboard bốn nguồn](four-markets.md) trên nhánh `codex/hoàn-thiện-90%-dự-án`.

**Cập nhật sau pilot.** Đã xử lý toàn bộ 123.535.902 dòng bằng DuckDB, có [dashboard và báo cáo toàn bộ lịch sử](full-history.md). Trạng thái bên dưới mô tả riêng đợt replay Kafka trước đó.

**Pilot dữ liệu thật một giờ đạt đối soát. API sẵn sàng cho Streamlit đọc dữ liệu pilot. Chưa đủ điều kiện nhập toàn bộ hoặc xác nhận detector live.**

Nhánh `feature/real-data-validation` xuất phát từ `finobs-e2e2-checkpoint` tại `9d31a53843029628b8e2d79ae416050a33541dfe`. Dùng worktree do Codex quản lý trên C, truy cập qua `D:\ki1\Big Data\finobs-real-data`. Không thay đổi main và checkout tích hợp. Commit bàn giao tra bằng `git log -1 --format=%H -- docs/integration/real-data/final-status.md` trên nhánh này. Không push hoặc merge.

## Kết quả

| Trạng thái | Hạng mục | Bằng chứng |
|---|---|---|
| PASS | Môi trường thử nghiệm, preflight 26/26, 14 dịch vụ lõi và 3 init, thêm API | [Môi trường](environment-audit.md) |
| PASS | Snapshot ghim 194418672198530857. Kiểm tra 52.634 file active, 123.535.902 dòng theo manifest, giải mã 92 file được chọn | [Nguồn](snapshot-validation.md) |
| PASS | Một lần Kafka, đối chiếu 7/7 dòng, kiểm từng giao dịch và giá trị Gold | [Pilot](pilot-1h-results.md), [đối soát](reconciliation-report.md) |
| PASS | Đọc MinIO 75 file hai lần, lag 0 trên 12 partition, giữ nguyên 4 snapshot sau khi khởi động lại hai driver | [Storage](evidence/storage.json), [sau khởi động](evidence/post-restart.json) |
| PASS | Thử MERGE hai lần cho 17.242 dòng trong catalog tạm, chênh lệch 0 | [Retry](evidence/retry.json) |
| PASS | HTTP live 22/22, 13 route GET, bốn liên kết dữ liệu trực tiếp trong tài liệu | [API cho Streamlit](../dashboard-api-contract.md), [HTTP](evidence/api-smoke.json), [OpenAPI](evidence/api-contract.json) |
| PASS | Ruff, compileall, 347 ca đạt và 4 skip trong 351 unit test, 83 mẫu hợp lệ, bắt đủ 26 mẫu lỗi, SLO YAML đạt, Spark 8/8 và tích hợp Airflow cùng đối soát 44/44 | [Mã thoát](evidence/steps.json) |
| PASS | Chạy riêng 3 ca Alertmanager bị bỏ qua do Windows thiếu sh. Container Linux tách mạng, chỉ kết xuất cấu hình | [Kết quả test](evidence/steps.json) |
| FAIL | Ca thứ tư chạy riêng, MetricStoreIntegrationTest cần dữ liệu Binance gần hiện tại. 116 mẫu đều source_unavailable | [Chẩn đoán metric](evidence/metric-store.json) |
| FAIL | 10/12 ca detector hồi cứu đạt. FT06 trượt trên Binance và Coinbase, exit 1 | [Đánh giá](observability-evaluation.md) |
| BLOCKED | Xác nhận độ chính xác giám sát live, khôi phục stack thật và chứng nhận độ phủ thị trường | [Vấn đề còn mở](known-issues.md) |
| NOT RUN | Nạp 6 giờ, 24 giờ, nhiều ngày, toàn snapshot. Không chạy lại cả E2E tổng hợp, không gọi LLM hoặc Telegram thật | [Đề xuất mở rộng](full-import-plan.md) |

Đã thực thi riêng cả bốn ca skip, ba đạt và một thất bại. Không tính số ca chạy riêng vào kết quả ban đầu của lệnh unit test. [Hướng dẫn vận hành](runbook.md) có cách đọc lại mà không phát lại Kafka.

## Expected và Actual trên gói BTC

| Tầng | Expected | Actual |
|---|---:|---:|
| Gói từ Parquet | 504.754 | 504.754 |
| Kafka hợp lệ | 504.754 | 504.754 |
| DLQ mới | 0 | 0 |
| Bronze | 504.754 | 504.754 |
| Silver | 504.727 | 504.727 |
| Gold OHLCV | 114 | 114 |
| Gold trade_count | 504.727 | 504.727 |
| Gold spread | 53 | 53 |

Ngày 05/12/2026 từ 11:00 đến trước 12:00 UTC theo ingest_time. Binance BTCUSDT 281.023, Coinbase BTC-USD 223.731. Bronze giữ 27 lần trùng Coinbase, Silver loại đúng 27. Chênh lệch khi lọc theo event time do 1.351 giao dịch ở phút 10:59. Trong đúng giờ sự kiện, có 503.403 Bronze, 503.376 Silver, 112 nến và 52 spread. Không điền tám phút trống Binance. Đã sửa sai số quote_volume và VWAP, sau sửa không có ô sai với phép tính độc lập.

## Kết nối và vận hành

Giữ lõi finobs-it và API tại [127.0.0.1:18090](http://127.0.0.1:18090/docs) cho Streamlit. Chọn [pilot cụ thể](http://127.0.0.1:18090/pilots?pilot=pilot-20261205T1100Z-laptop-dir-20261212). Giao diện đọc được metrics, cảnh báo, RCA, trust, SLO cấu hình, pipeline, lag tổng hợp, số liệu từng tầng, OHLCV, đối soát và kết quả hồi cứu. Chưa có API riêng cho lag từng partition, VWAP, spread, SLO thực đo và WebSocket. Giữ trạng thái trống hoặc null khi không có dữ liệu live. Không sửa Streamlit.

**Giữ nguyên container Kafka test.** Log đang ở ngoài mount bền vững. Nếu cần giải phóng RAM, dùng stop-test và giữ nguyên container, volume, checkpoint. Không tạo lại broker. Dữ liệu gốc chỉ được đọc. Stack thật vẫn dừng.

## Các quyết định cần duyệt

1. Chọn đích lịch sử và vùng đĩa riêng, phương án broker bền vững, rồi duyệt thử 6 giờ BTC. Chưa duyệt full import. [Chi phí đo được](performance-report.md) cho dự báo tuần tự khoảng 71 giờ cho toàn snapshot, mức dự phòng đề xuất 40–60 GiB, phải hiệu chỉnh sau mốc 6 giờ.
2. Duyệt riêng kế hoạch OBS-03 trước khi can thiệp stack thật, gồm catalog, thời hạn snapshot, dựng bảng song song và checkpoint mới.
3. Xác định nguồn đối chứng để đánh giá thiếu ID Binance và môi trường có nguồn live liên tục. Chỉ cân nhắc thay detector sau khi đánh giá FT06 cùng báo giả trên các khoảng có nhãn.

## Danh sách tệp bàn giao

| Nhóm | Đường dẫn tương đối từ gốc Git |
|---|---|
| Cấu hình và kiểm thử | `.dockerignore`, `.gitignore`, `Makefile`, `scripts/finobs.ps1`, `infra/docker-compose.it.yml` |
| API | `api/main.py`, `api/dashboard.py`, `tools/e2e/dashboard_smoke.py` |
| Gói, streaming và hồi cứu | `evaluation/bench/bronze_convert.py`, `evaluation/bench/pilot_historical.py`, `platform/streaming/silver_gold.py`, `observability/detectors/features.py` |
| Pilot | `tools/e2e/real_pilot.py`, `tools/e2e/pilot_input.py`, `tools/e2e/real_audit.py`, `tools/e2e/pilot_storage.py`, `tools/e2e/pilot_retry.py` |
| Test | `tests/test_integration_tooling.py`, `tests/test_pilot_historical.py`, `tests/test_real_audit.py`, `tests/test_s9_api.py`, `tests/test_silver_gold.py` |
| Hướng dẫn tích hợp | `docs/integration/dashboard-api-contract.md`, `docs/integration/real-data-pilot-1h.md` |
| Báo cáo trong `docs/integration/real-data/` | `environment-audit.md`, `snapshot-validation.md`, `pilot-1h-results.md`, `reconciliation-report.md`, `observability-evaluation.md`, `performance-report.md`, `full-import-plan.md`, `known-issues.md`, `runbook.md`, `final-status.md` |
| Chỉ số đã lọc | [Thư mục evidence](evidence/) chứa JSON tổng hợp. Các gói, báo cáo thô, index, cấu hình cục bộ, Parquet và log nằm ngoài Git. |
