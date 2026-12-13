# Kiểm kê hệ thống FinObs (Phase 0)

Ngày kiểm kê: 2026-12-13. Nhánh: `claude/finobs-integration-testing-19eb2a` (từ `main` @ `212875d`).
Phương pháp: đọc mã nguồn, cấu hình, compose, Makefile, CI; chạy toàn bộ unit test làm mốc (279 test, OK,
1 skip) trước khi sửa. Không chạm stack thật (project Compose `finobs`), không đọc/ghi dữ liệu thật ngoài
metadata chỉ đọc ở Phase 14.

Mức ưu tiên: **P0** chặn chạy được hệ thống/đánh mất dữ liệu; **P1** sai kết quả hoặc chức năng chính không
chạy trong môi trường live; **P2** thiếu khả năng kiểm thử/vận hành, số liệu dễ hiểu sai; **P3** vệ sinh, tài liệu.

## Luồng dữ liệu tổng thể

```
sàn (WS/REST) ─► producer (platform/ingest/produce.py) ─► Kafka raw.<nguồn>.trade (+ raw.dlq)
                     │  ContractGate (platform/contracts)            │
                     └─► file raw .jsonl.gz ─► metrics-collector     ▼
                                               (run_loop.py)   bronze-stream (Spark, Iceberg bronze.trades_raw)
                                                    │                 ▼
                                                    │          silver-gold (Spark: silver.trades, gold.ohlcv_1m,
                                                    │                       gold.cross_exchange_spread)
                                                    │                 │ Trino
                                                    ▼                 ▼
                                    PostgreSQL metric store ◄── table_metrics (Trino)
                                                    │
                                              detector-runner ─► bảng alerts ─► RCA / Agent / API
                                                    │
                                 Prometheus ◄── exporter ─► Alertmanager ─► Telegram (thật) / alert-sink (test)
                                 Marquez (OpenLineage) ◄── Spark jobs; Airflow: reconcile/backfill hằng ngày
```

## Bảng module

| Module | Input | Output | Dependency | Current Status | Issue | Priority |
|---|---|---|---|---|---|---|
| Producer `platform/ingest/produce.py` + adapter sàn (đóng băng) | WS Binance/Coinbase/Kraken, REST VNStock | Kafka `raw.<nguồn>.trade`, `raw.dlq`; file raw `.jsonl.gz` | Kafka, `config/symbols.json`, contracts | Hoạt động (unit test OK). Chỉ chạy nguồn thật | Không có chế độ synthetic/replay vào Kafka → không thể E2E không cần sàn thật | P1 (đã xử lý bằng adapter ngoài: `tools/e2e/synthetic.py` + `KafkaSink`) |
| Contracts `platform/contracts` (đóng băng) | envelope JSON | hợp lệ / danh sách lỗi | jsonschema | OK, 83/83 fixture hợp lệ, 8/8 fixture lỗi bị bắt | `transport` có `additionalProperties:false` → bản ghi replayer gắn `transport.is_synthetic` sẽ vào DLQ nếu gửi qua Kafka | P2 (ghi nhận, không sửa file đóng băng) |
| Replayer `infra/replay/replayer.py` | file raw / export ngày | JSONL (dry-run) | — | Chỉ dry-run/JSONL | Số liệu "throughput" trước đây chỉ là DryRunSink, không đo Kafka/Spark | P2 (đã thêm `KafkaSink`, `--kafka`) |
| Bronze stream `platform/streaming/bronze_trades.py` (đóng băng) | Kafka theo `KAFKA_TOPIC_PATTERN` | `iceberg.bronze.trades_raw` (append, exactly-once qua checkpoint) | Spark 3.5.3, Iceberg REST, MinIO | OK | Không có cách trỏ sang topic test ngoài env → dùng env `KAFKA_TOPIC_PATTERN` (không sửa file) | — |
| Silver/Gold `platform/streaming/silver_gold.py` | bronze | `silver.trades` (MERGE dedup, bỏ trễ >600 s, chỉ crypto), `gold.ohlcv_1m`, `gold.cross_exchange_spread` | Spark, Iceberg | OK (test Spark trong image) | Tên bảng cố định → stack test phải là catalog/MinIO riêng (đã làm bằng project `finobs-it`) | P3 |
| Metrics collector `observability/collectors/run_loop.py` | file raw, Trino | `metric_observations` | PostgreSQL, Trino | Chạy | (1) Không sinh `trade_id_duplicate/out_of_order/gap` mà luật detector dùng; (2) `close_price_1m` chỉ 1 phút mỗi vòng → mất phút khi collector khởi động lại | **P1** (1), P2 (2) — đã sửa |
| Detector runner `observability/detectors/runner.py` | metric store | bảng `alerts`, metric Prometheus | `config/detectors.yaml` (đóng băng ngưỡng) | Chạy | Không lấy 3 metric trade_id → luật FT02/03/04/05 không bao giờ chạy live | **P1** — đã sửa (không đổi ngưỡng) |
| RCA `observability/rca/*` | alert, metric, lineage | ứng viên nguyên nhân xếp hạng | Marquez (tùy chọn) | Chỉ chạy offline (bench) và snapshot API | Không có đường live từ bảng alerts | P2 — đã thêm `live_rca.py` |
| ReAct Agent `agent/` | incident, tool chỉ đọc | giả thuyết + bằng chứng | LLM (fake/thật), metric store, Marquez, Trino | Fake LLM OK; LLM thật cần key | `fake_world` thiếu Kraken/VNStock và dùng tên job khác hệ thống thật | P3 (ghi nhận) |
| FastAPI `api/main.py` | snapshot JSON | `/health`, `/incidents`, `/sources/trust`, `/slo` | — | Chỉ snapshot | Không có chế độ live → API không phản ánh hệ thống chạy | P2 — đã thêm `FINOBS_API_MODE=live` (giữ snapshot mặc định) |
| Prometheus/Alertmanager/Grafana | exporter, rule | alert, dashboard | Telegram (entrypoint sinh cấu hình từ env) | Chạy | Không có receiver test → test cảnh báo sẽ gửi Telegram thật | P1 cho môi trường test — đã thêm cấu hình Alertmanager test + `alert-sink` |
| Marquez / OpenLineage | sự kiện Spark | đồ thị lineage | PostgreSQL | Chạy (profile ops) | — | — |
| Airflow reconcile/backfill | file chính thức Binance, Iceberg | báo cáo reconcile, backfill | Trino, Spark | Test trong image `finobs-airflow:local` | Lịch chạy thật tải dữ liệu ngoài → stack test tắt scheduler job | P3 |
| Compose `infra/docker-compose.yml` | `.env` | stack `finobs` | Docker | Chạy (stack thật của người dùng) | `container_name` cố định, cổng cố định, producer thật trong mặc định, `restart: unless-stopped` → không thể chạy stack test song song; Docker Desktop khởi động lại là producer sàn thật tự chạy | **P1** — đã thêm overlay `infra/docker-compose.it.yml` (project `finobs-it`) |
| Môi trường Windows | — | — | Python, Docker Desktop | `.venv` cũ trỏ tới Python Codex không còn; console cp1258 | Lỗi `UnicodeEncodeError` khi in tiếng Việt; không có `make`/`java` | P2 — `.venv-it`, `PYTHONUTF8=1`, `scripts/finobs.ps1` |
| CI `.github/workflows/ci.yml` | repo | ruff, unit, contract, scenario, Spark, Airflow | — | OK | Có guard "mọi file test phải chạy trong CI" → test mới phải đăng ký | P3 — đã đăng ký |

## Kết luận Phase 0

- Không có P0 trong mã. P0 *vận hành*: stack thật tự khởi động khi Docker Desktop bật (kể cả producer sàn
  thật) và chiếm ~5,2/7,8 GB RAM VM Docker → chặn chạy stack test song song. Không tự xử lý (cần người dùng).
- 3 lỗi P1 có thể sửa không đụng file đóng băng: metric trade_id cho luật detector, cách ly compose,
  receiver cảnh báo test. Đã sửa, xem `bug-fix-report.md`.
- Mọi sửa đổi nằm ngoài danh sách file đóng băng Bronze (`docs/conventions/bronze-freeze.md`).
