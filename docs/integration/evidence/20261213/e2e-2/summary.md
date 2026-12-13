# Integration run 20261213-e2e-2

Thời điểm: 2026-12-13T15:38:32.031Z

| Trạng thái | Số bước |
|---|---|
| FAIL | 1 |
| PASS | 35 |
| SIMULATED | 1 |

| Bước | Kết quả | Ghi chú |
|---|---|---|
| preflight | PASS |  |
| stack test sẵn sàng | PASS |  |
| golden: producer -> Kafka | PASS | sinh 1087, giao 1087, DLQ 2 |
| golden: Kafka -> Bronze (đủ, không trùng offset) | PASS |  |
| golden: Bronze schema/payload/metadata | PASS |  |
| golden: Bronze -> Silver (khử trùng, bỏ trễ, chỉ crypto) | PASS |  |
| golden: Silver đúng quy tắc | PASS |  |
| golden: Gold OHLCV/VWAP khớp đáp án độc lập | PASS |  |
| golden: Gold cross-exchange spread | PASS |  |
| faults: cách ly thời gian với lần chạy trước | PASS |  |
| faults: producer synthetic -> Kafka + file raw | PASS |  |
| faults: Bronze nhận đủ | PASS |  |
| faults: collector bắt kịp cửa sổ | PASS |  |
| faults: Metric Store có metric của lần chạy | PASS |  |
| faults: detector phát hiện lỗi tiêm | FAIL | 10/11 loại lỗi có alert khớp; 166 alert không khớp ground truth (trong cửa sổ: 0, trước khi chạy: 166, feed dừng sau khi kết thúc: 0) |
| RCA tất định trên alert/metric/lineage của lần chạy | PASS | lineage tĩnh (Marquez không chạy trong profile lõi) |
| RCA khi Marquez không khả dụng | PASS |  |
| RCA trên cửa sổ không có alert | PASS |  |
| FastAPI live mode (đọc metric store test) | PASS |  |
| FastAPI snapshot mode vẫn giữ nguyên | PASS |  |
| Agent tools đọc backend live (list_alerts, query_metric) | PASS |  |
| ReAct Agent (fake LLM) trên backend live | SIMULATED | LLM giả lập (ScriptedFakeLLM); LLM thật NOT RUN (không gọi API trả phí) |
| Prometheus scrape target của stack test | PASS | 7/9 up (producer thật không chạy -> down là đúng) |
| Prometheus có metric pipeline | PASS |  |
| Alert rule -> Alertmanager -> receiver test cục bộ | PASS | Không có receiver Telegram trong cấu hình test |
| recovery: cách ly thời gian với lần chạy trước | PASS |  |
| Recovery: restart bronze-stream giữa luồng (checkpoint, exactly-once) | PASS |  |
| Recovery: PostgreSQL tạm mất kết nối | PASS |  |
| Recovery: restart silver-gold (MERGE idempotent) | PASS |  |
| Performance: load qua Kafka -> Bronze -> Silver -> Gold | PASS |  |
| golden2: producer -> Kafka | PASS | sinh 1087, giao 1087, DLQ 2 |
| golden2: Kafka -> Bronze (đủ, không trùng offset) | PASS |  |
| golden2: Bronze schema/payload/metadata | PASS |  |
| golden2: Bronze -> Silver (khử trùng, bỏ trễ, chỉ crypto) | PASS |  |
| golden2: Silver đúng quy tắc | PASS |  |
| golden2: Gold OHLCV/VWAP khớp đáp án độc lập | PASS |  |
| golden2: Gold cross-exchange spread | PASS |  |

## Tiêm lỗi

| Scenario | Loại | Nguồn | Mã | Detector kỳ vọng | Detector thực tế | Độ trễ (s) | Kết quả |
|---|---|---|---|---|---|---|---|
| faults-01-FT07 | FT07_schema_drift | binance | ETHUSDT | rule_threshold | rule_threshold | None | PASS |
| faults-02-FT12 | FT12_null_spike | kraken | XRP/USD | rule_threshold | rule_threshold | None | PASS |
| faults-03-FT08 | FT08_type_precision | coinbase | SOL-USD | rule_threshold | rule_threshold | None | PASS |
| faults-04-FT02 | FT02_volume_loss | binance | XRPUSDT | zscore|rule_threshold | historical_bounds|rule_threshold | -30.0 | PASS |
| faults-05-FT03 | FT03_duplicate_events | coinbase | ETH-USD | rule_threshold | rule_threshold | 30.0 | PASS |
| faults-06-FT05 | FT05_late_out_of_order | kraken | ETH/USD | historical_bounds|rule_threshold | rule_threshold | 210.0 | PASS |
| faults-07-FT06 | FT06_clock_skew | binance | SOLUSDT | historical_bounds |  | None | FAIL |
| faults-08-FT10 | FT10_cross_source_mismatch | coinbase | BTC-USD | cross_source_c1 | cross_source_c1 | 30.0 | PASS |
| faults-09-FT01 | FT01_stale_feed | kraken | SOL/USD | rule_threshold | rule_threshold | 210.0 | PASS |
| faults-10-FT04 | FT04_history_replay | coinbase | XRP-USD | rule_threshold | rule_threshold | 30.0 | PASS |
| faults-11-FT09 | FT09_value_anomaly | binance | ETHUSDT | cross_source_c1 | cross_source_c1 | 30.0 | PASS |
| faults-MKT-SOL | MARKET_EVENT | all | SOL |  |  | None | PASS |
