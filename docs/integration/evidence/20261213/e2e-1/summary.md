# Integration run 20261213-e2e-1

Thời điểm: 2026-12-13T14:26:01.486Z

| Trạng thái | Số bước |
|---|---|
| FAIL | 1 |
| PASS | 22 |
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
| faults: producer synthetic -> Kafka + file raw | PASS |  |
| faults: Bronze nhận đủ | PASS |  |
| faults: collector bắt kịp cửa sổ | FAIL |  |
| faults: Metric Store có metric của lần chạy | PASS |  |
| faults: detector phát hiện lỗi tiêm | PASS | 11/11 loại lỗi có alert khớp; 19 alert không khớp ground truth |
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

## Tiêm lỗi

| Scenario | Loại | Nguồn | Mã | Detector kỳ vọng | Detector thực tế | Độ trễ (s) | Kết quả |
|---|---|---|---|---|---|---|---|
| faults-01-FT07 | FT07_schema_drift | binance | ETHUSDT | rule_threshold | rule_threshold | None | PASS |
| faults-02-FT12 | FT12_null_spike | kraken | XRP/USD | rule_threshold | rule_threshold | None | PASS |
| faults-03-FT08 | FT08_type_precision | coinbase | SOL-USD | rule_threshold | rule_threshold | None | PASS |
| faults-04-FT02 | FT02_volume_loss | binance | XRPUSDT | zscore|rule_threshold | rule_threshold | 52.0 | PASS |
| faults-05-FT03 | FT03_duplicate_events | coinbase | ETH-USD | rule_threshold | rule_threshold | 52.0 | PASS |
| faults-06-FT05 | FT05_late_out_of_order | kraken | ETH/USD | historical_bounds|rule_threshold | historical_bounds|rule_threshold | 52.0 | PASS |
| faults-07-FT06 | FT06_clock_skew | binance | SOLUSDT | historical_bounds | historical_bounds | 52.0 | PASS |
| faults-08-FT10 | FT10_cross_source_mismatch | coinbase | BTC-USD | cross_source_c1 | rule_threshold | 592.0 | PASS |
| faults-09-FT01 | FT01_stale_feed | kraken | SOL/USD | rule_threshold | rule_threshold | 232.0 | PASS |
| faults-10-FT04 | FT04_history_replay | coinbase | XRP-USD | rule_threshold | rule_threshold | 52.0 | PASS |
| faults-11-FT09 | FT09_value_anomaly | binance | ETHUSDT | cross_source_c1 | rule_threshold|zscore_single | 292.0 | PASS |
| faults-MKT-SOL | MARKET_EVENT | all | SOL |  |  | None | PASS |
