# Integration run 20261213-faults-3

Thời điểm: 2026-12-13T14:59:41.420Z

| Trạng thái | Số bước |
|---|---|
| FAIL | 1 |
| PASS | 9 |

| Bước | Kết quả | Ghi chú |
|---|---|---|
| preflight | PASS |  |
| stack test sẵn sàng | PASS |  |
| faults: producer synthetic -> Kafka + file raw | PASS |  |
| faults: Bronze nhận đủ | PASS |  |
| faults: collector bắt kịp cửa sổ | PASS |  |
| faults: Metric Store có metric của lần chạy | PASS |  |
| faults: detector phát hiện lỗi tiêm | FAIL | 7/11 loại lỗi có alert khớp; 177 alert không khớp ground truth (trong cửa sổ: 0, trước khi chạy: 177, feed dừng sau khi kết thúc: 0) |
| RCA tất định trên alert/metric/lineage của lần chạy | PASS | lineage tĩnh (Marquez không chạy trong profile lõi) |
| RCA khi Marquez không khả dụng | PASS |  |
| RCA trên cửa sổ không có alert | PASS |  |

## Tiêm lỗi

| Scenario | Loại | Nguồn | Mã | Detector kỳ vọng | Detector thực tế | Độ trễ (s) | Kết quả |
|---|---|---|---|---|---|---|---|
| faults-01-FT07 | FT07_schema_drift | binance | ETHUSDT | rule_threshold |  | None | FAIL |
| faults-02-FT12 | FT12_null_spike | kraken | XRP/USD | rule_threshold |  | None | FAIL |
| faults-03-FT08 | FT08_type_precision | coinbase | SOL-USD | rule_threshold |  | None | FAIL |
| faults-04-FT02 | FT02_volume_loss | binance | XRPUSDT | zscore|rule_threshold | rule_threshold | 6.0 | PASS |
| faults-05-FT03 | FT03_duplicate_events | coinbase | ETH-USD | rule_threshold | rule_threshold | 66.0 | PASS |
| faults-06-FT05 | FT05_late_out_of_order | kraken | ETH/USD | historical_bounds|rule_threshold | rule_threshold | 186.0 | PASS |
| faults-07-FT06 | FT06_clock_skew | binance | SOLUSDT | historical_bounds |  | None | FAIL |
| faults-08-FT10 | FT10_cross_source_mismatch | coinbase | BTC-USD | cross_source_c1 | cross_source_c1 | 6.0 | PASS |
| faults-09-FT01 | FT01_stale_feed | kraken | SOL/USD | rule_threshold | rule_threshold | 186.0 | PASS |
| faults-10-FT04 | FT04_history_replay | coinbase | XRP-USD | rule_threshold | rule_threshold | 6.0 | PASS |
| faults-11-FT09 | FT09_value_anomaly | binance | ETHUSDT | cross_source_c1 | cross_source_c1 | 6.0 | PASS |
| faults-MKT-SOL | MARKET_EVENT | all | SOL |  |  | None | PASS |
