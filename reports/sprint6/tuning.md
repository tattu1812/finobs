# Tuning detector — Sprint 6 (chỉ tập tuning)

- Kịch bản tuning: **74** (66 sự cố)
- Hàm mục tiêu: J = số sự cố phát hiện được − 1 × số kịch bản có báo giả
- Đóng băng lúc: 2026-11-29T09:25:14Z

| Bước | Tham số | Giá trị | J | Phát hiện | Kịch bản có báo giả |
|---|---|---|---|---|---|
| start | — | — | -9 | 65 | 74 |
| pass1 | zscore_single.threshold | 6.0 | -4 | 65 | 69 |
| pass1 | zscore_single.threshold | 8.0 | -2 | 65 | 67 |
| pass1 | zscore_single.threshold | 12.0 | 6 | 65 | 59 |
| pass1 | zscore_single.window | 60 | 13 | 65 | 52 |
| pass1 | zscore_single.metrics | ['trade_count_1m'] | 37 | 56 | 19 |
| pass1 | historical_bounds.enabled | True | 39 | 64 | 25 |
| pass1 | historical_bounds.margin_factor | 1.0 | 42 | 62 | 20 |
| pass1 | rules.trade_id_gap_missing_1m | 0 | 43 | 63 | 20 |
| pass1 | rules.trade_id_duplicate_count_1m | 5 | 47 | 62 | 15 |

Tham số cuối cùng: xem `config/detectors.yaml`.
