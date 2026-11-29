# Kết quả Sprint 6 — FinObs-Bench trên dữ liệu thật (SƠ BỘ)

> Sinh tự động bởi `evaluation/bench/report_sprint6.py` từ `reports/sprint6/*.json`. **Sơ bộ**: dữ liệu là 2026-11-25 15:00–24:00 UTC (+ đối chứng 2026-11-26); chưa đủ 14 ngày. Số chính thức cần đợt thu 14 ngày (docs/sprint6/summary.md).

## 1. Phát hiện (M2, M4) — tham số đã đóng băng

Cấu hình: `config/detectors.yaml`, đóng băng lúc `2026-11-29T09:25:14Z` (chọn **chỉ** trên tập tuning). Cảnh báo ở sàn khác hoặc ngoài [bắt đầu lỗi, kết thúc + 300 s] đều là báo giả.

| Chỉ số | Tuning | Eval |
|---|---|---|
| Kịch bản (sự cố / đối chứng) | 74 (66 / 8) | 58 (44 / 14) |
| **Recall** (sự cố phát hiện được) | 62/66 = 93.9 % | 43/44 = 97.7 % |
| **MTTD** trung vị / trung bình / p90 | 60 s / 91.9 s / 180 s | 60 s / 75.3 s / 120 s |
| Độ chính xác theo cảnh báo | 93.2 % | 91.0 % |
| Kịch bản có ít nhất 1 báo giả | 15/74 | 16/58 |
| Phút báo giả / giờ dữ liệu (mọi kịch bản) | 0.757 | 0.931 |
| **Đối chứng có báo giả** | 3/8 | 4/14 |
| Phút báo giả / giờ trên đối chứng | 1.75 | 1.143 |

### Theo loại lỗi (tập eval)

| Loại lỗi (eval) | Phát hiện | Recall | MTTD trung vị | Detector bắt đầu tiên |
|---|---|---|---|---|
| `FT01_stale_feed` feed đứng | 4/4 | 100.0 % | 180 s | rule_threshold (4) |
| `FT02_volume_loss` mất tin | 4/4 | 100.0 % | 60 s | rule_threshold (4) |
| `FT03_duplicate_events` trùng tin | 4/4 | 100.0 % | 90 s | rule_threshold (4) |
| `FT04_history_replay` phát lại lịch sử | 4/4 | 100.0 % | 60 s | rule_threshold (4) |
| `FT05_late_out_of_order` trễ / đảo thứ tự | 4/4 | 100.0 % | 60 s | historical_bounds (4) |
| `FT06_clock_skew` lệch đồng hồ | 3/4 | 75.0 % | 60 s | historical_bounds (3) |
| `FT07_schema_drift` đổi schema | 4/4 | 100.0 % | 60 s | rule_threshold (4) |
| `FT08_type_precision` sai kiểu / độ chính xác | 4/4 | 100.0 % | 60 s | rule_threshold (3), cross_source_c1 (1) |
| `FT09_value_anomaly` giá x1000 | 4/4 | 100.0 % | 60 s | cross_source_c1 (4) |
| `FT10_cross_source_mismatch` lệch giữa các sàn | 4/4 | 100.0 % | 60 s | cross_source_c1 (4) |
| `FT12_null_spike` giá rỗng | 4/4 | 100.0 % | 60 s | rule_threshold (4) |

Báo giả trên tập eval theo detector (số cảnh báo): `historical_bounds` 20, `rule_threshold` 7.

## 2. Tuning (chỉ tập tuning)

| | Trước tuning | Sau tuning |
|---|---|---|
| Recall tuning | 98.5 % | 93.9 % |
| Kịch bản tuning có báo giả | 74/74 | 15/74 |
| Recall eval (để tham khảo, KHÔNG dùng để chọn) | 100.0 % | 97.7 % |

Tham số tuning đã đổi (theo thứ tự): `zscore_single.threshold` = 6.0, `zscore_single.threshold` = 8.0, `zscore_single.threshold` = 12.0, `zscore_single.window` = 60, `zscore_single.metrics` = ['trade_count_1m'], `historical_bounds.enabled` = True, `historical_bounds.margin_factor` = 1.0, `rules.trade_id_gap_missing_1m` = 0, `rules.trade_id_duplicate_count_1m` = 5.

## 3. Chẩn đoán nguyên nhân gốc (M5, M6) — tập eval

| Bộ chẩn đoán | AC@1 | AC@3 | AC@1 tính cả sự cố bỏ sót | MTTDiag trung vị | Bằng chứng hợp lệ (M6) |
|---|---|---|---|---|---|
| Heuristic lineage | 83.7 % | 100.0 % | 81.8 % | 0.0009 s | không áp dụng |
| Agent LLM | chưa đo | chưa đo | — | — | — |

> Không có FINOBS_LLM_API_KEY: kết quả agent LLM thật chưa đo (không thay bằng LLM giả).

Sự cố eval: 44, phát hiện được: 43. Bộ chẩn đoán thấy mọi cảnh báo trong [t − 15 phút, t + 5 phút] quanh cảnh báo khớp đầu tiên, kể cả báo giả ở sàn khác.

**Đọc đúng các con số này:**

- Chỉ có 3 ứng viên (`raw.<sàn>.trade` của 3 sàn), nên **AC@3 = 100 % là tầm thường**, không nói lên chất lượng chẩn đoán.
- 34 / 43 sự cố chỉ có đúng sàn bị lỗi phát cảnh báo: một ứng viên, heuristic không thể sai.
- Ở **9 ca khó** (có cảnh báo ở sàn khác cùng cửa sổ), heuristic chỉ đúng **AC@1 = 22.2 %**: các cảnh báo cùng phút nên hoà điểm, thứ tự bị phá theo tên (binance < coinbase < kraken). Đây là chỗ cần agent LLM (đọc metric, so chéo) hoặc heuristic tốt hơn.

## 4. Thử mở rộng (PL-6)

| Số mã | Sự kiện | Replay (sự kiện/s) | Dựng metric từ bản ghi (s) | Chạy detector (s) | Tổng / phút dữ liệu | RAM |
|---|---|---|---|---|---|---|
| 10 | 16514 | 2901 | 3.6 | 0.01 | 1.206 s | 3.8 MB |
| 100 | 118276 | 2884 | 22.35 | 0.07 | 7.474 s | 16.9 MB |
| 500 | 591380 | 2855 | 118.39 | 0.34 | 39.576 s | 77.5 MB |

- **detector-runner** (đọc metric đã tính sẵn trong metric store) chỉ tốn phần *chạy detector*: 0.34 s cho 3 phút dữ liệu của 500 mã, dư sức chạy mỗi 60 s.
- Phần nặng là **dựng metric từ bản ghi** (việc của collector, Python thuần): 39.576 s mỗi phút dữ liệu ở 500 mã, tức ~66 % công suất một lõi — sát giới hạn; trên 500 mã cần chia collector theo nguồn hoặc tính trong Spark.
- Chưa đo độ trễ Kafka -> bronze (cần stack đầy đủ trên máy không thu).

## 5. So với mục tiêu Sprint 5 ([targets-m2-m6.md](../sprint5/targets-m2-m6.md))

| Chỉ số | Mục tiêu | Đo được (eval, sơ bộ) | Đạt? |
|---|---|---|---|
| M2 recall | >= 90 % | 97.7 % | đạt |
| M2 báo giả | <= 1 / ngày biến động | 1.143 phút báo giả / giờ trên đối chứng (~27.4 / ngày) | chưa |
| M4 MTTD | <= 120 s | trung vị 60 s, p90 120 s | đạt (trung vị) |
| M5 AC@3 | >= 80 % | heuristic AC@3 100.0 % nhưng tầm thường (chỉ 3 ứng viên); AC@1 ca khó 22.2 %; agent chưa đo | chưa kết luận |
| M6 bằng chứng | 100 % | agent chưa đo (verifier đã có test) | chưa đo |
| M3 gap / D+1 | < 60 s, 100 % ngày | chưa đo trên dữ liệu thật (cần đợt thu 14 ngày + file chính thức) | chưa đo |
