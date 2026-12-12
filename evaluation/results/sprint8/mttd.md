# MTTD Benchmark & Root Cause Analysis — Sprint 8

## 1. Mục tiêu

- Đánh giá thời gian phát hiện lỗi tại các mức tải
  10, 100 và 500 mã.
- Kiểm tra khả năng phát hiện Volume Loss,
  Duplicate Events và Clock Skew.
- Đánh giá ảnh hưởng của background alerts
  đến kết quả MTTD matching.
- Xác định nguyên nhân của các trường hợp missed detection.

## 2. Thiết kế thực nghiệm

Dữ liệu ngày 05/12/2026, UTC:

- Warmup: 11:15–12:00 (45 phút).
- Evaluation: 12:00–12:15 (15 phút).
- Fault start: 12:05.
- Tổng records gốc: 758.535.
- Warmup records: 565.244.
- Evaluation records: 193.291.
- Tổng mã thật: 20.
- Sources: Binance và Coinbase.
- Frozen detector config được giữ nguyên.

| Số mã | Mã thật | Mã synthetic | Control events | Observations |
|---:|---:|---:|---:|---:|
| 10 | 10 | 0 | 749.969 | 4.950 |
| 100 | 20 | 80 | 3.792.675 | 46.660 |
| 500 | 20 | 480 | 18.963.375 | 233.300 |

Mức 10 mã sử dụng các cặp BTC, ETH, SOL, XRP,
DOGE trên hai sources.

Mức 100 và 500 sử dụng toàn bộ 20 mã thật
và mở rộng bằng synthetic series.

Workload expansion sử dụng seed 6.

## 3. Chuẩn bị observations

Do giới hạn RAM Colab, feature extraction được
thực hiện lần lượt theo từng source-symbol series.

Observations sau đó được hợp nhất và sắp xếp
trước khi chạy toàn bộ detector suite.

Kiểm thử equivalence trên bốn series và bốn
scenarios xác nhận observations và alerts giống nhau
giữa batch extraction và per-series extraction.

### Synthetic contract normalization

Synthetic records ban đầu có hai vấn đề:

- Payload symbol không khớp symbol_native.
- transport.is_synthetic không được raw event schema
  hiện tại chấp nhận.

MTTD runner thực hiện chuẩn hóa riêng:

- Đồng bộ payload symbol với synthetic symbol.
- Loại bỏ transport.is_synthetic khỏi record
  trước khi kiểm tra contract.
- Giữ thông tin synthetic trong workload plan.
- Giữ nguyên source, sequence, timestamp, price và size.

Không thay đổi production schema hoặc frozen config.

### Baseline preparation

- 500 series.
- 18.963.375 events.
- 233.300 observations.
- 0 contract violations được ghi nhận trong
  khoảng evaluation có bật contract checking.

## 4. Fault injection

| Fault | Source | Symbol | Cửa sổ UTC | Intensity |
|---|---|---|---|---|
| FT02 Volume Loss | Binance | BTCUSDT | 12:05–12:10 | 30% |
| FT03 Duplicate Events | Binance | BTCUSDT | 12:05–12:08 | 40% |
| FT06 Clock Skew | Coinbase | BTC-USD | 12:05–12:08 | -3000 ms |

Fault injection sử dụng seed 42.

### Injection validation

| Fault | Eligible events | Thay đổi thực tế |
|---|---:|---|
| FT02 | 18.442 | Loại bỏ 5.490 events |
| FT03 | 11.316 | Thêm 4.532 duplicates |
| FT06 | 14.250 | Dịch ingest timestamp -3000 ms |

FT02 có tỷ lệ loại bỏ thực tế khoảng 29,77%.

FT03 có tỷ lệ duplicate thực tế khoảng 40,05%.

FT06 dịch toàn bộ 14.250 events đủ điều kiện
đúng -3000 ms.

Mỗi mức tải chạy một control và ba fault scenarios,
tổng cộng 12 lượt.

## 5. Phương pháp matching

### Legacy matching

Matching dựa trên asset, source và cửa sổ thời gian.

Không yêu cầu khớp đầy đủ target symbol và metric.

### Symbol-level matching

Bổ sung điều kiện alert phải khớp source
và target symbol.

### Fault-specific matching

Bổ sung metric phù hợp với fault:

- FT02: trade_count_1m hoặc trade_id_gap_missing_1m.
- FT03: trade_id_duplicate_count_1m.
- FT06: ingest_delay_p95_ms.

### Control-adjusted matching

Loại các alert có cùng identity trong control.

Alert identity gồm:

    detector
    source
    symbol
    metric
    detected_at

Phương pháp này giúp giảm việc ghi nhận nhầm
background alerts thành fault detections.

Tuy nhiên, control-adjusted matching không phải
bằng chứng nhân quả tuyệt đối và không đo global precision.

### Evaluation metrics

    MTTD = detected_at - fault_start

    Recall = detected_trials / total_fault_trials

SLA được định nghĩa là phát hiện trong 120 giây
kể từ fault start.

Matching grace sau fault end là 120 giây,
được phân biệt với SLA tính từ fault start.

## 6. Kết quả MTTD

| Số mã | FT02 | FT03 | FT06 | Control-adjusted Recall |
|---:|---:|---:|---|---:|
| 10 | 60s | 60s | MISS | 66,67% |
| 100 | 60s | 60s | MISS | 66,67% |
| 500 | 60s | 60s | MISS | 66,67% |

![MTTD](charts/10_mttd_by_fault.png)

### Tổng hợp

| Chỉ tiêu | Kết quả |
|---|---:|
| Benchmark execution | 12/12 |
| Control trials | 3 |
| Fault trials | 9 |
| Detected | 6 |
| Missed | 3 |
| Recall | 66,67% |
| Mean MTTD (detected only) | 60s |
| Median MTTD (detected only) | 60s |
| P90 MTTD (detected only) | 60s |
| P95 MTTD (detected only) | 60s |
| SLA <= 120s | 6/9 |

Các trường hợp MISS không được tính là MTTD bằng 0.

Việc hoàn thành 12/12 lượt benchmark không đồng nghĩa
với việc phát hiện thành công toàn bộ faults.


### 6.1. FT02 detection mechanism

Kiểm tra alert records tại cả ba mức tải xác nhận
FT02 được phát hiện bởi Rule Threshold Detector.

- Detector: rule_threshold.
- Metric: trade_id_gap_missing_1m.
- Rule: trade_id_gap_missing_1m > 0.
- Fault start: 12:05 UTC.
- First control-adjusted detection: 12:06 UTC.
- Metric value tại thời điểm phát hiện: 1370.
- MTTD: 60 giây.

Không ghi nhận alert trade_count_1m trên target
Binance BTCUSDT trong các FT02 scenarios.

Kết quả xác nhận FT02 được phát hiện thông qua
sequence gaps, không phải volume-based detection.

Giá trị gap metric không tương đương trực tiếp
với số events bị injector loại bỏ.

Sequence gap feature hiện tại sử dụng thông tin
toàn chuỗi, vì vậy kết quả MTTD này chưa chứng minh
khả năng causal detection trong production streaming.

Evidence:

- [FT02 detection verification](evidence/ft02_detection_verification.json)

## 7. Legacy matching issue

| Số mã | Legacy Recall | Control-adjusted Recall |
|---:|---:|---:|
| 10 | 66,67% | 66,67% |
| 100 | 100% | 66,67% |
| 500 | 100% | 66,67% |
| Tổng | 88,89% | 66,67% |

![Recall comparison](charts/11_recall_comparison.png)

Legacy matching ghi nhận FT06 được phát hiện
tại 100 và 500 mã dù không có alert phù hợp
trên target symbol BTC-USD.

Recall theo Legacy cao hơn 22,22 điểm phần trăm
trong benchmark này.

Kết quả cho thấy matching chỉ dựa trên source,
asset và thời gian có thể ghi nhận nhầm alerts
từ các symbols khác.

Không suy rộng kết quả này sang toàn bộ
benchmark Sprint 6 nếu chưa đánh giá lại.

## 8. Detector runtime

![Detector runtime](charts/12_detector_runtime.png)

Thời gian chạy detector suite trung bình
trên bốn scenarios:

| Số mã | Observations | Runtime (s) |
|---:|---:|---:|
| 10 | 4.950 | 0,262 |
| 100 | 46.660 | 0,671 |
| 500 | 233.300 | 2,079 |

Runtime chỉ bao gồm detector execution
trên observations đã được chuẩn bị.

Không bao gồm:

- Dataset loading.
- Synthetic expansion.
- Fault injection.
- Feature extraction.
- Kafka hoặc Bronze processing.

## 9. Background alerts

| Số mã | Control alerts |
|---:|---:|
| 10 | 35 |
| 100 | 515 |
| 500 | 2.575 |

![Control alerts](charts/13_control_alerts.png)

Control sử dụng dữ liệu thị trường thực
không tiêm lỗi chủ động.

Các alerts trong control có thể phản ánh
bất thường tự nhiên của dữ liệu.

Không mặc định tất cả là false positives.

## 10. Root Cause Analysis — FT06

### 10.1. Kiểm chứng fault

Fault injection đã dịch ingest timestamp
của 14.250 events đúng -3000 ms.

Feature extraction ghi nhận các giá trị
ingest delay âm sau khi tiêm lỗi.

### 10.2. Historical Bounds

Detector sử dụng:

- Historical samples: 45.
- Lower quantile: 0.01.
- Upper quantile: 0.99.
- KLL k: 200.
- Margin factor: 1.0.

Công thức tính bounds:

    spread = max(q_high - q_low,
                 abs(q_high) * 0.01,
                 1e-9)

    lower_bound = q_low - margin_factor * spread

    upper_bound = q_high + margin_factor * spread

Ngưỡng thực tế được xác minh bằng detector:

- Lower bound: -14059 ms.
- Upper bound: 29018 ms.

| Observation time | Baseline (ms) | FT06 (ms) | Inside bounds |
|---|---:|---:|---|
| 12:05 | 672 | 647 | Yes |
| 12:06 | 1335 | -1664 | Yes |
| 12:07 | 1471 | -1515 | Yes |
| 12:08 | 2654 | -341 | Yes |

![FT06 root cause](charts/14_ft06_root_cause.png)

Tất cả giá trị sau injection vẫn nằm trong
khoảng chấp nhận của Historical Bounds.

Root cause verification ghi nhận 0 alerts
từ Historical Bounds trên target metric.

### 10.3. Các yếu tố bổ sung

- Z-score không bật ingest delay metric.
- Rule detector không có rule kiểm tra delay âm.
- Historical Bounds chấp nhận khoảng giá trị quá rộng
  để phát hiện mức clock skew được tiêm trong thử nghiệm.
- Legacy matching không kiểm tra đầy đủ symbol.

### 10.4. Kết luận RCA

FT06 bị bỏ sót không phải do injector không hoạt động.

Fault đã xuất hiện trong observations,
nhưng không vượt ngưỡng của Historical Bounds
và không có detector phù hợp khác phát cảnh báo.

## 11. Giới hạn

- MTTD là offline observation-time delay,
  không phải production wall-clock latency.
- Observation có độ phân giải một phút.
- Sequence gap feature sử dụng thông tin toàn chuỗi,
  có thể tạo lợi thế offline cho FT02.
- FT02 matching chấp nhận cả volume và gap metric;
  chưa chứng minh detector volume riêng lẻ phát hiện lỗi.
- Chỉ có ba loại fault, lặp lại trên ba mức tải.
- Các lượt thử không phải chín mẫu lỗi độc lập.
- Synthetic expansion không đại diện đầy đủ
  cho thị trường có 500 mã độc lập.
- Control không được xác nhận là hoàn toàn sạch.
- Không retune detector trên tập evaluation.

## 12. Đề xuất

- Bổ sung symbol và metric vào MTTD matching.
- Kiểm tra negative ingest delay bằng rule phù hợp.
- Đánh giá lại historical margin trên tuning set riêng.
- Xây dựng causal sequence gap detection.
- Đánh giá thêm nhiều fault types và dữ liệu độc lập.
- Kiểm chứng latency trên full streaming stack.

## 13. Evidence

- [MTTD results](mttd_results.json)
- [Workload plan](evidence/workload_plan.json)
- [Injection validation](evidence/injection_validation.json)
- [Equivalence validation](evidence/equivalence_validation.json)
- [Baseline summary](evidence/baseline_summary.json)
- [Fault observations](evidence/fault_observations_summary.json)
- [FT06 root cause](evidence/ft06_root_cause.json)
- [Data conversion](evidence/mttd_conversion_summary.json)

[Quay lại báo cáo tổng hợp](sprint8_report.md)


## Phụ lục: Median và P95 theo loại lỗi

Kết quả sử dụng control-adjusted matching,
tổng hợp trên ba mức tải 10, 100 và 500 symbols.

| Fault | Detected | Recall | Median | P90 | P95 |
|---|---:|---:|---:|---:|---:|
| FT02 | 3/3 | 100% | 60s | 60s | 60s |
| FT03 | 3/3 | 100% | 60s | 60s | 60s |
| FT06 | 0/3 | 0% | N/A | N/A | N/A |
| Overall | 6/9 | 66,67% | 60s | 60s | 60s |

P90 và P95 được tính theo phương pháp nearest-rank
trên các trường hợp phát hiện thành công.

Các trường hợp miss không được gán MTTD bằng 0.
Ba mức tải sử dụng cùng fault targets nên không
được xem là các thử nghiệm độc lập hoàn toàn.

Bảng kết quả CSV:

- [Kết quả từng scenario](mttd_results.csv).
- [Thống kê theo loại lỗi](mttd_by_fault.csv).

CSV lưu đầy đủ kết quả của cả bốn phương pháp matching.
