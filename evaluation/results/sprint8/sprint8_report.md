# Sprint 8 — Scalability & Performance Evaluation

## 1. Mục tiêu

- Đánh giá khả năng mở rộng của replay và detector pipeline
  tại các mức tải 10, 100 và 500 mã.
- So sánh thời gian xử lý, bộ nhớ và độ chính xác
  giữa Sketch và Exact.
- Đánh giá MTTD khi tăng quy mô workload.
- Kiểm chứng tính nhất quán của synthetic records.
- Phân tích các hạn chế của detector và phương pháp
  đánh giá hiện tại.

## 2. Kết quả tổng quan

| Hạng mục | Kết quả |
|---|---|
| Replay correctness | 0 source mismatches, 0 payload symbol mismatches |
| Regression tests | 262 passed, 11 skipped |
| Scalability benchmark | 3 mức tải, mỗi mức 3 lượt chạy |
| Replay throughput tại 500 mã | 8.433,67 events/s |
| Processing tại 500 mã | 29,9643 s/phút dữ liệu |
| KLL memory saving tại 500 mã | 6,72% |
| HLL memory saving tại 500 mã | 46,28% |
| HLL mean relative error tại 500 mã | 2,53% |
| MTTD control workload tại 500 mã | 18.963.375 events |
| MTTD benchmark execution | 12/12 lượt hoàn thành |
| Control-adjusted Recall | 66,67% (6/9) |
| Legacy Recall | 88,89% (8/9) |
| MTTD trên các lỗi phát hiện được | 60 giây |
| FT06 root cause | Đã xác minh |

## 3. Thay đổi implementation

Commit `8384797` sửa lỗi không nhất quán giữa source
và event_id trong synthetic replay.

Regression test kiểm tra event_id được tạo đúng theo:

    source:symbol_native:sequence

Kết quả kiểm thử sau khi sửa:

Bản sửa bổ sung xử lý:

- Payload symbol không nhất quán với symbol_native.
- Định dạng native symbol của Kraken.
- Số lượng synthetic symbols khi nhiều source
  dùng chung native symbol.

Kết quả kiểm thử sau bản sửa bổ sung:

- Full test suite: 273 tests.
- Passed: 262.
- Skipped: 11.
- Failed: 0.
- Ruff: PASS.
- Git diff check: PASS.

Production schema và frozen detector config
không thay đổi.

Bản sửa replay chưa giải quyết toàn bộ vấn đề
contract validation của synthetic records.
Cụ thể, transport.is_synthetic chưa được
production schema hỗ trợ.

MTTD runner sử dụng bước chuẩn hóa riêng để bảo đảm
payload symbol và transport metadata phù hợp với contract,
không thay đổi production schema hoặc frozen detector config.

## 4. Dữ liệu thực nghiệm

Nguồn dữ liệu là Bronze Iceberg snapshot:

- Archive: bronze_snapshot_20261207.tgz.
- Snapshot ID: 194418672198530857.
- Tổng số active data files: 52.634.
- Tổng số records: 123.535.902.
- Sources: Binance và Coinbase.

### Scalability và Sketch

- Ngày: 05/12/2026.
- Cửa sổ ingest: 12:00–12:03 UTC.
- Records gốc: 36.677.
- Mã thật: 15.

### MTTD

- Ngày: 05/12/2026.
- Cửa sổ ingest: 11:15–12:15 UTC.
- Records gốc: 758.535.
- Mã thật: 20.
- Warmup: 45 phút.
- Evaluation: 15 phút.

Các mức tải lớn được tạo bằng synthetic expansion,
không phải 100 hoặc 500 mã thị trường độc lập.

## 5. Môi trường thực nghiệm

Thông tin ghi nhận từ Colab runtime hiện tại:

- CPU: Intel Xeon @ 2.20 GHz.
- Logical CPUs: 2.
- RAM: 12 GiB.
- Swap: 0 B.
- Python: 3.11.17.
- Environment manager: uv.

Colab từng reset trong quá trình thực nghiệm.
Không khẳng định tất cả lượt benchmark được thực hiện
trên cùng một cấu hình phần cứng.

Scalability được chạy lại ba lượt sau bản sửa bổ sung.
Thông tin môi trường được ghi nhận trước benchmark mới:

- [Environment recheck](evidence/environment_recheck.json).

Kết quả trước sửa được giữ lại để đối chiếu:

- [Original scalability summary](evidence/scalability_before_recheck/scalability.json).
- [Performance comparison](evidence/scalability_comparison.json).

Sketch vs Exact được giữ nguyên vì số lượng nhóm
và sketch input hashes trước/sau sửa giống nhau.
MTTD sử dụng materialization riêng, không phụ thuộc
vào phần synthetic expansion được sửa lần này.

## 6. Phát hiện chính

### 6.1. Scalability

Ở mức 500 mã, thời gian dựng metric và chạy detector
trung bình là 29,96 giây/phút dữ liệu,
tương đương 49,94% ngân sách 60 giây.

Replay throughput trung bình đạt
8.433,67 events/s tại 500 mã.

Kết quả sau sửa thấp hơn benchmark trước sửa,
nhưng chưa đủ bằng chứng để xác định mức chênh lệch
do patch hay do biến động tài nguyên Colab.

Feature extraction chiếm trên 99% thời gian xử lý
feature và detector tại mức tải này.

![Processing time](charts/02_processing_time.png)

### 6.2. Sketch vs Exact

KLL và HLL giảm traced peak memory trong benchmark,
nhưng implementation Python hiện tại chậm hơn Exact.

KLL có sai số nhỏ đối với price quantiles,
nhưng sai số lớn hơn đáng kể đối với trade size quantiles.

HLL có mean absolute relative error khoảng 2,53–2,63%.

### 6.3. MTTD

FT02 và FT03 được phát hiện sau 60 giây
ở cả ba mức tải.

FT02 được phát hiện thông qua sequence gap rule
(trade_id_gap_missing_1m > 0), không ghi nhận
phát hiện trực tiếp bằng trade_count_1m.

FT03 được phát hiện thông qua duplicate count rule.

Kết quả FT02 được xác minh bằng cách đối chiếu
fault alerts với control alerts.

FT06 không được phát hiện theo phương pháp
control-adjusted matching.

Legacy matching ghi nhận nhầm hai trường hợp FT06,
làm Recall tăng từ 66,67% lên 88,89%.

![Recall comparison](charts/11_recall_comparison.png)

### 6.4. Root Cause Analysis

Historical Bounds sử dụng khoảng chấp nhận
từ -14059 ms đến 29018 ms.

Các giá trị ingest delay sau khi tiêm FT06
vẫn nằm trong khoảng này.

Frozen configuration không bật Z-score cho ingest delay
và không có rule riêng kiểm tra negative ingest delay.

## 7. Giới hạn thực nghiệm

- Replay sử dụng DryRunSink, không chạy Kafka.
- Chưa đo latency end-to-end Kafka -> Bronze -> Alert.
- Memory đo bằng tracemalloc, không phải tổng RSS.
- Phần lớn workload tại 500 mã là synthetic.
- MTTD được đánh giá offline trên observation timestamps.
- Sequence gap feature sử dụng thông tin toàn chuỗi.
- Chỉ đánh giá ba loại fault trên ba mức tải.
- Detector config được giữ nguyên, không retune.
- Colab từng reset trong quá trình thực nghiệm.
- Chưa có controlled A/B benchmark để cô lập
  ảnh hưởng hiệu năng của bản sửa replay.
- Synthetic marker chưa được production schema hỗ trợ.
- Scalability không thực hiện đầy đủ contract validation.
- Một số scripts chuẩn bị dữ liệu ban đầu không còn.

## 8. Đề xuất cải tiến

- Tối ưu feature extraction.
- Đánh giá implementation Sketch native.
- Bổ sung symbol và metric vào MTTD matching.
- Bổ sung kiểm tra negative ingest delay.
- Đánh giá lại historical margin trên tuning set riêng.
- Xây dựng causal sequence gap detection.
- Kiểm chứng hiệu năng trên full streaming stack.

## 9. Báo cáo chi tiết

- [Scalability Benchmark](scalability.md)
- [Sketch vs Exact](sketch_vs_exact.md)
- [MTTD Benchmark và Root Cause Analysis](mttd.md)
- [Reproducibility](reproducibility.md)
- [Charts](charts/)
- [Evidence](evidence/)
- [Experimental scripts](scripts/)

## 10. Kết luận

Sprint 8 hoàn thành các thực nghiệm scalability,
Sketch vs Exact và MTTD trong phạm vi offline benchmark.

Kết quả cho thấy pipeline xử lý workload 500 mã
trong ngân sách thời gian của một phút dữ liệu
ở phạm vi đo feature extraction và detector.

Thực nghiệm đồng thời xác định được các hạn chế
về hiệu năng Sketch, khả năng phát hiện clock skew
và độ chính xác của Legacy MTTD matching.

Các kết quả là cơ sở cho những cải tiến tiếp theo,
không phải bằng chứng rằng toàn bộ production pipeline
đã đáp ứng yêu cầu real-time.


## Phụ lục: Bảng kết quả chuẩn hóa

Sản phẩm Sprint 8 được lưu trong
`evaluation/results/sprint8/` theo yêu cầu phân công.

- [Scalability CSV](scalability.csv).
- [Sketch vs Exact CSV](sketch_vs_exact.csv).
- [MTTD scenarios CSV](mttd_results.csv).
- [MTTD by fault CSV](mttd_by_fault.csv).

### Median và P95 MTTD

| Fault | Recall | Median | P95 |
|---|---:|---:|---:|
| FT02 | 100% | 60s | 60s |
| FT03 | 100% | 60s | 60s |
| FT06 | 0% | N/A | N/A |
| Overall | 66,67% | 60s | 60s |

Kết quả sử dụng control-adjusted matching.
Percentile chỉ tính trên các trường hợp detected.

Các bảng CSV được sinh trực tiếp từ JSON gốc,
không thay đổi kết quả thực nghiệm.
