# Sketch vs Exact — Sprint 8

## 1. Mục tiêu

Đánh giá trade-off giữa thời gian xử lý,
bộ nhớ và độ chính xác của KLL và HLL
so với phương pháp tính Exact.

KLL được sử dụng để ước lượng quantiles.
HLL được sử dụng để ước lượng cardinality.

## 2. Phương pháp

- Sử dụng cùng dataset 3 phút với scalability benchmark.
- Mức tải: 10, 100 và 500 mã.
- Group theo source, symbol_canonical và ingest minute.
- KLL: k = 200.
- HLL: p = 10, tương ứng 1.024 registers.
- Exact quantiles: sorted nearest-rank.
- Exact cardinality: set(sequence).
- Runtime: trung bình 3 lượt chạy không bật tracing.
- Memory: một lượt đo riêng bằng tracemalloc.
- Accuracy: absolute relative value error,
  lấy trung bình trên các windows.

Công thức relative error:

    Relative error (%) =
        |Estimated value - Exact value|
        / |Exact value| * 100

Công thức memory saving:

    Memory saving (%) =
        (Exact memory - Sketch memory)
        / Exact memory * 100

## 3. Workload

| Số mã | Events | Windows |
|---:|---:|---:|
| 10 | 33.961 | 30 |
| 100 | 235.063 | 286 |
| 500 | 1.212.417 | 1.432 |

## 4. KLL Benchmark

### 4.1. Runtime

| Số mã | Exact (s) | KLL (s) | KLL/Exact runtime |
|---:|---:|---:|---:|
| 10 | 0,01429 | 0,19943 | 13,96x |
| 100 | 0,05379 | 1,09551 | 20,37x |
| 500 | 0,26667 | 5,64264 | 21,16x |

![KLL runtime](charts/04_kll_runtime.png)

Implementation KLL hiện tại chậm hơn Exact
trên cả ba mức tải.

### 4.2. Memory

| Số mã | Exact (KiB) | KLL (KiB) | Tiết kiệm |
|---:|---:|---:|---:|
| 10 | 119,03 | 49,86 | 58,11% |
| 100 | 313,41 | 224,90 | 28,24% |
| 500 | 1.131,84 | 1.055,80 | 6,72% |

![KLL memory](charts/05_kll_memory.png)

KLL giảm traced peak memory trong cả ba workload.

Tuy nhiên, tỷ lệ tiết kiệm giảm khi số windows
và workload tăng trong thiết kế benchmark hiện tại.

### 4.3. Accuracy

Mean absolute relative error (%):

| Metric | 10 mã | 100 mã | 500 mã |
|---|---:|---:|---:|
| Price P50 | 0,000225 | 0,000153 | 0,000156 |
| Price P95 | 0,000078 | 0,000052 | 0,000055 |
| Price P99 | 0,000509 | 0,000342 | 0,000355 |
| Size P50 | 0,9138 | 0,6710 | 0,6392 |
| Size P95 | 6,3811 | 5,0388 | 5,1468 |
| Size P99 | 7,6714 | 5,5341 | 5,6955 |

![KLL accuracy](charts/06_kll_quantile_error.png)

Sai số cực đại ghi nhận trên các workload:

- Size P50: 16,67%.
- Size P95: 59,25%.
- Size P99: 52,63%.

KLL cho sai số tương đối nhỏ đối với price quantiles
trên dataset được chọn.

Đối với trade size, đặc biệt P95 và P99,
sai số lớn hơn đáng kể.

Không thể chỉ sử dụng kết quả price quantiles
để kết luận độ chính xác chung của KLL.

## 5. HLL Benchmark

### 5.1. Runtime

| Số mã | Exact (s) | HLL (s) | HLL/Exact runtime |
|---:|---:|---:|---:|
| 10 | 0,00226 | 0,04333 | 19,16x |
| 100 | 0,01121 | 0,30070 | 26,82x |
| 500 | 0,05001 | 1,59813 | 31,96x |

![HLL runtime](charts/07_hll_runtime.png)

Implementation HLL hiện tại chậm hơn Exact set
trong cả ba workload.

### 5.2. Memory

| Số mã | Exact (KiB) | HLL (KiB) | Tiết kiệm |
|---:|---:|---:|---:|
| 10 | 162,12 | 18,45 | 88,62% |
| 100 | 172,58 | 29,30 | 83,02% |
| 500 | 247,17 | 132,77 | 46,28% |

![HLL memory](charts/08_hll_memory.png)

HLL giảm traced peak memory đáng kể
trong phạm vi benchmark.

### 5.3. Accuracy

| Số mã | Mean error | Median error | Max error |
|---:|---:|---:|---:|
| 10 | 2,6265% | 1,8362% | 16,6667% |
| 100 | 2,5527% | 1,8868% | 16,6667% |
| 500 | 2,5291% | 1,8868% | 16,6667% |

![HLL accuracy](charts/09_hll_cardinality_error.png)

HLL với p = 10 có theoretical relative standard error:

    RSE ≈ 1.04 / sqrt(1024)
        ≈ 3.25%

RSE không phải giới hạn sai số tuyệt đối
và không tương đương mean absolute relative error.

## 6. Tổng hợp tại 500 mã

| Chỉ tiêu | KLL | HLL |
|---|---:|---:|
| Memory saving | 6,72% | 46,28% |
| Runtime so với Exact | 21,16x | 31,96x |
| Sketch nhanh hơn Exact | Không | Không |

Cả hai Sketch đều giảm traced peak memory,
nhưng phải đánh đổi bằng runtime cao hơn.

Implementation Python hiện tại sử dụng các phép
update và hashing riêng, trong khi Exact sử dụng
sorted và set được tối ưu trong Python.

Benchmark chưa tách riêng chi phí của từng thao tác
để xác định chính xác nguyên nhân chênh lệch runtime.

## 7. Giới hạn

- Không đo tổng RAM của toàn pipeline.
- Không tính chi phí chuẩn bị dữ liệu vào phép so sánh.
- Xử lý windows tuần tự, không đo trạng thái của
  tất cả streaming windows đồng thời.
- Synthetic windows không phải các mẫu độc lập.
- KLL relative value error khác với rank error.
- Chưa đánh giá độ nhạy theo k và p.
- Chưa benchmark distributed merge.
- Kết quả phụ thuộc vào implementation và dataset.

## 8. Đề xuất

- Đánh giá thêm rank error và signed error của KLL.
- Kiểm tra ảnh hưởng của k và p.
- Thử implementation native hoặc tối ưu hashing.
- Benchmark streaming state và distributed merge.
- Kiểm tra accuracy trên nhiều cửa sổ dữ liệu độc lập.

## 9. Kết luận

Sketch giúp giảm bộ nhớ trong phạm vi phép đo,
nhưng không đem lại lợi thế runtime với implementation
và workload hiện tại.

Việc lựa chọn Sketch cần dựa trên yêu cầu cụ thể
về memory, accuracy, streaming state và throughput.

## 10. Evidence

- [Benchmark results](sketch_vs_exact.json)
- [Input validation](evidence/sketch_input_summary.json)
- [Overhead baseline](evidence/sketch_overhead_baseline.json)
- [Benchmark script](scripts/benchmark_sketch.py)

[Quay lại báo cáo tổng hợp](sprint8_report.md)


## Bảng kết quả CSV

- [Sketch vs Exact benchmark](sketch_vs_exact.csv).

Bảng gồm sáu dòng dữ liệu tương ứng với
KLL và HLL tại ba mức tải 10, 100 và 500 symbols.

Các chỉ tiêu bao gồm runtime, memory, accuracy,
runtime ratio và runtime overhead.
