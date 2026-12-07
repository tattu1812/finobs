# Thử khả năng mở rộng bằng replay — Sprint 8

## 1. Mục tiêu

Đánh giá khả năng mở rộng của replay,
feature extraction và detector pipeline
tại các mức tải 10, 100 và 500 mã.

Các chỉ tiêu đánh giá:

- Replay throughput.
- Processing time per data minute.
- Traced peak memory.
- Workload correctness.

## 2. Phương pháp thực nghiệm

- Dữ liệu: Bronze snapshot ngày 07/12/2026.
- Cửa sổ ingest: 05/12/2026, 12:00–12:03 UTC.
- 36.677 records gốc, 15 mã thật.
- Sources: Binance và Coinbase.
- Mức tải: 10, 100 và 500 mã.
- Synthetic expansion seed: 6.
- Replay vào DryRunSink, không Kafka.
- Replay chạy tốc độ tối đa.
- Namespace: replay.
- Mỗi mức tải thực hiện 3 lượt benchmark.
- Detector sử dụng frozen config.

Processing time per data minute được tính bằng:

    (Feature extraction time + Detector time)
    / Number of data minutes

Ngân sách tham chiếu là 60 giây/phút dữ liệu,
tương ứng chu kỳ detector-runner.

## 3. Workload validation

| Số mã | Mã thật | Mã synthetic | Events | Source mismatches | Duplicate event IDs |
|---:|---:|---:|---:|---:|---:|
| 10 | 10 | 0 | 33.961 | 0 | 0 |
| 100 | 15 | 85 | 235.063 | 0 | 0 |
| 500 | 15 | 485 | 1.212.417 | 0 | 0 |

Kết quả xác nhận synthetic event_id nhất quán
với source, symbol_native và sequence.

Kiểm tra này không tương đương với việc
toàn bộ synthetic records vượt qua data contract.

## 4. Kết quả thực nghiệm

| Số mã | Events | Replay events/s | RAM replay (MB) | Observations | Xử lý/phút dữ liệu (s) | RAM feature + detector (MB) |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 33.961 | 11.470 | 1,0 | 240 | 0,6827 | 6,8 |
| 100 | 235.063 | 11.656,33 | 7,3 | 2.365 | 4,3143 | 31,4 |
| 500 | 1.212.417 | 11.528 | 38,0 | 11.830 | 21,8913 | 153,0 |

Các giá trị thời gian và throughput là trung bình
của ba lượt chạy.

## 5. Replay throughput

![Replay throughput](charts/01_replay_throughput.png)

Throughput trung bình duy trì khoảng
11.470–11.656 events/s trong ba mức tải.

Workload 10 mã có biến động thời gian lớn hơn
so với workload 100 và 500 mã.

Biểu đồ thể hiện mean và sample standard deviation
từ ba lượt benchmark.

Kết quả chỉ phản ánh replay vào DryRunSink,
không đại diện cho Kafka throughput.

## 6. Processing time

![Processing time](charts/02_processing_time.png)

| Số mã | Processing s/data minute | Tỷ lệ ngân sách 60s |
|---:|---:|---:|
| 10 | 0,6827 | 1,14% |
| 100 | 4,3143 | 7,19% |
| 500 | 21,8913 | 36,49% |

Tại mức tải 500 mã:

- Feature extraction: trung bình 65,5833 giây.
- Detector execution: trung bình 0,09 giây.
- Processing: 21,8913 giây/phút dữ liệu.

Feature extraction chiếm khoảng 99,86%
thời gian feature extraction và detector.

Đây là bottleneck chính trong phạm vi xử lý được đo.

## 7. Memory

![Peak memory](charts/03_peak_memory.png)

Traced peak memory tăng theo workload.

Tại mức 500 mã:

- Replay peak memory: 38 MB.
- Feature + detector peak memory: 153 MB.

Các giá trị được đo bằng tracemalloc,
không phải tổng resident memory của tiến trình.

## 8. Nhận xét

Pipeline xử lý workload offline 500 mã
trong ngân sách thời gian của một phút dữ liệu.

Replay throughput trung bình tương đối ổn định
khi tăng workload trong phạm vi thực nghiệm.

Feature extraction là thành phần cần ưu tiên tối ưu
trong các Sprint tiếp theo.

## 9. Giới hạn

- DryRunSink không đại diện cho Kafka throughput.
- Chưa đo latency Kafka -> Bronze -> Alert.
- Memory không bao gồm toàn bộ chi phí load,
  synthetic expansion và các allocation ngoài
  phạm vi tracing tương ứng.
- Không thực hiện contract validation đầy đủ
  trong scalability benchmark.
- 485/500 mã tại mức tải lớn nhất là synthetic.
- Cửa sổ dữ liệu được lựa chọn có chủ đích,
  không phải mẫu ngẫu nhiên đại diện toàn snapshot.
- Không so sánh speedup trực tiếp với Sprint 6
  do khác dữ liệu và môi trường thực nghiệm.
- Ba lượt chạy chưa đủ để đánh giá mọi biến động
  của môi trường Colab.

## 10. Evidence

- [Summary JSON](scalability.json)
- [Workload validation](evidence/workload_validation.json)
- [Run 1](evidence/scalability_run1.json)
- [Run 2](evidence/scalability_run2.json)
- [Run 3](evidence/scalability_run3.json)
- [Data selection](evidence/benchmark_selection.json)
- [Data conversion](evidence/benchmark_conversion_summary.json)

[Quay lại báo cáo tổng hợp](sprint8_report.md)
