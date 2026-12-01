# Sprint 6 - Historical Replay

## 1. Mục tiêu

- Phát lại dữ liệu giao dịch lịch sử từ Binance và Coinbase.
- Xử lý dữ liệu lớn với bộ nhớ giới hạn.
- Hỗ trợ replay nhiều ngày bằng một câu lệnh.
- Cách ly replay khỏi pipeline production.
- Cung cấp dữ liệu phục vụ thí nghiệm C1 cho OB và EV.

## 2. Thành phần triển khai

| File | Chức năng |
|---|---|
| infra/replay/replayer.py | Streaming Binance loader, tương thích S5 |
| infra/replay/historical.py | Streaming replay và multi-source merge |
| tools/replay/download_binance.py | Tải dữ liệu Binance và kiểm SHA-256 |
| tools/replay/run_volatile_days.py | Điều phối replay nhiều ngày |
| tests/test_historical_replay.py | Kiểm thử streaming replay |
| tests/test_volatile_replay.py | Kiểm thử orchestrator |
| Makefile | Target replay-volatile |

## 3. Kiến trúc

Binance ZIP/CSV + Coinbase JSONL/GZIP
-> Streaming Loader
-> Chronological Merge
-> Replay Sink
-> Metrics và Summary

Sử dụng iterator và heapq.merge để tránh nạp toàn bộ
dữ liệu lịch sử vào bộ nhớ.

## 4. Dữ liệu thực nghiệm

- Nguồn: Binance Public Data.
- Symbol: BTCUSDT.
- Ngày: 2026-11-26 (UTC).
- Số giao dịch: 4.169.777.
- Biên độ giá: 2,8497%.
- Khối lượng: 16.482,40562 BTC.
- SHA-256: đã xác minh.

Ngày này được sử dụng làm smoke test và benchmark.
Chưa xác nhận là ngày biến động theo tiêu chí C1.

## 5. Hướng dẫn sử dụng

### Tải dữ liệu

    python3 tools/replay/download_binance.py \
      --dates 2026-11-26 \
      --symbols BTCUSDT

### Replay Binance

    make replay-volatile PY=python3 \
      DATES=2026-11-26 \
      SYMBOLS=BTCUSDT \
      SPEED=max \
      BINANCE_ONLY=1

### Replay nhiều ngày, hai nguồn

    make replay-volatile PY=python3 \
      DATES=DATE1,DATE2,DATE3 \
      SYMBOLS=BTCUSDT \
      SPEED=max

Thay DATE1, DATE2, DATE3 bằng ngày đã xác minh.

Dữ liệu Coinbase cần được đặt trong:

    data/historical/coinbase/YYYY-MM-DD/

Mỗi file đầu vào phải được sắp xếp theo event_key.

### Xuất dữ liệu cho OB và EV

Thêm WRITE_EVENTS=1 vào lệnh make để xuất JSONL.
Cần kiểm tra dung lượng ổ đĩa trước khi thực hiện.

## 6. Kết quả benchmark

| Metric | 100.000 events | 4.169.777 events |
|---|---:|---:|
| Wall time | 0,77s | 27,77s |
| Peak RSS | 17,42 MiB | 17,38 MiB |
| Swap | 0 | 0 |

Dữ liệu tăng khoảng 41,7 lần nhưng bộ nhớ gần như
không đổi trong hai lần đo.

Replay thông qua orchestrator có xác minh checksum:

- Events: 4.169.777.
- Replay elapsed: 29,5287 giây.
- Throughput: 141.210,78 events/s.

### Replay file raw của producer (thu thật)

File raw của producer (`data/raw/<nguồn>/<ngày>/*.jsonl.gz` hoặc gói `data/real/<ngày>/` của
`platform/batch/export_day.py`) nằm theo **thứ tự đến**, không theo `event_time`: Coinbase gửi trade
theo lô (mới nhất trước) và gửi lại trade cũ khi kết nối lại. Đưa thẳng vào `merge_sources` sẽ dừng với
`Input is not sorted`. Dùng `reorder` (bộ đệm sắp lại, mặc định 60 s; `--max-delay-s`):

```python
from infra.replay.historical import iter_raw_file, reorder, merge_sources, replay_stream
stats = {}
replay_stream(merge_sources(reorder(iter_raw_file("data/real/2026-11-25/coinbase.jsonl.gz"), 60, stats)))
# stats = {"reordered_in": ..., "late_dropped": ..., "max_late_s": ...}
```

`run_volatile_days.py` tự áp `reorder` cho file raw Coinbase và Kraken (`--kraken-dir`, tuỳ chọn) và ghi
`reorder`, `late_dropped_total` vào `metrics.json`. Ngày 25/11: bỏ 0,17 % Binance, 0,81 % Coinbase, 0 % Kraken.

## 7. An toàn và giới hạn

- Replay không ghi vào Kafka production.
- Namespace mặc định: replay_s6.
- Từ chối production namespace.
- Kiểm tra checksum Binance trước khi replay.
- Từ chối luồng dữ liệu không đúng thứ tự.
- Metadata transport và ingest_time của Binance
  historical được tái dựng, không phải metadata WS thật.
- Benchmark sử dụng DryRunSink, không đại diện cho
  throughput end-to-end hoặc detection latency.
- Chưa xác minh đầy đủ JSON Schema trên toàn bộ dữ liệu.
- Chưa xử lý external sort cho raw file sai thứ tự.

## 8. Trạng thái nghiệm thu

Đã xác nhận:

- Streaming replay trên dữ liệu Binance thực tế.
- Replay toàn bộ dữ liệu một ngày.
- Kiểm tra SHA-256.
- Tự động hóa bằng Makefile.
- Multi-source merge trên fixture.

Còn thiếu:

- Dữ liệu lịch sử Coinbase thực tế.
- Ba ngày biến động đạt tiêu chí của EV.
- Replay ba ngày thực tế từ cả hai sàn.
- Tích hợp và xác nhận thí nghiệm C1.

Trạng thái: implementation available, acceptance pending.
