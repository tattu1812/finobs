# Experimental Reproducibility — Sprint 8

## 1. Repository

- Branch: tattu/s8-scalability.
- Original benchmark base commit:

      838479798c5eebc6f07ea259c506877f15fe83b2

Scalability chính thức sử dụng base commit trên
cộng với replay fix patch bổ sung.

Patch:

    evidence/finobs_s8_replay_fix.patch

Patch SHA256:

    7dd5472253c12a733cf838b30eeb1a7197fefb707f1849e088e28a9d8dffe822

Không áp dụng patch lần nữa nếu repository
đã tích hợp bản sửa.

Frozen detector config SHA256:

    d753950f42a48eba1ba24dcd0ffc81c2cd19e5f642b50724383513d4e577bcd3

## 2. Environment

Thông tin thu thập từ Colab runtime hiện tại:

- OS: Linux x86_64.
- CPU: Intel Xeon @ 2.20 GHz.
- Logical CPUs: 2.
- RAM: 12 GiB.
- Swap: 0 B.
- Python: 3.11.17.
- Environment manager: uv.
- Ruff: 0.9.10.

Chi tiết dependencies và hardware được lưu tại
[evidence/environment.json](evidence/environment.json).

Colab từng reset trong quá trình thực nghiệm.

Không khẳng định toàn bộ các lượt benchmark
được chạy trên cùng một cấu hình phần cứng.

## 3. Dataset provenance

### Bronze snapshot

Archive:

    bronze_snapshot_20261207.tgz

SHA256:

    918ef36a46eab182fd7f9b98912ccddacef36cad594e43c79506950da221c3a8

Iceberg snapshot ID:

    194418672198530857

Active data files: 52.634.

Total records: 123.535.902.

### Dataset 3 phút

Filename:

    real_trades.jsonl.gz

SHA256:

    a5ed818cbfc4788ff43a0de30169cee08609460eaa849b6c98ec4d8728776884

### Dataset 60 phút

Filename:

    real_trades_60min.jsonl.gz

SHA256:

    4a4c46f19356b4f55b853562359b361a2a80539ae41d222d4e342368eb956e47

Hai dataset đã được sao lưu và xác minh SHA256
sau khi khôi phục runtime.

Raw datasets và baseline caches không được
commit vào repository.

## 4. Chuẩn bị môi trường

Các scripts gốc sử dụng đường dẫn cố định:

    /content/finobs
    /content/finobs-venv
    /content/finobs-data
    /content/drive/MyDrive

Sử dụng Colab CPU runtime.

Repository cần chứa implementation sau replay fix
và các scripts bàn giao trong evaluation/results/sprint8/scripts.

Benchmark cũ sử dụng base commit tại mục 1.
Scalability chính thức sử dụng base commit cộng patch.
Sketch và MTTD giữ nguyên kết quả ban đầu.

Cài môi trường:

```bash
cd /content/finobs

uv python install 3.11.17

uv venv --python 3.11.17 /content/finobs-venv

uv pip install \
  --python /content/finobs-venv/bin/python \
  -r requirements-ingest.txt \
  -r requirements-test.txt \
  -r requirements-eval.txt \
  ruff==0.9.10 pyarrow fastavro

uv pip check --python /content/finobs-venv/bin/python
```

Kiểm tra frozen config:

```bash
sha256sum config/detectors.yaml
```

Hash phải khớp với giá trị tại mục 1.

Copy scripts thực nghiệm vào /content:

```bash
cp evaluation/results/sprint8/scripts/*.py /content/

export PYTHONPATH=/content/finobs:/content

PY=/content/finobs-venv/bin/python
```

Việc copy này cần thiết vì một số scripts import
mttd_series và kiểm tra hash tại /content.

Các lệnh shell sử dụng biến PY và PYTHONPATH
cần được thực hiện trong cùng shell session,
hoặc khai báo lại các biến ở mỗi Colab shell cell.

## 5. Chuẩn bị dữ liệu

Khôi phục hai dataset đã backup vào:

    /content/finobs-data/benchmark/real_trades.jsonl.gz
    /content/finobs-data/mttd/real_trades_60min.jsonl.gz

Kiểm tra SHA256:

```bash
sha256sum \
  /content/finobs-data/benchmark/real_trades.jsonl.gz \
  /content/finobs-data/mttd/real_trades_60min.jsonl.gz
```

Đối chiếu với SHA256 tại mục 3.

Các selection và conversion summaries được lưu tại:

- evidence/benchmark_selection.json
- evidence/benchmark_conversion_summary.json
- evidence/mttd_selection.json
- evidence/mttd_conversion_summary.json

Dataset đã chuẩn bị là đầu vào chính
để tái lập các benchmark.

## 6. Scalability

```bash
for OUT in run1 run2 run3
do
  "$PY" -u -m infra.replay.scalability \
    --input /content/finobs-data/benchmark/real_trades.jsonl.gz \
    --start 2026-12-05T12:00:00Z \
    --minutes 3 \
    --symbols 10,100,500 \
    --out "/content/finobs-data/results/sprint8_reproduced/$OUT"
done
```

Mỗi lượt tạo scalability.json và scalability.md.

Implementation scalability hiện tại vẫn sử dụng
tiêu đề báo cáo Sprint 6.

Báo cáo Sprint 8 được tổng hợp riêng từ kết quả JSON.

### Tổng hợp kết quả

Đối với mỗi mức tải, lấy kết quả của ba lượt chạy
và tính các thống kê:

- Mean.
- Sample standard deviation.
- Minimum.
- Maximum.
- Coefficient of variation.

Công thức:

    CV (%) = sample standard deviation / mean * 100

Các kết quả chính thức được lưu tại:

- evidence/scalability_run1.json
- evidence/scalability_run2.json
- evidence/scalability_run3.json
- scalability.json

Script tổng hợp độc lập:

    python evaluation/results/sprint8/scripts/summarize_scalability.py --out /tmp/scalability_reproduced.json

Kiểm tra kết quả:

    cmp /tmp/scalability_reproduced.json evaluation/results/sprint8/scalability.json

Đã xác minh JSON tái tạo giống từng byte
với JSON chính thức.

Để tổng hợp ba lượt benchmark mới:

    NEW=/content/finobs-data/results/sprint8_reproduced
    "$PY" evaluation/results/sprint8/scripts/summarize_scalability.py --runs "$NEW/run1/scalability.json" "$NEW/run2/scalability.json" "$NEW/run3/scalability.json" --out "$NEW/scalability_summary.json"

Không ghi đè evidence chính thức khi chạy lại benchmark.

## 7. Sketch vs Exact

```bash
"$PY" -u /content/benchmark_sketch.py
```

Benchmark sử dụng cùng dataset với Scalability.

Kết quả chính thức:

    sketch_vs_exact.json

Script thực hiện benchmark KLL và HLL,
đo runtime, traced peak memory và relative error.

## 8. MTTD

### Workload preparation

```bash
"$PY" -u /content/mttd_workload.py
"$PY" -u /content/check_synthetic_fix.py
"$PY" -u /content/test_mttd_series.py
"$PY" -u /content/test_mttd_injection.py
"$PY" -u /content/test_mttd_equivalence.py
```

### Baseline và fault observations

```bash
"$PY" -u /content/prepare_mttd_baseline.py
"$PY" -u /content/prepare_mttd_faults.py
```

Baseline preparation có thể mất khoảng một giờ
trên Colab CPU.

Script sử dụng cache theo từng source-symbol series.

Cache cần tương thích với dataset, workload plan,
implementation và contract schema.

### Benchmark và RCA

```bash
"$PY" -u /content/run_mttd_s8.py
"$PY" -u /content/verify_ft06_root_cause.py
```

Kết quả chính thức:

    mttd_results.json

Các kết quả kiểm chứng được lưu trong evidence/.

## 9. Visualization

Script sử dụng matplotlib và numpy.

Để tái tạo biểu đồ từ kết quả chính thức,
khôi phục các JSON theo cấu trúc script yêu cầu:

```bash
cd /content/finobs

REPORT=evaluation/results/sprint8
OUT=/content/finobs-data/results/sprint8

mkdir -p "$OUT/mttd/evaluation"

cp "$REPORT/scalability.json" \
   "$OUT/scalability_summary.json"

cp "$REPORT/sketch_vs_exact.json" \
   "$OUT/sketch_vs_exact.json"

cp "$REPORT/mttd_results.json" \
   "$OUT/mttd/evaluation/mttd_results.json"

cp "$REPORT/evidence/ft06_root_cause.json" \
   "$OUT/mttd/ft06_root_cause.json"

MPLBACKEND=Agg "$PY" /content/generate_s8_charts.py
```

Các lệnh trên dùng để tái tạo biểu đồ chính thức
từ evidence đã lưu.

Không sử dụng bước copy này để ghi đè kết quả
của một lượt benchmark mới cần được giữ lại.

Kết quả được xuất tại:

    /content/finobs-data/results/sprint8/charts/

Tổng cộng 14 biểu đồ PNG.

### Tái tạo ba biểu đồ Scalability chính thức

    RECHECK=/content/finobs-data/results/sprint8_recheck
    mkdir -p "$RECHECK"
    cp "$REPORT/scalability.json" "$RECHECK/scalability_summary.json"
    MPLBACKEND=Agg "$PY" /content/generate_scalability_recheck_charts.py

Ba biểu đồ Scalability chính thức sau recheck
được tạo bằng generate_scalability_recheck_charts.py.

Script generate_s8_charts.py là script ban đầu.
Kiểu trình bày ba biểu đồ Scalability có thể khác
phiên bản chính thức sau recheck.

## 10. Danh sách scripts bàn giao

| Script | Chức năng |
|---|---|
| benchmark_sketch.py | Benchmark KLL và HLL |
| check_synthetic_fix.py | Kiểm chứng contract normalization |
| extract_mttd.py | Trích xuất Parquet cho MTTD |
| convert_mttd.py | Chuyển Parquet thành Raw Event JSONL |
| mttd_workload.py | Xây dựng workload plan |
| mttd_series.py | Materialize từng source-symbol series |
| test_mttd_series.py | Kiểm tra synthetic series |
| test_mttd_injection.py | Kiểm chứng fault injection |
| test_mttd_equivalence.py | So sánh batch và per-series |
| prepare_mttd_baseline.py | Chuẩn bị baseline observations |
| prepare_mttd_faults.py | Chuẩn bị fault observations |
| run_mttd_s8.py | Chạy MTTD benchmark |
| verify_ft06_root_cause.py | Kiểm chứng nguyên nhân FT06 |
| generate_s8_charts.py | Tạo biểu đồ ban đầu |
| compare_s8_workload.py | Kiểm tra workload và sketch input hashes |
| summarize_scalability.py | Tổng hợp ba raw scalability runs |
| generate_scalability_recheck_charts.py | Tạo ba biểu đồ Scalability mới |
| export_results_csv.py | Xuất bốn bảng CSV |

## 11. Scripts chưa được khôi phục

Các scripts phụ trợ sau không còn trong runtime
và bản backup đã kiểm kê:

- build_active_index.py
- inspect_manifest.py
- convert_bronze.py
- validate_workload.py
- prepare_sketch_data.py
- sketch_overhead_baseline.py

Kết quả JSON và dataset đầu vào tương ứng vẫn còn.

Do đó, khả năng tái lập toàn bộ quy trình
từ archive gốc chưa hoàn chỉnh.

Các scripts extract_mttd.py và convert_mttd.py
vẫn được giữ lại cùng selection metadata.

## 12. Phạm vi reproducibility

Scripts được lưu dưới dạng bản thực nghiệm gốc,
không refactor thành CLI portable sau benchmark.

Các lệnh trong tài liệu mô tả quy trình chạy lại
từ dataset đã chuẩn bị.

Chưa thực hiện một lượt tái lập độc lập toàn bộ
pipeline từ đầu sau khi đóng gói báo cáo.

Kết quả timing có thể thay đổi theo môi trường.
Không yêu cầu runtime hoặc throughput giống hệt
các giá trị đã ghi nhận.

## 13. Evidence

- [Original environment](evidence/environment.json)
- [Recheck environment](evidence/environment_recheck.json)
- [Replay fix patch](evidence/finobs_s8_replay_fix.patch)
- [Recheck unit tests](evidence/s8_recheck_tests.log)
- [Workload before](evidence/workload_before.json)
- [Workload after](evidence/workload_after.json)
- [Workload comparison](evidence/workload_comparison.json)
- [Performance comparison](evidence/scalability_comparison.json)
- [Original scalability results](evidence/scalability_before_recheck/)
- [Benchmark selection](evidence/benchmark_selection.json)
- [Benchmark conversion](evidence/benchmark_conversion_summary.json)
- [MTTD selection](evidence/mttd_selection.json)
- [MTTD conversion](evidence/mttd_conversion_summary.json)
- [Experimental scripts](scripts/)

[Quay lại báo cáo tổng hợp](sprint8_report.md)

## 14. Post-benchmark lint cleanup

Script `mttd_series.py` trong sản phẩm bàn giao
được loại bỏ unused import `copy` để đáp ứng Ruff F401.

Thay đổi không ảnh hưởng đến logic thực nghiệm
hoặc kết quả benchmark đã ghi nhận.

SHA256 của script bàn giao khác bản thực nghiệm gốc.

Baseline cache cũ có thể không vượt qua kiểm tra
cache signature khi sử dụng script đã chỉnh sửa.

Khi tái lập với script bàn giao, cần sử dụng cache mới
hoặc sử dụng đúng script gốc tương ứng với cache cũ.


## 15. Export CSV tables

Các bảng CSV có thể được tạo lại trực tiếp từ
ba benchmark JSON đã bàn giao, không cần chạy lại
benchmark hoặc tải raw datasets.

Từ repository root:

    python evaluation/results/sprint8/scripts/export_results_csv.py

Expected outputs:

- scalability.csv: 3 rows.
- sketch_vs_exact.csv: 6 rows.
- mttd_results.csv: 12 rows.
- mttd_by_fault.csv: 3 rows.

P90 và P95 sử dụng phương pháp nearest-rank,
chỉ tính trên các trường hợp phát hiện thành công.

Giá trị MTTD của các trường hợp miss được để trống
trong CSV, tương ứng với null trong JSON.

Việc chuẩn hóa thư mục và xuất CSV không thay đổi
benchmark implementation, frozen detector configuration
hoặc số liệu thực nghiệm gốc.


## 16. Post-fix benchmark recheck

Replay fix bổ sung xử lý payload symbol consistency,
Kraken native symbol format và synthetic symbol count
khi nhiều source sử dụng chung native symbol.

### Verification

- Full unit tests: 273.
- Passed: 262.
- Skipped: 11.
- Failed: 0.
- Production schema: unchanged.
- Frozen detector configuration: unchanged.
- Workload event counts: unchanged.
- Sketch input hashes: unchanged.
- Payload symbol mismatches after fix: 0.
- Scalability summary reproduction: byte-identical.

Scalability được chạy lại ba lần tuần tự
trên Colab CPU với cùng dataset 3 phút.

Kết quả mới là kết quả Scalability chính thức.
Kết quả cũ được lưu trong:

    evidence/scalability_before_recheck/

Sketch vs Exact được giữ nguyên do input equivalence.
MTTD sử dụng materialization riêng nên không phụ thuộc
vào phần synthetic expansion được sửa lần này.

### Remaining limitations

- transport.is_synthetic chưa được production schema
  hỗ trợ; marker được giữ theo yêu cầu replay hiện tại.
- Không thay đổi schema hoặc detector config.
- Chưa có controlled A/B benchmark để cô lập
  ảnh hưởng hiệu năng của patch.
- Scalability là offline benchmark, không đo
  toàn bộ Kafka-to-alert latency.
- Chưa tái lập độc lập toàn bộ quy trình từ Bronze
  archive do thiếu một số scripts chuẩn bị dữ liệu.
- Các scripts thực nghiệm sử dụng đường dẫn Colab
  được giữ lại để bảo toàn quy trình gốc.
