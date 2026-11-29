# Sprint 7 — Infrastructure Stabilization

## 1. Thông tin chung

- Dự án: FinObs
- Vai trò: PL — Platform / Infrastructure
- Branch: tattu/s7-infra-stabilization
- Ngày kiểm chứng local: 29/11/2026
- Phương án triển khai chính: Docker Compose
- Môi trường: Windows, WSL2 Ubuntu, Docker Desktop

## 2. Mục tiêu

- Ổn định infrastructure phục vụ thu thập dữ liệu và thực nghiệm.
- Khắc phục các vấn đề về restart policy và Docker network.
- Hoàn thiện tích hợp Airflow với reconciliation pipeline.
- Đảm bảo báo cáo reconciliation tồn tại sau khi recreate container.
- Bổ sung automated regression tests vào CI.
- Chuẩn hóa tài liệu triển khai và vận hành.

## 3. Các vấn đề phát hiện

| Vấn đề | Ảnh hưởng |
|---|---|
| Airflow PostgreSQL thiếu restart policy | Giảm khả năng tự phục hồi |
| Alertmanager thiếu restart policy | Gián đoạn dịch vụ cảnh báo |
| Alertmanager chưa tham gia finobs-network | Prometheus không scrape được target |
| make restart chưa bao gồm toàn bộ profile | Restart không đầy đủ infrastructure |
| Airflow DAG sử dụng docker exec để truy vấn Trino | Phụ thuộc Docker CLI và Docker socket |
| Airflow image thiếu reconciliation modules và dependencies | Không đảm bảo thực thi reconciliation |
| Airflow thiếu FINOBS_METRIC_DSN | Không đảm bảo ghi metric vào PostgreSQL |
| Báo cáo chưa được ghi ra file đầy đủ | Thiếu kết quả reconciliation để kiểm tra |
| Thư mục báo cáo chưa có persistent volume | Có nguy cơ mất báo cáo khi recreate container |
| CI chưa chạy bộ reconciliation tests đầy đủ | Thiếu regression coverage |

## 4. Các thay đổi triển khai

### 4.1. Docker Compose

File: infra/docker-compose.yml

- Bổ sung restart: unless-stopped cho airflow-postgres.
- Bổ sung restart: unless-stopped cho alertmanager.
- Kết nối alertmanager vào finobs-network.
- Cung cấp FINOBS_METRIC_DSN cho Airflow.
- Tạo named volume airflow_reports.
- Mount volume vào /opt/finobs/reports.

### 4.2. Makefile

- make restart sử dụng COMPOSE_ALL.
- Bổ sung target make test-airflow.
- Chạy test trong container độc lập.
- Không kết nối network khi chạy test.
- Mount repository ở chế độ read-only.

### 4.3. Airflow Docker image

File: infra/airflow/Dockerfile

- Giữ Apache Airflow 2.10.5.
- Giữ PyIceberg 0.8.1 với PyArrow.
- Bổ sung psycopg[binary] 3.2.3.
- Bổ sung PyYAML 6.0.2.
- Đóng gói reconciliation modules và trade_count collector.
- Tạo thư mục lưu reconciliation reports.

### 4.4. Airflow reconciliation DAG

File: infra/airflow/dags/binance_reconcile_daily.py

- Thay docker exec bằng TrinoClient qua HTTP.
- Sử dụng TRINO_URL từ environment.
- Chuẩn hóa timestamp bằng to_iso8601.
- Xác định khoảng truy vấn theo ngày UTC.
- Sắp xếp stream records theo ingest_ts, kafka_partition
  và kafka_offset để phân tích thứ tự dữ liệu.
- Báo lỗi khi không có official data.
- Không bỏ qua lỗi ghi metric store.
- Giải phóng raw row lists sau khi parse.
- Ghi báo cáo JSON và Markdown theo ngày và symbol.
- Sử dụng temporary files trước khi replace từng file.

Cấu trúc báo cáo:

    /opt/finobs/reports/reconcile/
        YYYY-MM-DD/
            BTCUSDT.json
            BTCUSDT.md
            ETHUSDT.json
            ETHUSDT.md

Việc tách báo cáo theo symbol tránh ghi đè báo cáo
giữa các symbol trong cùng ngày.

### 4.5. Automated tests và CI

File: tests/test_airflow_reconcile.py

Bổ sung integration tests cho các trường hợp:

- Reconciliation thành công với fixture.
- Không có official data.
- Trino query thất bại.
- Metric store ghi dữ liệu thất bại.

File: .github/workflows/ci.yml

Bổ sung make test-airflow sau bước build Docker images
và trước bước Spark tests.

## 5. Infrastructure recovery

Trong quá trình kiểm tra, một số infrastructure services
đã dừng và streaming containers phát sinh restart.

Các dịch vụ được khôi phục gồm:

- Airflow PostgreSQL.
- Alertmanager.
- Spark Master và Spark Worker.
- Trino.
- Marquez API.
- Prometheus.

Quá trình khôi phục không chủ động xóa persistent volumes.

Sau khi khôi phục, thực hiện kiểm tra trạng thái container,
restart counters, Trino queries và Prometheus targets.

Nguyên nhân gốc của sự cố dừng container trước đó
chưa được xác định đầy đủ.

## 6. Kết quả kiểm thử

### 6.1. Regression tests

| Test module | Số test | Kết quả |
|---|---:|---|
| test_reconcile | 15 | PASS |
| test_gap_detection | 13 | PASS |
| test_reconcile_backfill | 4 | PASS |
| test_binance_official | 8 | PASS |
| test_airflow_reconcile | 4 | PASS |
| Tổng cộng | 44 | PASS |

Lần chạy regression sau khi sửa Ruff:

- Tests: 44.
- Failed: 0.
- Skipped: 0.
- Runtime: 6.556 giây.

### 6.2. Configuration validation

| Hạng mục | Kết quả local |
|---|---|
| Ruff lint | PASS |
| Docker Compose validation | PASS |
| Helm lint | PASS |
| Helm template | PASS |
| CI YAML validation | PASS |
| CI execution order | PASS |
| Git diff check | PASS |

### 6.3. Runtime validation

| Hạng mục | Kết quả |
|---|---|
| Running services | 21/21 |
| Restart policy unless-stopped | 21/21 |
| Prometheus targets UP | 8/8 |
| Airflow DAG import errors | 0 |
| Active DAG runs | 0 |
| Airflow scheduler health | Healthy |
| Airflow metadata database | Healthy |
| Report volume persistence | PASS |
| Trino HTTP connectivity | PASS |
| Metric database connectivity | PASS |

### 6.4. Restart counters

| Container | Trước | Sau |
|---|---:|---:|
| Airflow Scheduler | 0 | 0 |
| Airflow Webserver | 0 | 0 |
| Bronze Stream | 23 | 23 |
| Silver-Gold | 23 | 23 |
| Producer | 0 | 0 |

Không ghi nhận restart mới của các critical services
trong khoảng kiểm tra sau khi triển khai Airflow.

Restart count 23 của hai streaming containers là số
tích lũy từ trước, không phải số restart mới.

### 6.5. Persistence validation

Named volume:

    finobs_airflow_reports

Mount path:

    /opt/finobs/reports

File kiểm thử được tạo trước khi recreate Airflow containers:

    /opt/finobs/reports/reconcile/s7_volume_probe.txt

Scheduler và Webserver đều đọc được file sau khi recreate.

Kết quả: PASS.

## 7. Live pipeline validation

Snapshot kiểm tra khoảng 10:39 UTC ngày 29/11/2026.

| Source | Bronze | Silver | Gold |
|---|---:|---:|---:|
| Binance | 1078945 | 1076304 | 1716 |
| Coinbase | 204616 | 203169 | 1283 |
| Kraken | 44845 | 44711 | 1190 |
| VNStock | 1000 | - | - |
| Tổng | 1329406 | 1324184 | 4189 |

Ba nguồn crypto tiếp tục có dữ liệu tại Bronze, Silver và Gold.

Độ tươi Bronze crypto quan sát được khoảng 9 giây.

Các bảng được truy vấn tại những thời điểm khác nhau.
Không sử dụng chênh lệch số dòng Bronze và Silver
để kết luận tỷ lệ mất dữ liệu.

VNStock chưa xuất hiện trong Silver và Gold.
README hiện tại cũng ghi vnstock silver là phần chưa có.

## 8. Resource assessment

Snapshot local:

- RAM tổng: 11 GiB.
- RAM sử dụng: 9.5 GiB.
- RAM khả dụng: 2.0 GiB.
- Swap sử dụng: 288 MiB.

| Container | Memory utilization |
|---|---:|
| Trino | 90.03% |
| Spark Worker | 87.55% |
| Airflow Webserver | 86.51% |
| Kafka | 73.57% |
| MinIO | 72.08% |
| Silver-Gold | 70.66% |
| Bronze Stream | 65.08% |

Các số liệu là snapshot tại thời điểm kiểm tra,
không phải thống kê dài hạn.

Cần theo dõi memory pressure trước khi thực hiện
full-day reconciliation hoặc scalability experiments.

## 9. Phương án triển khai

Docker Compose được sử dụng làm phương án triển khai
chính trong đợt kiểm chứng local này.

Helm chart hiện tại mới được kiểm tra lint và render.
Chưa xác nhận triển khai toàn bộ stack trên Kubernetes.

Quyết định triển khai cuối cùng cần được thống nhất với nhóm.

## 10. Hướng dẫn kiểm thử

Từ thư mục gốc repository:

    make check
    make build
    make test-airflow

Kiểm tra infrastructure đang chạy:

    make ps
    make bronze-check

Kiểm tra Airflow:

    docker exec finobs-airflow-scheduler airflow dags list
    docker exec finobs-airflow-scheduler airflow dags list-import-errors

Kiểm tra monitoring:

    curl -fsS http://localhost:9090/-/healthy
    curl -fsS http://localhost:8080/health

## 11. Giới hạn và công việc còn lại

- Chưa kiểm chứng tự phục hồi sau Docker Desktop restart.
- Chưa xác định đầy đủ nguyên nhân gốc sự cố infrastructure.
- Chưa chạy reconciliation cả ngày trên dữ liệu thật.
- TrinoClient và reconciliation vẫn tích lũy dữ liệu trong RAM.
- Chưa benchmark reconciliation trên hàng triệu trades.
- Chưa kiểm chứng metric upsert thực tế và retry idempotency.
- Việc replace từng report file không tạo transaction chung
  giữa JSON, Markdown và metric store.
- Chưa kiểm chứng đầy đủ retry execution của Airflow scheduler.
- Cần thống nhất với DE về ngày xử lý và trạng thái partial day.
- Chưa xác nhận triển khai Kubernetes thực tế.
- Chưa xác nhận GitHub Actions cho branch này.
- Chưa kiểm chứng triển khai từ một môi trường hoàn toàn mới.
- Không kết luận hệ thống không mất dữ liệu từ các snapshot.

Tất cả Airflow DAG vẫn giữ trạng thái Paused.
Không kích hoạt full-day reconciliation trước khi đánh giá
tài nguyên và thống nhất với DE.

## 12. Kết luận

Các thay đổi infrastructure stabilization đã vượt qua
kiểm thử local và regression tests.

Docker Compose stack hoạt động với 21 services đang chạy,
8/8 Prometheus targets UP và persistent report volume
đã được kiểm chứng qua việc recreate Airflow containers.

Kết quả này là minh chứng cho phần việc PL của Sprint 7,
không thay thế nghiệm thu toàn bộ Sprint 7 của nhóm.
