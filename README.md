# FinObs

**FinObs** giám sát chất lượng dữ liệu tài chính theo thời gian thực. Hệ thống thu giao dịch từ Binance, Coinbase, Kraken và dữ liệu VN30 qua vnstock. Pipeline kiểm tra data contract, theo dõi chất lượng, phát hiện bất thường liên sàn và xếp hạng nguyên nhân theo lineage.

> Nhánh bàn giao Sprint 9 gồm detector C1, đối soát Binance D+1, benchmark, RCA và API chỉ đọc. Các [PR RCA/API](https://github.com/tattu1812/finobs/pull/34), [thí nghiệm](https://github.com/tattu1812/finobs/pull/36) và [bàn giao](https://github.com/tattu1812/finobs/pull/37) ghi lại các thay đổi Sprint 8–9. Bằng chứng trên capture hiện còn sơ bộ.

---

## Mục lục

- [Kiến trúc](#kiến-trúc)
- [Trạng thái dự án](#trạng-thái-dự-án)
- [Cấu trúc thư mục](#cấu-trúc-thư-mục)
- [Cài đặt](#cài-đặt)
- [Khởi chạy hạ tầng](#khởi-chạy-hạ-tầng)
- [Sử dụng](#sử-dụng)
- [Quy ước dữ liệu](#quy-ước-dữ-liệu)
- [Kiểm thử và CI](#kiểm-thử-và-ci)
- [Quy trình đóng góp](#quy-trình-đóng-góp)
- [Tài liệu](#tài-liệu)
- [Tái lập Sprint 8–9](#tái-lập-sprint-89)
- [Hướng nâng cấp](#hướng-nâng-cấp)

---

## Kiến trúc

```mermaid
flowchart LR
    subgraph Sources
        B[Binance WS]
        C[Coinbase WS]
        KR[Kraken WS]
        VN[vnstock / VCI<br/>phiên HOSE]
        BP[Binance Public Data<br/>file D+1]
    end
    B & C & KR & VN --> P[producer<br/>kiểm contract]
    P -->|raw.&lt;nguồn&gt;.trade| K[Kafka]
    P -->|vi phạm| DLQ[raw.dlq]
    K --> S[bronze-stream<br/>Spark]
    S --> BR[(bronze.trades_raw)]
    BR --> SG[silver-gold<br/>Spark]
    SG --> SV[(silver.trades)] --> GD[(gold.ohlcv_1m<br/>gold.cross_exchange_spread)]
    BP --> AF[Airflow<br/>binance_official_daily]
    AF -->|SHA-256 khớp| BO[(bronze.binance_official_trades)]
    GD & BO --> T[Trino]
    P --> RAW[(file raw)] --> MC[metrics-collector] --> MS[(metric store<br/>PostgreSQL)]
    T --> MC
    MS --> DR[detector-runner] --> AL[(alerts)]
    AL --> A[RCA theo lineage và ReAct agent]
    RP[Replay tổng hợp] --> API[FastAPI chỉ đọc]
    P & S & SG & AF -. OpenLineage .-> MQ[Marquez] --> A
    P & S & SG -. metric .-> PR[Prometheus] --> AM[Alertmanager<br/>Telegram]
    INJ[Injector<br/>bench.*] -. tiêm lỗi .-> P
```

## Trạng thái dự án

**Cập nhật ngày 15/12/2026.** [Thực nghiệm C1–C3 và kịch bản demo](docs/integration/real-data/research-results.md) có kết quả trên snapshot thật, tách riêng các ca tiêm lỗi. [Mở Streamlit](http://127.0.0.1:8502/?view=c2) sau khi [khởi động môi trường bốn nguồn](docs/integration/real-data/four-markets.md).

| Mảng | Đã triển khai | Còn cần hoàn thiện hoặc kiểm chứng |
|---|---|---|
| Thu và xử lý dữ liệu | Kafka → Spark → Iceberg Bronze/Silver/Gold cho ba sàn crypto. VN30 qua vnstock đi đến Bronze. | Silver/Gold cho vnstock và data contract cho Silver/Gold. |
| C1 và giám sát | So chéo giá, phân loại sự kiện thị trường, điểm tin cậy theo nguồn, cảnh báo, SLO burn rate và Grafana. | Kiểm chứng C1 từ Gold/Trino trên stack live và đánh giá NFR-03 qua nhiều ngày biến động. |
| C2 và đối soát | Kiểm tra khoảng hở trade ID, Airflow nạp tệp Binance D+1 có SHA-256, báo cáo đối soát và backfill. | Đã đối soát [10 ngày BTCUSDT](docs/integration/real-data/c2.md). Cần mở rộng sang các mã khác và đo M3 trực tiếp. |
| RCA và API | Heuristic theo lineage, biến thể lấy cảm hứng từ BARO/RCD, hybrid, ReAct agent và API chỉ đọc từ snapshot. | Đã có [8 ca với Groq](docs/integration/real-data/c3.md). Cần chấm đúng 9 ca khó của bộ cũ và đo thời gian từ sự cố tự nhiên tới chẩn đoán. |
| Vận hành | Docker Compose theo profile, OpenLineage/Marquez, Prometheus, Alertmanager, replay và CI. Helm đã có chart một phần. | Đo Kafka → Bronze, xác minh khôi phục kho Iceberg và kiểm chứng thu liên tục 14 ngày. |

### Kết quả hiện có

| Phạm vi | Kết quả |
|---|---|
| Capture ngắn, tiêm lỗi · Sprint 6 | FinObs-Bench có 132 kịch bản. Tập eval phát hiện **43/44 sự cố (97,7%)**, MTTD trung vị **60 giây**. Có báo giả ở **4/14 đối chứng**. |
| Capture ngắn · Sprint 8 | Heuristic AC@1 **81,8%** trên toàn bộ 44 sự cố và **22,2%** trên 9 ca khó. Z-score và C1 đều có 0 cảnh báo trong 7 giờ đối chứng cộng dồn, nên mức giảm tương đối chưa xác định. |
| Fixture · Sprint 8 | D+1 bắt **4/4** ca mất giao dịch và **4/4** ca sai giá. Hybrid đứng đầu đúng **44/44** kịch bản tổng hợp. Replay 500 mã đạt khoảng **19.427 sự kiện/giây** qua DryRunSink. |
| Chưa đo | Agent LLM thật (`not_run`), RCA mới trên đúng các ca khó từ capture, và các chỉ số vận hành cần 14 ngày dữ liệu. |

Kết quả chi tiết và cách tái lập nằm trong [báo cáo Sprint 6](docs/sprint6/results.md), [bảng Sprint 8](docs/sprint8/results.md) và [điều kiện nghiệm thu còn thiếu](docs/sprint9/pending-validation.md).

## Cấu trúc thư mục

```text
finobs/
├── api/                  # FastAPI chỉ đọc và replay demo
├── dashboards/           # Dashboard Grafana cho C1 và độ đầy đủ
├── agent/tools/          # 5 tool cho agent, schema JSON, client Marquez, backend metric store, dữ liệu giả
├── config/symbols.json   # Danh sách mã theo từng nguồn
├── docs/                 # Báo cáo sprint, quy ước, hướng dẫn hạ tầng, ghi chú paper, báo cáo LaTeX
├── evaluation/           # Fault taxonomy, scenario YAML (v1, v2), validator, handoff Sprint 2
├── infra/
│   ├── docker-compose.yml
│   ├── app/              # Image finobs-app: producer, metrics-collector, pipeline-exporter
│   ├── spark/            # Image finobs-spark: Spark + connector Kafka + Iceberg
│   ├── airflow/          # Image finobs-airflow (pyiceberg) và dags/
│   ├── configs/          # Marquez, Prometheus (+ alert), Alertmanager, Grafana, Spark, Trino
│   └── helm/finobs/      # Helm chart phác thảo
├── observability/        # Metric catalog, collector, SLO lịch giao dịch, các phương pháp RCA, SQL metric store
├── platform/
│   ├── contracts/        # JSON Schema cho raw event + validate.py
│   ├── ingest/           # Adapter từng sàn, producer Kafka, clock_check, analyze
│   ├── streaming/        # Spark: Kafka -> bronze, bronze -> silver -> gold, exporter pipeline health
│   ├── batch/            # Nạp file chính thức Binance, bảo trì Iceberg
│   └── lineage.py        # Phát OpenLineage về Marquez
├── reports/              # Bảng đo và biểu đồ do `make analyze` sinh ra
├── tests/                # Unit test và fixture
├── Makefile
└── requirements-*.txt    # ingest, runtime (image), test, observability, eval
```

`platform/dbt/` là thư mục dành cho phần chuyển đổi dbt.

## Cài đặt

### Yêu cầu

- Git, GNU Make
- Docker Engine hoặc Docker Desktop, kèm Docker Compose. Chạy toàn bộ stack nên cấp cho Docker ít nhất 8 GB RAM
  (riêng FinObs dùng khoảng 4,5–5 GB khi cả Airflow đang nạp file).
- Python 3.11 trở lên (để chạy test và công cụ trên máy)
- Helm 3 (chỉ khi làm việc với Helm chart)

Trên Windows nên dùng **WSL2 Ubuntu** và bật Docker Desktop WSL integration.

```bash
git --version && docker --version && docker compose version && make --version && python3 --version
docker info   # Docker daemon phải đang chạy
```

### Các bước

```bash
git clone https://github.com/tattu1812/finobs.git
cd finobs

cp .env.example .env      # rồi đổi toàn bộ mật khẩu
make venv                 # tạo .venv, cài requirements-ingest.txt + requirements-test.txt
```

### Biến môi trường (`.env`)

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `COMPOSE_PROJECT_NAME` | `finobs` | Tên project Docker Compose |
| `KAFKA_PORT` | `9092` | Cổng Kafka cho client trên máy host |
| `MINIO_API_PORT` / `MINIO_CONSOLE_PORT` | `9000` / `9001` | API và giao diện MinIO |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | `finobs` / `change_me_before_use` | Tài khoản MinIO, dùng chung cho Iceberg, Trino, Spark, Airflow |
| `SPARK_UI_PORT` | `8082` | Spark Master UI |
| `SPARK_WORKER_CORES` / `SPARK_WORKER_MEMORY` | `2` / `2G` | Tài nguyên Spark worker |
| `BRONZE_TRIGGER_SECONDS` | `60` | Chu kỳ micro-batch Kafka → bronze (60 s để ít file nhỏ) |
| `PRODUCER_SOURCES` | `binance,coinbase,kraken,vnstock` | Nguồn producer chạy (vnstock chỉ poll trong phiên HOSE) |
| `SILVER_TRIGGER_SECONDS` | `60` | Chu kỳ micro-batch bronze → silver → gold |
| `ALERTMANAGER_PORT` | `9093` | Giao diện Alertmanager |
| `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` | trống | Có thì Alertmanager gửi cảnh báo vào Telegram; trống thì chỉ ghi nhận |
| `AIRFLOW_PORT` | `8080` | Airflow Web UI |
| `AIRFLOW_DB_PASSWORD` | `change_me_before_use` | Mật khẩu PostgreSQL của Airflow |
| `AIRFLOW_ADMIN_PASSWORD` | `change_me_before_use` | Mật khẩu tài khoản `admin` Airflow (tạo tự động). **Bắt buộc** |
| `MARQUEZ_DB_PASSWORD` | `change_me` | Mật khẩu PostgreSQL của Marquez |
| `METRICS_DB_PORT` | `5435` | Cổng metric store trên máy host |
| `METRICS_DB_PASSWORD` | `change_me_before_use` | Mật khẩu metric store (user `finobs`). **Bắt buộc** |
| `GRAFANA_ADMIN_PASSWORD` | `change-me-for-local-development` | Mật khẩu `admin` của Grafana. **Bắt buộc** |

Thiếu biến bắt buộc thì `make check` báo lỗi. Không commit `.env` hay mật khẩu thật lên GitHub. Khi `.env.example`
có biến mới, nhớ chép biến đó sang `.env` của bạn.

## Khởi chạy hạ tầng

```bash
make check     # kiểm tra cấu hình Docker Compose
make up        # build 3 image (lần đầu vài phút), chạy lõi + profile ops
make up-core   # chỉ phần lõi (máy ít RAM): thu, bronze/silver/gold, metric, alert
make timesync  # chỉ trên Docker Desktop: đồng bộ giờ máy ảo bằng NTP
make ps        # xem trạng thái container
```

| Profile | Service | Khi nào cần |
|---|---|---|
| (lõi, luôn chạy) | Kafka, MinIO, Iceberg REST, Trino, Spark, `producer`, `bronze-stream`, `silver-gold`, metric store, collector, Prometheus, Alertmanager | Luôn luôn: đây là phần thu 24/7 |
| `ops` | Airflow, Marquez, Grafana, `pipeline-exporter` | Nạp file chính thức hằng ngày, lineage, dashboard |
| `timesync` | `timesync` (ntpd, quyền `SYS_TIME`) | Docker Desktop trên Windows/macOS: đồng hồ máy ảo trôi. **Không** dùng trên máy chủ Linux |

Không có bước làm tay: bucket `finobs-warehouse`, các topic Kafka, bảng Iceberg và tài khoản admin Airflow đều được
tạo tự động. Các container `*-init` dừng với `Exited (0)` là bình thường.

### Dịch vụ và cổng

| Dịch vụ | Địa chỉ trên máy host | Ghi chú |
|---|---|---|
| Kafka | `localhost:9092` | Trong mạng Docker: `kafka:29092`. Topic `raw.binance.trade`, `raw.coinbase.trade`, `raw.dlq` |
| MinIO API / Console | <http://localhost:9000> / <http://localhost:9001> | Đăng nhập bằng `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Spark Master | `spark://localhost:7077`, UI <http://localhost:8082> | Ứng dụng `finobs-bronze-trades` chạy thường trực |
| Iceberg REST Catalog | <http://localhost:8181> | Catalog lưu trong SQLite (volume `iceberg_catalog_data`) |
| Trino | <http://localhost:8081> | Catalog `iceberg` |
| Airflow | <http://localhost:8080> | `admin` / `AIRFLOW_ADMIN_PASSWORD`; DAG `binance_official_daily` |
| Marquez API | <http://localhost:5000> | Chưa có Web UI |
| Metric store (PostgreSQL) | `localhost:5435` | DB `finobs_metrics`, user `finobs`, bảng `metric_observations` |
| Prometheus | <http://localhost:9090> | Thu metric Spark, producer, Airflow; alert trong `infra/configs/prometheus/rules/` |
| Alertmanager | <http://localhost:9093> | Gửi alert vào Telegram nếu đặt `TELEGRAM_*` |
| Grafana | <http://localhost:3000> | `admin` / `GRAFANA_ADMIN_PASSWORD`; thư mục *FinObs* có 2 dashboard |

Dịch vụ nội bộ không mở cổng: `producer` (metric `producer:8000`), `bronze-stream` và `silver-gold` (metric `:9108`),
`metrics-collector`, `pipeline-exporter` (`:8001`).

### Kiểm tra nhanh

```bash
make bronze-check        # giá live trên bronze.trades_raw: số dòng và độ trễ theo nguồn
make gold-check          # gold có tính đúng không: đếm lại từ silver, mismatched_minutes phải = 0
make official-check      # file chính thức đã nạp: số trade, dãy ID theo ngày và mã
docker logs finobs-producer --tail 5
docker exec finobs-metrics-postgres psql -U finobs -d finobs_metrics \
  -c "SELECT metric_name, status, count(*) FROM metric_observations GROUP BY 1, 2"
```

### Dừng và dữ liệu

`make stop` dừng container; `make down` xóa container nhưng **giữ volume** (Kafka, MinIO, catalog Iceberg, các
PostgreSQL, file raw, checkpoint Spark, Prometheus, Grafana). Không dùng `docker compose down -v` nếu cần giữ dữ liệu.

Cấu hình hiện tại chỉ dành cho môi trường phát triển và demo, chưa phải production.

## Sử dụng

### Pipeline

| Thành phần | Mã nguồn | Ghi chú |
|---|---|---|
| Producer | [platform/ingest/produce.py](platform/ingest/produce.py) | WebSocket → kiểm contract → Kafka (khóa = mã sàn); ghi thêm file raw cho collector |
| Bronze stream | [platform/streaming/bronze_trades.py](platform/streaming/bronze_trades.py) | Kafka → `iceberg.bronze.trades_raw`, phân vùng theo `source, days(event_ts)`, chỉ ghi thêm |
| Silver + gold | [platform/streaming/silver_gold.py](platform/streaming/silver_gold.py) | Bronze → silver (MERGE khử trùng) → gold (tính lại phút bị ảnh hưởng); `--mode rebuild` cùng code |
| File chính thức | [platform/batch/binance_official.py](platform/batch/binance_official.py) | Tải + kiểm SHA-256 + nạp; idempotent theo `(file_date, symbol)` |
| Bảo trì Iceberg | [platform/batch/iceberg_maintenance.py](platform/batch/iceberg_maintenance.py) | DAG `iceberg_maintenance` 04:30 UTC: optimize, expire_snapshots 7 ngày, xóa file mồ côi |
| DAG | [infra/airflow/dags/binance_official_daily.py](infra/airflow/dags/binance_official_daily.py) | 03:30 UTC hằng ngày nạp file ngày hôm trước |

```bash
make load-official DATE=2026-11-24       # nạp tay một ngày (backfill)
make reprocess FROM=2026-11-27           # tính lại silver/gold từ bronze (bỏ FROM/TO = toàn bộ)
make completeness-check DATE=2026-11-27  # stream có đủ không: gold Binance so với file chính thức (C2)
make bench                               # chạy injector trên mọi scenario, kết quả vào bench/
```

### Đánh giá trên dữ liệu thật (Sprint 6)

Chạy trên máy **không** thu dữ liệu (quy tắc vàng): đóng gói ngày thật rồi đánh giá offline.

```bash
make export-day DATE=2026-11-25          # volume raw_data -> data/real/2026-11-25 (+ manifest, SHA-256)
make bench-s6 SPLIT=all                  # 132 kịch bản -> reports/sprint6/bench_all.{json,csv}
make tune-s6                             # chọn tham số trên tập tuning, đóng băng config/detectors.yaml
make bench-s6 SPLIT=eval                 # số liệu báo cáo (tập eval, tham số đã đóng băng)
make rca-s6                              # AC@1, AC@3, Avg@5 và so sánh ranker
python agent/run_agent.py --live --use-live-llm --start ... --end ...   # agent trên hệ thống thật
```

### Thu file để đo đạc (Sprint 1)

```bash
make record MINUTES=60              # chạy clock-check trước, rồi thu Binance + Coinbase ra file
make record SOURCES=vnstock         # chỉ chạy được trong giờ giao dịch HOSE
make analyze                        # sinh bảng đo và biểu đồ vào reports/
```

Trước khi thu phải đồng bộ giờ hệ thống: `clock_check` sẽ chặn nếu đồng hồ lệch quá 250 ms.

### Kiểm tra contract và scenario

```bash
make validate-contracts             # validate data/raw (nếu chưa có thì dùng fixtures) + các ca lỗi cố ý
make validate-scenarios             # scenario v2, scenario v1 cũ, ca lỗi cố ý, unit test
```

### Observability và agent

```bash
python observability/collectors/run_loop.py --raw data/raw --once --dry-run    # xem trước metric, không cần DB
make lineage                                            # đồ thị lineage kèm alert (Marquez giả)
make lineage MARQUEZ_URL=http://localhost:5000          # dùng Marquez thật
```

Xem [observability/collectors/README.md](observability/collectors/README.md) và [agent/tools/README.md](agent/tools/README.md).

### Tất cả lệnh Make

| Lệnh | Công dụng |
|---|---|
| `make help` | Liệt kê các lệnh |
| `make check` / `build` / `up` / `ps` / `logs` / `stop` / `restart` / `down` | Quản lý Docker Compose |
| `make up-core` / `timesync` | Chỉ phần lõi; đồng bộ giờ Docker Desktop |
| `make bronze-check` / `official-check` / `gold-check` / `completeness-check` | Kiểm tra nhanh qua Trino |
| `make reprocess FROM= TO=` | Tính lại silver/gold từ bronze |
| `make bench` | Chạy injector trên các scenario |
| `make load-official DATE=...` | Nạp file chính thức Binance của một ngày |
| `make reconcile DATE=...` | Đối soát D+1 stream vs file chính thức Binance (`SYMBOLS`, `FROM`, `TO`, `FIXTURE_DIR`) |
| `make replay IN=... SPEED=...` | Phát lại dữ liệu lịch sử vào namespace `replay.*` (khô/JSONL, không chạm dữ liệu thật) |
| `make venv` | Tạo `.venv` và cài dependency cho ingest + test |
| `make clock-check` / `record` / `analyze` | Đo đồng hồ, thu file, sinh bảng đo (Sprint 1) |
| `make validate-contracts` / `validate-scenarios` | Validate data contract và scenario |
| `make test` | Mọi unit test (`test-platform`, `test-observability`, `test-agent`, `test-reconcile`, `test-sprint4`) |
| `make test-spark` | Logic silver/gold trên Spark local (trong image `finobs-spark`) |
| `make lineage` | In đồ thị lineage |

> **Lưu ý:** script trong `platform/` phải chạy bằng đường dẫn file (`python platform/ingest/record.py`), không dùng
> `python -m platform...`, vì tên `platform` trùng với một module chuẩn của Python. Riêng package `agent` thì chạy
> bằng `python -m agent...` từ gốc repo.

## Quy ước dữ liệu

Mọi thành phần đọc dữ liệu raw đều phải tuân theo các quy ước sau:

- **Khử trùng theo `event_id`.** Bỏ các bản ghi có `transport.is_snapshot = true` khi tính chỉ số realtime.
- **Giá và khối lượng là string** trong raw. Parse bằng `Decimal` / `DECIMAL(38,18)`, không dùng `float`.
- **Thời gian** dùng UTC, ISO 8601, độ chính xác mili giây, hậu tố `Z`.
- **Mã chuẩn hóa** có dạng `BASE-QUOTE`. `BTC-USDT` (Binance) và `BTC-USD` (Coinbase) là hai cặp khác nhau.
- **Watermark riêng cho từng nguồn:** Binance 0–200 ms, Coinbase 500 ms, vnstock khoảng 10 s.
- **Sửa schema** thì phải tăng `SCHEMA_VERSION` trong cùng PR, theo SemVer
  (xem [platform/contracts/README.md](platform/contracts/README.md)).
- **Bronze bị khóa** trong đợt thu 14 ngày: sửa producer, adapter sàn, contract, job bronze hay danh sách mã phải qua
  review riêng và nhãn `bronze-change-approved` (xem [docs/conventions/bronze-freeze.md](docs/conventions/bronze-freeze.md)).
- **Mã chuẩn:** `symbol_canonical` giữ đúng cặp (BTC-USDT ≠ BTC-USD); `symbol_std` (BTC/USD) coi USDT, USDC như USD để so liên sàn.
- **Tên dataset trong lineage** trùng tên topic Kafka / bảng Iceberg
  (xem [docs/conventions/lineage-naming.md](docs/conventions/lineage-naming.md)).
- **Đồng hồ:** độ trễ ingest chỉ đúng khi đồng hồ máy chạy producer lệch dưới 250 ms. Xem panel lệch đồng hồ trên
  Grafana và alert `ClockSkew` trước khi tin số đo độ trễ.

## Kiểm thử và CI

GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)) chạy khi push vào `main` hoặc mở/cập nhật PR nhắm vào `main` và các nhánh `s9/`:

1. `ruff check .`
2. `make validate-contracts` trên fixtures
3. `make validate-scenarios` (v2, v1, ca lỗi, unit test)
4. Các bộ kiểm thử từ ingestion, observability, RCA đến API và báo cáo Sprint 8
5. Kiểm tra cấu hình Docker Compose, build các image và kiểm thử tích hợp Airflow/Spark
6. `helm lint` và `helm template` cho `infra/helm/finobs`

Chạy lại ở máy local trước khi mở PR:

```bash
.venv/bin/pip install ruff==0.9.10
.venv/bin/ruff check .
make validate-contracts validate-scenarios test
make check
helm lint infra/helm/finobs        # nếu có sửa Helm chart
```

## Quy trình đóng góp

- Nhánh `main` được bảo vệ: PR cần **ít nhất 1 approve** và **CI xanh** mới được merge.
- Tạo nhánh riêng cho mỗi việc, không push thẳng lên `main`.
- Commit message nên theo dạng `type(scope): mô tả`, ví dụ `feat(ingest): ...`, `docs(s1): ...`.
- Không commit `.env`, `data/`, `.venv/` hay file `__pycache__`.
- Thêm biến môi trường mới thì cập nhật cả `.env.example` và bảng biến môi trường trong README.

## Tài liệu

| Mục đích | Tài liệu |
|---|---|
| Bàn giao và trình bày | [Checklist Sprint 9](docs/sprint9/checklist.md), [PDF IEEE](docs/report/finobs-final-report.pdf), [slide cuối kỳ](docs/slides/finobs-final-presentation.pptx), [kịch bản demo](docs/sprint9/demo-script.md) |
| Kết quả và nghiệm thu | [Kết quả Sprint 8](docs/sprint8/results.md), [định nghĩa metric RCA](docs/sprint8/metrics.md), [ma trận FR/NFR](docs/sprint9/requirements-status.md), [các phép đo còn thiếu](docs/sprint9/pending-validation.md) |
| Thu và kiểm tra capture | [Bàn giao kiểm tra capture](docs/sprint6/capture-validation-handoff.md), [replay](docs/replay.md), [đối soát D+1](docs/sprint4/reconciliation.md) |
| Vận hành hạ tầng | [Runbook](docs/infrastructure-runbook.md), [Airflow và Marquez](docs/airflow-marquez.md), [giám sát](docs/monitoring.md), [backup và restore](docs/backup-restore.md), [Helm](infra/helm/finobs/README.md) |
| Quy ước và phát triển | [Data contract](platform/contracts/README.md), [khóa Bronze](docs/conventions/bronze-freeze.md), [đặt tên lineage](docs/conventions/lineage-naming.md), [scenario](evaluation/scenarios/README.md) |
| Lịch sử | [Changelog](CHANGELOG.md), [Sprint 1](docs/sprint1/summary.md), [Sprint 2](docs/sprint2/summary.md), [Sprint 3](docs/sprint3/summary.md), [Sprint 4](docs/sprint4/team-interfaces.md), [Sprint 5](docs/sprint5/baseline-detectors.md), [Sprint 6](docs/sprint6/summary.md), [Sprint 7](docs/sprint7/c1-diagnostics.md) |

Tên tài liệu hướng dẫn, báo cáo và bộ slide dùng tiếng Anh với các từ nối bằng dấu gạch ngang. Tài liệu theo sprint nằm trong thư mục `docs/sprintN/`. Giữ tên `README.md` cho trang hướng dẫn của từng thư mục.

## Tái lập Sprint 8–9

| Mục đích | Lệnh |
|---|---|
| Dựng stack | Sao chép `.env.example` thành `.env`, điền các biến bắt buộc, sau đó chạy `make up` |
| Chạy kiểm thử và lint | `make test`, `make validate-contracts`, `ruff check .` |
| Sinh lại bảng RQ và scalability | `make sprint8-results` |
| Khởi động API replay để quay | `make demo`, rồi mở [Swagger UI](http://127.0.0.1:8090/docs) |
| Khởi động API bằng Compose | `make api` |

Xem [kịch bản quay](docs/sprint9/demo-script.md), [ma trận FR/NFR](docs/sprint9/requirements-status.md) và [điều kiện để đo tiếp](docs/sprint9/pending-validation.md).


## Hướng nâng cấp

1. **Tái lập trên dữ liệu thật.** Thử khôi phục snapshot Bronze vào kho Iceberg riêng, xác minh metadata và thời gian bao phủ, rồi xuất vài cửa sổ theo gói ngày để chạy lại benchmark. Tiếp theo thu đủ 14 ngày và ghép file Binance D+1 theo đúng ngày và mã. Báo tỷ lệ ngày đủ dữ liệu và tỷ lệ đối soát thành công.
2. **Giảm cảnh báo sai theo sự cố.** Gộp cảnh báo liên tiếp thành một sự cố theo nguồn và tài sản. Chọn cửa sổ gộp trên tập tuning, đóng băng rồi chấm trên các ngày biến động để đo số báo giả/ngày, recall và MTTD. Đối chiếu đồng thời mục tiêu vận hành và NFR-03.
3. **Đo RCA trên nhiều tầng lineage.** Bổ sung metric và ca tiêm lỗi tại Kafka, Bronze, Silver và Gold. Đánh giá AC@1, AC@3 và Avg@5 trên tập ứng viên nhiều tầng, gồm cả ca bỏ sót. Chỉ chạy LLM thật khi có cấu hình provider và ghi được chi phí cùng bằng chứng.
4. **Nối API vào dữ liệu live.** Thêm backend chỉ đọc cho incident, trust và SLO. Kiểm tra phân trang, độ tươi và quyền truy cập. Đo p95 từ Kafka đến Bronze và tài nguyên từng thành phần trước khi quyết định chia collector theo nguồn.
