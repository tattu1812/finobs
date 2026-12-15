# Nguồn dữ liệu của từng trang

Kiểm tra ngày 2026-12-14 với API live `http://127.0.0.1:18090` (stack finobs-it, `/health` →
`mode=live`, `backend=metric_store ok, 1054 alerts`). Hợp đồng API đối chiếu:
`finobs-real-data/docs/integration/dashboard-api-contract.md` (worktree của Agent backend). Cả 13 endpoint của
hợp đồng đều trả HTTP 200 và đúng schema (xem trang **System & Settings → Endpoint availability**).

## Nhãn dữ liệu

| Nhãn | Ý nghĩa |
|---|---|
| **LIVE** | Đọc lúc này từ API đang chạy (`mode=live` trong payload). |
| **STALE** | Kết nối được nhưng bản ghi mới nhất cũ hơn `FINOBS_STALE_AFTER_S` (chỉ xét khi cửa sổ kết thúc gần hiện tại). |
| **DISCONNECTED** | API hoặc backend của nó không trả lời (mạng, timeout, 5xx). Không hiện dữ liệu thay thế. |
| **HISTORICAL** | Báo cáo đã lưu hoặc bằng chứng đã kiểm chứng của một lần chạy trước (E2E-2, pilot) — không phải trạng thái hiện tại. |
| **SYNTHETIC** | Synthetic replay tất định (`api/replay.py`), dùng cho demo offline. |
| **SIMULATED** | Thành phần được giả lập khi kiểm thử (vd. LLM giả trong E2E-2). Chỉ xuất hiện như trạng thái của bước kiểm thử trong evidence. |
| **UNAVAILABLE** | Mode/backend không cung cấp chức năng này (có ghi lý do). |

## Chế độ LIVE — chức năng đã dùng dữ liệu thật qua API

| Trang | Khối | Endpoint | Ghi chú |
|---|---|---|---|
| Overview | System status | `GET /pipeline/health` (Prometheus `up`) | 7/9 target up; `airflow`, `producer` DOWN là đúng thiết kế finobs-it (producer sàn thật bị tắt). |
| Overview | Incidents, Recent incidents | `GET /incidents`, `GET /incidents/{id}` | API chỉ nhìn 180 phút gần nhất → hiện đang trống; dashboard ghi rõ "empty ≠ healthy". |
| Overview | Open alerts, Alert timeline, Critical issues, DQ alerts | `GET /alerts?start&end` | Cửa sổ E2E-2 (13/12 14:50–16:50 UTC): 584 alert. |
| Overview | Source trust, Source comparison | `GET /sources/trust`, `GET /alerts` | Trust trống ở live (ngoài 180 phút) → "No C1 score", không coi là 0. |
| Overview | Data freshness | `GET /metrics?metric=last_live_trade_age_seconds` | |
| Overview | Throughput (Bronze) | `GET /layers/stats` (Trino) | Số dòng theo `event_ts` / độ dài cửa sổ. |
| Overview | SLO compliance | `GET /slo` | Chỉ có target → "Not measured / CONFIG ONLY". |
| Pipeline | Trạng thái từng thành phần | `/pipeline/health`, `/layers/stats`, `/metrics`, `/incidents`, `/health` | Topology là kiến trúc tĩnh; trạng thái chỉ lấy từ phép đo. |
| Pipeline | Process gauges, Scrape targets | `GET /pipeline/health` | |
| Pipeline | Iceberg table freshness | `GET /metrics?metric=table_freshness_seconds` | Dòng `no_data` được ghi rõ, không vẽ như 0. |
| Pipeline | Layer reconciliation | `GET /layers/stats` | 36 dòng trong cửa sổ E2E-2. |
| Data Quality | Chuỗi metric, status breakdown, so sánh nguồn | `GET /metrics?metric=…&source=…&symbol=…` | 19 metric / 7 pillar trong cửa sổ E2E-2; ngưỡng rule đọc từ `config/detectors.yaml`. |
| Data Quality | Alert overlay | `GET /alerts?metric=…` | |
| Incident Explorer | Danh sách, chi tiết, RCA candidates | `GET /incidents`, `GET /incidents/{id}?k=` | Hiện trống ở live (lookback 180 phút). |
| Incident Explorer | Alert history | `GET /alerts` với bộ lọc severity/status/detector/source/symbol | Có Export CSV. |
| Root Cause Analysis | Ranked candidates, rank theo phương pháp, evidence | `GET /incidents/{id}?k=1..50` | Lineage vẽ từ `observability/rca/live_rca.STATIC_JOBS` (tĩnh, có nhãn STATIC TOPOLOGY). |
| Source Trust | Trust hiện tại | `GET /sources/trust` | |
| Source Trust | Trust trend | `GET /historical?metric=source_trust_score&pilot=…&scenario=…` | Nhãn HISTORICAL (báo cáo pilot), backend `report`. |
| Source Trust | C1 alerts | `GET /alerts?detector=cross_source_c1` | |
| Market Data | Nến, volume, so sánh nguồn | `GET /ohlcv?symbol_std=…` (Trino, Gold `ohlcv_1m`) | 430 nến cho mọi cặp trong cửa sổ E2E-2. Độ lệch bps so với median giữa các sàn do dashboard tính (cần ≥ 2 nguồn, không quy đổi USDT↔USD). |
| SLO & Reliability | Danh sách SLO | `GET /slo` + `observability/slo/slos.yaml` | Target là cấu hình; cột "actual" = Not measured. |
| SLO & Reliability | SLI observations | `GET /metrics?metric=<metric của SLI>` | Bằng chứng thô, không phải compliance. |
| Experiments | Real-data pilot | `GET /pilots`, `GET /historical/scenarios` | Đã có 1 pilot: `pilot-20261205T1100Z-laptop-dir-20261212` (504 754 bản ghi, reconciliation PASS, audit PASS). |
| System & Settings | Connection, endpoint availability | `GET /health` + `GET` với `limit=1` cho 13 endpoint | |

## Chức năng vẫn dựa vào bằng chứng lưu sẵn hoặc cấu hình (không phải API live)

| Trang | Khối | Nguồn | Lý do |
|---|---|---|---|
| Experiments | Summary, E2E runs, Golden, Fault injection, False positives, Recovery, Performance, Catalog A/B, RCA, Limitations, Regression | `docs/integration/evidence/20261213/**` (HISTORICAL) | Kết quả kiểm thử đã đo; API không phục vụ các báo cáo này. |
| Pipeline (historical) | Verified reconciliation, stage latency | `e2e-*/data-flow-summary.csv`, `e2e-2/performance.csv` | Như trên. |
| Root Cause Analysis | Interpretation | Template trong `utils/explain.py` | Không có LLM; mục "LLM explanation" ghi NOT RUN. |
| Data Quality, SLO | Định nghĩa metric, ngưỡng, SLI | `observability/metric_catalog.yaml`, `config/detectors.yaml`, `observability/slo/slos.yaml` | Cùng file mà backend đọc. |

## Chế độ SNAPSHOT (demo offline)

| Chức năng | Nguồn | Nhãn |
|---|---|---|
| `/health`, `/incidents`, `/incidents/{id}`, `/sources/trust`, `/slo` | `api/main.py` chạy trong tiến trình (`FINOBS_API_MODE=snapshot`), dữ liệu `api/replay.py` | SYNTHETIC |
| Market Data | Nến 1 phút do dashboard gộp từ `api.replay.fixture_trades` (volume không có) | SYNTHETIC |
| `/metrics`, `/alerts`, `/layers/stats`, `/pipeline/health`, `/pilots`, `/historical` | `api/main.py` ở checkpoint chưa có các endpoint phân trang | UNAVAILABLE (ghi lý do trên trang) |

Không có fixture SIMULATED nào do dashboard tự tạo.

## Chế độ HISTORICAL

| Chức năng | Nguồn | Nhãn |
|---|---|---|
| Incidents, chi tiết incident (k ≤ 5), trust, alerts | `docs/integration/evidence/20261213/e2e-2/*` (2 incident, 202 alert, trust binance 0.30 / coinbase 0.31) | HISTORICAL |
| SLO | `observability/slo/slos.yaml` | cấu hình |
| Pilot, historical series, scenarios | `GET /pilots`, `/historical`, `/historical/scenarios` của API live | HISTORICAL (cần API chạy) |
| Metric series, layer stats, OHLCV, pipeline gauges | Evidence không lưu chuỗi thời gian | UNAVAILABLE |

Evidence chỉ lưu top-5 candidate mỗi incident nên Top-K > 5 bị giới hạn và trang ghi rõ điều này.
