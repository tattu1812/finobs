# Định nghĩa chỉ số trên dashboard

Nguyên tắc: dashboard **không phát minh** metric hay thuật toán. Mọi số đến từ API, từ file cấu hình/bằng chứng của
repo, hoặc là phép biến đổi hiển thị đơn giản được ghi rõ bên dưới (cột "Ai tính").

## KPI trang Overview

| KPI | Công thức / nguồn | Ai tính | Không làm |
|---|---|---|---|
| System status | Số target Prometheus có `up = 1` / tổng target, từ `GET /pipeline/health`. Liệt kê target DOWN. | Prometheus | Không suy "healthy" từ danh sách incident rỗng. |
| Incidents | Số phần tử `GET /incidents` (lookback 180 phút của API). | Backend (`incident_grouper`, cửa sổ 600 s) | 0 incident không hiển thị là "Healthy". |
| Open alerts | Số alert có `status = open` trong `GET /alerts?start&end`; kèm tổng số alert trong cửa sổ. | Detector runner | |
| Source trust (lowest) | `trust_score` nhỏ nhất của `GET /sources/trust`. | Detector C1 | Trust thiếu → "No C1 score", không phải 0. |
| Data freshness (worst) | Giá trị mới nhất có `status = ok` của `last_live_trade_age_seconds` theo nguồn/symbol, lấy lớn nhất; so với rule 180 s của `config/detectors.yaml`. | Collector | Không có mẫu `ok` → "No measurement". |
| Throughput (Bronze) | Tổng `bronze` của `GET /layers/stats` / số phút của cửa sổ. | Trino + dashboard chia | Không trộn với số đếm Gold (Gold đếm nến). |
| Data-quality alerts | Số alert (mọi detector) trên `contract_violation_count_1m`, `trade_id_gap_missing_1m`, `trade_id_duplicate_count_1m`, `trade_id_out_of_order_count_1m` trong cửa sổ. | Detector runner | Không gộp thành "quality score". |
| SLO compliance | "Not measured" + số SLO cấu hình. | — | Không hiển thị target như kết quả. |

Mọi KPI trong cùng một hàng dùng **cùng cửa sổ thời gian** của sidebar, trừ Incidents và Source trust (lookback
180 phút cố định của API) — hai thẻ này ghi rõ phạm vi trong dòng phụ.

## Source trust (C1)

`trust = clamp(0.7 × agreement + 0.3 × stability, 0, 1)`, với `agreement = 1 / (1 + |robust_z| / 8)` và
`stability = 1 − change_probability` (BOCPD), theo `observability/detectors/cross_source.py`.
Thang 0–1; dashboard không thêm ngưỡng hay mức "tin cậy/không tin cậy".

**C1 alert score** (biểu đồ C1 alerts) là `excess_ratio` lớn nhất (độ lệch ÷ ngưỡng detector), chặn ở 999. Đây
không phải trust score và không phải xác suất.

## RCA

- **Hybrid score** = Σ qua các phương pháp (heuristic lineage, BARO, RCD) của `1 / (60 + rank)` — reciprocal-rank
  fusion trong `observability/rca/methods.py`. Dùng để **xếp hạng**; không phải xác suất.
- **Rank per method**: thứ hạng của node trong từng phương pháp; ô trống = phương pháp đó không xếp hạng node.
- **Top-K**: tham số `k` (1–50) gửi tới `GET /incidents/{id}?k=`.
- Độ chính xác đã đo (E2E-2, `e2e-2/rca-results.json`): AC@1 0.636, AC@3 1.0, Avg@5 0.927 — hiển thị ở
  Experiments → RCA với nhãn HISTORICAL.

## Data Quality

- Dimension → metric theo `observability/metric_catalog.yaml` (pillar).
- **Observations / Measured / Null**: số quan sát trong cửa sổ, số có `status = ok`, số có `value = null`
  (`no_data`, nguồn không khả dụng). Null được tách riêng, không vẽ như 0.
- Ngưỡng vẽ trên biểu đồ lấy từ rule trong `config/detectors.yaml` của metric đó.

## Market Data

- **Candles / Trades in candles**: số nến 1 phút và tổng `trade_count` từ `GET /ohlcv`.
- **Missing minutes**: số phút không có nến giữa nến đầu và nến cuối của mỗi cặp nguồn/symbol trong cửa sổ.
- **Deviation from median (bps)** = `(close_nguồn − median close các nguồn cùng phút) / median × 10 000`, chỉ khi
  có ≥ 2 nguồn. So sánh theo giá gốc (Binance USDT với Coinbase/Kraken USD), không quy đổi tỷ giá — giống
  `cross_source_spread_bps` của backend.

## Pipeline

- **Component state**: UP / DOWN từ Prometheus `up`; QUERY OK / QUERY FAILED khi một truy vấn qua Trino hoặc
  metric store thành công/thất bại; NOT MEASURED khi không có phép đo.
- **table_freshness_seconds** = `observed_at − thời điểm commit snapshot Iceberg mới nhất` (collector qua Trino).
- **Layer reconciliation**: Bronze/Silver đếm trade theo `event_ts`; `bronze − silver` là số dòng Silver loại bỏ
  (dedup, late > 600 s), không phải mất dữ liệu.

## SLO

- **Budget allowance (min)** = `(1 − target) × window_days × 1440` — suy ra từ cấu hình, không phải budget đã dùng.
- **SLI observations**: chuỗi metric thô của SLI cùng ngưỡng SLO, kèm đếm status; không tính compliance.
