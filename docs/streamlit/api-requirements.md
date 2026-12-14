# Yêu cầu API cho Agent backend

Dashboard không sửa `api/main.py` hay `api/dashboard.py`. Danh sách dưới đây là những gì dashboard **cần thêm**
để bỏ các khối "Not measured / UNAVAILABLE" hiện tại. Mỗi mục ghi trang dùng, lý do và đề xuất payload theo cùng
quy ước của hợp đồng hiện có (`Page<T>`, UTC `Z`, cửa sổ `[start, end)`, `dec` là chuỗi thập phân).

Trạng thái đối chiếu ngày 2026-12-14: 13 endpoint của `dashboard-api-contract.md` đều hoạt động; dashboard đã dùng
cả 13.

## Ưu tiên P0

### 1. SLO compliance đã đo

- **Trang:** Overview (KPI "SLO compliance"), SLO & Reliability.
- **Hiện trạng:** `GET /slo` chỉ trả `name`, `target`, `window_days`. Dashboard hiện "Not measured".
- **Đề xuất:** `GET /slo/status?start&end` → `Page<{name, window_days, target, good_events, total_events, sli_ratio,
  error_budget_remaining, burn_rate_short, burn_rate_long, evaluated_at, status: ok|breach|no_data}>`, tính bằng
  `observability/slo` (đúng công thức burn-rate trong `slos.yaml`). Không có dữ liệu → `no_data`, không trả 0.

### 2. Incident có severity, nguồn và trạng thái

- **Trang:** Overview, Incident Explorer.
- **Hiện trạng:** `/incidents` chỉ có `id`, `detected_at`, `detector`. Severity/nguồn phải suy ra từ `first_alert`
  của từng incident (dashboard gọi chi tiết tối đa 30 incident để lấy).
- **Đề xuất:** thêm vào phần tử danh sách: `max_severity`, `sources[]`, `symbols[]`, `alert_count`,
  `last_alert_at`, `status` (nếu backend có khái niệm đóng incident).

### 3. Lookback của incident/trust theo tham số

- **Trang:** Incident Explorer, RCA, Source Trust, Overview.
- **Hiện trạng:** `/incidents` và `/sources/trust` cố định 180 phút → ngoài giờ chạy stack, hai trang P0 trống dù
  metric store có 1054 alert.
- **Đề xuất:** nhận `start`/`end` (tối đa 24 h như các endpoint phân trang).

## Ưu tiên P1

| # | Endpoint đề xuất | Trang | Lý do |
|---|---|---|---|
| 4 | `GET /sources/trust/history?start&end&source` → `Page<{source, ts, trust_score, agreement, stability}>` | Source Trust | Live chỉ có điểm mới nhất; trend hiện chỉ có từ báo cáo pilot (`/historical`). |
| 5 | `GET /lineage` → `{nodes[], edges[], source: static|marquez}` | Pipeline, RCA | Dashboard đang tự vẽ từ `live_rca.STATIC_JOBS` và README. |
| 6 | `GET /kafka/lag?start&end` → `Page<{topic, partition, group, lag, ts}>` | Pipeline | Gauge Spark "offsets behind" không phải consumer-group lag; không có lag theo partition. |
| 7 | `GET /spread?symbol_std&start&end` (Gold `cross_exchange_spread`) và VWAP trong `/ohlcv` | Market Data | Dashboard tự tính độ lệch so với median close; spread chính thức nằm trong Gold nhưng chưa có endpoint. |
| 8 | Endpoint phân trang trong `api/main.py` ở chế độ `snapshot` | Snapshot mode | Checkpoint chưa có `/metrics`, `/alerts`... nên demo offline thiếu Data Quality, Pipeline, SLO SLI. |

## Ưu tiên P2

| # | Đề xuất | Lý do |
|---|---|---|
| 9 | Server-Sent Events / WebSocket cho alert mới | Hiện dùng polling (cache 15 s, auto-refresh ≥ 30 s). |
| 10 | `GET /experiments` phục vụ báo cáo E2E/fault/performance | Trang Experiments đang đọc file evidence trong repo. |
| 11 | Trả `mode`/`backend` cho các endpoint tương thích (`/incidents`, `/sources/trust`, `/slo`) | Endpoint probe hiện ghi "(not in payload)"; dashboard lấy nhãn từ `/health`. |

## Việc cần phối hợp (không phải endpoint mới)

- Hợp đồng `dashboard-api-contract.md` và `api/dashboard.py` mới nằm ở worktree `finobs-real-data`, **chưa commit**
  khi kiểm tra. Dashboard đã viết theo bản đó; nếu tên trường đổi, cập nhật `streamlit_app/models/api.py`.
- `/pilots` đã có 1 pilot (`pilot-20261205T1100Z-laptop-dir-20261212`). Pilot mới chỉ hiện khi backend nạp báo cáo.
- Stack thật (project `finobs`) không được dashboard truy cập; chỉ dùng API của finobs-it.
