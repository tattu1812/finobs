# Hướng dẫn sử dụng

Giao diện bằng tiếng Anh; tài liệu này giải thích từng phần bằng tiếng Việt.

## Thanh bên (sidebar)

| Điều khiển | Tác dụng |
|---|---|
| Menu trang | 4 nhóm: **Monitor** (Overview, Pipeline, Data Quality), **Investigate** (Incident Explorer, Root Cause Analysis, Source Trust, Market Data), **Reliability** (SLO & Reliability, Experiments & Validation), **System** (System & Settings). |
| **Data mode** | Snapshot (offline demo) / Live API / Historical evidence. Đổi mode sẽ bỏ chọn incident hiện tại (id thuộc dữ liệu của mode cũ). Không có tự động chuyển mode khi lỗi. |
| **Timezone** | UTC hoặc ICT (UTC+7). Chỉ đổi cách hiển thị; API luôn dùng UTC. |
| **Time window** | Mode default / Last 1 h / Last 6 h / Last 24 h / Custom (ngày, giờ bắt đầu, số giờ ≤ 24). Áp dụng cho `/metrics`, `/alerts`, `/ohlcv`, `/layers/stats`. Incidents và trust dùng lookback 180 phút của API. |
| **Jump to E2E-2 data window (13 Dec)** | Chỉ ở Live: đặt cửa sổ 2026-12-13 14:50–16:50 UTC — lần cuối stack finobs-it có hoạt động. Dữ liệu vẫn đọc live từ API. |
| **Refresh** | Xóa cache API và dời mốc "now" về hiện tại. |
| **Auto** | Chỉ ở Live: chạy lại trang theo chu kỳ 30/60/120/300 s. |

Mode, timezone và cửa sổ được giữ khi chuyển trang (kể cả khi bấm nút drill-down như **Analyze root cause**).

## Header

Mỗi trang có: tên, badge mode (SNAPSHOT/LIVE/HISTORICAL), badge nhãn dữ liệu, trạng thái kết nối
(CONNECTED / DISCONNECTED / EVIDENCE LOADED), URL API (đã che thông tin nhạy cảm), cửa sổ thời gian và thời điểm
refresh. Khi Live lỗi: thông báo đỏ + **Retry** + **Switch to Snapshot**.

Dưới mỗi khối dữ liệu có dòng provenance: nhãn, endpoint + tham số, backend, thời điểm lấy, độ trễ, bản ghi mới
nhất. Màu luôn đi kèm chữ/biểu tượng (UP, DOWN, ! OPEN, ? NO DATA...).

## Các trang

### Overview
Câu hỏi: pipeline có chạy không, nguồn nào lỗi, cần xem gì tiếp. 8 KPI (xem `dashboard-metrics.md`), dải trạng thái
pipeline, biểu đồ alert theo phút, so sánh nguồn, incident gần đây, bảng critical issues.

### Pipeline
Sơ đồ kiến trúc (Binance/Coinbase → producer → Kafka → Spark Bronze/Silver/Gold → Iceberg → Trino → metric store →
detector → RCA → API) với trạng thái đo được của từng thành phần. Bên dưới: gauge Prometheus, scrape targets,
độ tươi bảng Iceberg, đối soát Bronze/Silver/Gold. Ở Historical: đối soát golden đã kiểm chứng và độ trễ từng tầng.

### Data Quality
Chọn Dimension (pillar) → Metric → Source → Symbol. Biểu đồ chuỗi metric có đánh dấu alert và ngưỡng rule,
status breakdown (measured / no data), bảng giá trị mới nhất mỗi chuỗi.

### Incident Explorer
- Tab **Incidents**: tìm kiếm, lọc detector/nguồn, sắp xếp, phân trang; tích một dòng để mở chi tiết (first alert,
  evidence detector, grouping reasons, RCA candidates). Nút **Analyze root cause** mở trang RCA cho incident đó.
- Tab **Alert history**: lọc severity/status/detector/source/symbol trong cửa sổ, biểu đồ theo detector, Export CSV.

### Root Cause Analysis
Chọn incident và Top-K (1–50). Bốn phần tách biệt: (1) Algorithm output — candidate xếp theo hybrid score và rank
từng phương pháp; (2) Raw evidence — detector, first alert, grouping reasons; (3) Lineage context — đồ thị tĩnh,
candidate #1 viền đỏ, candidate khác viền cam, downstream bị ảnh hưởng viền vàng, mỗi node có nhãn chữ;
(4) Interpretation — câu template, không phải LLM.

### Source Trust
Trust hiện tại mỗi nguồn (C1), trend theo báo cáo pilot (chọn pilot + scenario), C1 alerts trong cửa sổ.

### Market Data
Chọn asset và nguồn. Nến 1 phút + volume mỗi nguồn, so sánh close giữa nguồn và độ lệch so với median (bps),
phút thiếu nến, C1 alerts.

### SLO & Reliability
7 SLO từ cấu hình (target, cửa sổ, SLI, budget allowance) — cột "actual" là Not measured. Phần SLI observations vẽ
chuỗi metric thô với ngưỡng SLO.

### Experiments & Validation
13 tab bằng chứng: Summary, E2E runs, Golden, Fault injection, False positives, Recovery, Performance, Catalog A/B,
RCA, Limitations, Real-data pilot (`/pilots`), Regression. Bước FAIL/BLOCKED/SIMULATED được hiển thị, không ẩn.

### System & Settings
Kết nối (`/health`), phiên bản (git commit, Streamlit, Plotly...), cấu hình hiện tại (không có bí mật), đổi URL API
cho phiên, xóa cache, chú giải nhãn dữ liệu, bảng kiểm tra 13 endpoint.

## Mẹo khi demo

- Live ngoài giờ chạy stack: bấm **Jump to E2E-2 data window** để có dữ liệu metric/alert/OHLCV thật.
- Incident/RCA với dữ liệu thật đã đo: chuyển **Historical evidence** (2 incident của E2E-2).
- Không có mạng / không có Docker: **Snapshot** (dữ liệu SYNTHETIC).
