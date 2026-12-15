# Kiến trúc dashboard Streamlit FinObs

Dashboard là một ứng dụng Streamlit **chỉ đọc**. Nó không ghi vào Kafka, metric store hay Iceberg, không sửa
backend và chỉ gửi `GET` tới FastAPI của FinObs. Mọi số liệu trên màn hình đều có nhãn nguồn (LIVE, HISTORICAL,
SYNTHETIC...) và dòng provenance (endpoint, tham số, backend, thời điểm lấy, độ trễ).

## Sơ đồ

```
                         ┌──────────────────────────── streamlit_app/ ─────────────────────────────┐
 Trình duyệt  ◄──────►   │ app.py  (sidebar: mode, timezone, time window, refresh; header; navigation) │
 localhost:8501          │   │                                                                       │
                         │   ├── views/*.py  (10 trang, mỗi trang = render(ctx))                     │
                         │   ├── components/ (theme, KPI card, badge, chart, pipeline/lineage graph) │
                         │   ├── utils/      (timefmt, transform, explain = template, không LLM)     │
                         │   └── services/                                                           │
                         │        runtime.py  ── st.cache_data (key = provider + path + params)      │
                         │        ├── ApiProvider        (live)        ─ httpx ─►  FinObs API :18090 │
                         │        ├── SnapshotProvider   (snapshot)    ─ TestClient ─► api/main.py   │
                         │        │                                       (in-process, synthetic)    │
                         │        └── HistoricalProvider (historical)  ─► docs/integration/evidence  │
                         │                                              + /pilots, /historical (API) │
                         └───────────────────────────────────────────────────────────────────────────┘
```

## Các lớp

| Lớp | File | Vai trò |
|---|---|---|
| Cấu hình | `streamlit_app/config.py` | Đọc biến môi trường `FINOBS_*`, giới hạn giá trị (timeout, TTL ≥ 15 s, max rows), `redact_url()` để không bao giờ hiện mật khẩu trong URL. |
| Model | `streamlit_app/models/api.py` | Pydantic cho từng payload của hợp đồng API (`Incident`, `Alert`, `MetricObservation`, `Page<T>`...). Trường thiếu → `None`, không bịa giá trị. |
| API client | `streamlit_app/services/api_client.py` | Chỉ `GET`. Không bao giờ ném lỗi: trả `ApiResponse` với `ApiError(kind)` (UNAVAILABLE, TIMEOUT, NOT_FOUND, VALIDATION, SERVICE 503, SERVER, BAD_PAYLOAD...). Retry có giới hạn chỉ cho timeout/502/503/504. Phân trang theo `next_offset`, dừng ở `FINOBS_MAX_ROWS` và báo `truncated`. |
| Provider | `services/api_provider.py`, `snapshot_provider.py`, `historical_provider.py` | Cùng một giao diện (`incidents`, `incident(id, k)`, `trust`, `slo`, `metrics`, `alerts`, `layer_stats`, `ohlcv`, `pipeline_health`, `pilots`, `historical`, `scenarios`). Trả `Result` gồm data + nhãn + nguồn + lỗi. Chức năng không có trong một mode trả `UNAVAILABLE` kèm lý do, **không** thay bằng dữ liệu mode khác. |
| Cache | `services/runtime.py` | `st.cache_data(ttl=FINOBS_CACHE_TTL_S)` với key gồm provider (mode + URL), path và tham số đã chuẩn hóa → không lẫn dữ liệu giữa mode/URL/bộ lọc. `st.cache_resource` giữ 1 httpx client cho mỗi URL. |
| Biến đổi | `utils/transform.py`, `utils/timefmt.py` | DataFrame cho bảng/biểu đồ, đổi múi giờ hiển thị (UTC / Asia/Ho_Chi_Minh), đọc cấu hình detector/SLO/metric catalog của repo (chỉ đọc). |
| Diễn giải | `utils/explain.py` | Câu template ghép từ các trường có thật của incident; không gọi mô hình ngôn ngữ. |
| Trang | `views/*.py` | Mỗi file là một `st.Page`; gọi provider qua `PageContext` (mode, timezone, cửa sổ thời gian, provider). |

## Ba mode dữ liệu

| Mode | Nguồn | Nhãn | Khi nào dùng |
|---|---|---|---|
| `live` | FinObs API `http://127.0.0.1:18090` (stack finobs-it) | LIVE, STALE, DISCONNECTED | Giám sát thật, demo với stack đang chạy. |
| `snapshot` | `api/main.py` chạy trong tiến trình với `FINOBS_API_MODE=snapshot` (synthetic replay của `api/replay.py`) | SYNTHETIC | Demo offline, không cần Docker. |
| `historical` | Bằng chứng đã kiểm chứng `docs/integration/evidence/20261213` (E2E-2) + `/pilots`, `/historical` của API | HISTORICAL | Bảo vệ đồ án: kết quả đã đo của lần chạy E2E và pilot. |

Không có cơ chế tự động chuyển mode. Khi live lỗi, header hiện lỗi và hai nút **Retry** / **Switch to Snapshot**;
người dùng tự chọn.

## Luồng một lần render

1. `app.py` khởi tạo session state (khôi phục bản sao các widget sidebar sau `st.switch_page`).
2. Sidebar → `build_context()` tạo `PageContext` với provider của mode và cửa sổ thời gian (tối đa 24 h).
3. Header gọi `health()` (cache) → badge mode, kết nối, cửa sổ, thời điểm refresh.
4. `page.run()` → trang gọi provider; mỗi khối dùng `guard()` để hiện loading / empty / error đúng trạng thái.
5. Nút **Refresh** xóa cache và dời mốc "now"; **Auto** (chỉ live) chạy lại theo chu kỳ bằng `st.fragment`.

## Ràng buộc đã tuân thủ

- Không sửa `api/`, `observability/`, pipeline, Compose, `scripts/finobs.ps1` hay test cũ.
- Không chạm Docker, không seed/replay, không đọc trực tiếp `A:\finobs-data`.
- Không hardcode DSN/mật khẩu; URL có thông tin đăng nhập bị từ chối (`validate_url`, script chạy).
- Không có "overall quality score", không gọi score là xác suất, trust thiếu không coi là 0, SLO target không hiện như kết quả đo.
