# Báo cáo kiểm thử dashboard (2026-12-14)

Môi trường: Windows 11, Python 3.12.10, Streamlit 1.68.0, Plotly 6.9.0, pandas 2.3.3, venv `.venv-streamlit`.
API live: stack finobs-it tại `http://127.0.0.1:18090` (không khởi động lại, chỉ `GET`).

## Kết quả

| Bộ kiểm thử | Lệnh | Kết quả |
|---|---|---|
| Lint toàn repo | `.venv-streamlit\Scripts\python -m ruff check .` | All checks passed |
| Dashboard (offline) | `.\scripts\run-streamlit.ps1 -Test` (ruff + `pytest tests/streamlit_app`) | **90 passed, 10 skipped** (10 test live bỏ qua khi không đặt biến) |
| Dashboard với API live | `$env:FINOBS_TEST_LIVE_URL="http://127.0.0.1:18090"; pytest tests/streamlit_app -k live` | **14 passed** |
| Hồi quy backend liên quan | `python -m unittest tests.test_s9_api tests.test_infra_robustness` | 12 tests OK (1 skipped) |
| Smoke trình duyệt | Trình duyệt tích hợp, 1366×768 và 1920×1080 | 10 trang × 3 mode render; lỗi tìm được đã sửa (bên dưới) |

Không sửa test cũ nào. Test mới nằm trong `tests/streamlit_app/` (không có `__init__.py` để tránh trùng tên gói
`streamlit_app`); CI guard của repo chỉ quét `tests/test_*.py` nên không bị ảnh hưởng.

## Phạm vi unit test

| File | Nội dung |
|---|---|
| `test_dashboard_api_client.py` | Chuẩn hóa tham số (UTC `Z`, bỏ None, datetime naive bị từ chối), phân loại lỗi HTTP 404/422/500/503, timeout, connection refused, payload sai, retry có giới hạn (chỉ timeout/502/503/504), phân trang theo `next_offset`, cắt ở `max_items`, offset không tăng, che URL có mật khẩu. |
| `test_dashboard_providers.py` | Live provider (mock transport): nhãn theo `/health`, STALE, DISCONNECTED, 404 incident, k ngoài 1–50 → 422; snapshot chạy `api/main.py` thật; historical đọc evidence E2E-2; cách ly cache theo mode/URL/tham số; **contract test**: `evidence.live_shape_incident` bằng đúng `api.main.LiveBackend.snapshot()` trên cùng đầu ra `LiveRca`. |
| `test_dashboard_transform.py` | Parse thời gian (Z, offset, hậu tố " UTC" của Trino, naive), đổi UTC↔ICT, dữ liệu rỗng, trường thiếu, null không thành 0, divergence bps (≥ 2 nguồn), phút thiếu nến, pivot layer, giải thích template. |
| `test_dashboard_apptest.py` | AppTest: mọi trang × snapshot/historical, header + KPI, live không kết nối → lỗi và **không** thay bằng snapshot, nút Switch to Snapshot, đổi mode bỏ chọn incident, drill-down incident, Top-K giới hạn candidate, lọc tìm kiếm, đổi timezone, Experiments hiện bước FAIL, Analyze root cause giữ mode/timezone. Bộ live (opt-in) render mọi trang với API thật. |

## Kiểm tra trên trình duyệt

Thực hiện ở live (cửa sổ E2E-2 13/12 14:50–16:50 UTC và cửa sổ hiện tại), historical và snapshot.

| Hạng mục | Kết quả |
|---|---|
| Overview, Pipeline, Data Quality, Incidents, RCA, Source Trust, Market Data, SLO, Experiments, System | Render đủ, nhãn và provenance đúng mode. |
| Trạng thái rỗng | Incidents/RCA/Trust live (ngoài 180 phút) hiện thông báo "empty ≠ healthy", không có KPI "Healthy". |
| Lỗi console | Không có lỗi ở lần tải trang cuối; các `ERR_CONNECTION_REFUSED` chỉ xuất hiện lúc khởi động lại server Streamlit trong quá trình kiểm thử. Log server không có exception. |
| 1366×768 | Sidebar, KPI, bảng, biểu đồ không tràn; bảng rộng có cuộn ngang. |
| 1920×1080 | Bố cục giãn đều, không vỡ. |

### Lỗi phát hiện khi kiểm thử trình duyệt và đã sửa

| Lỗi | Sửa |
|---|---|
| Nút **Analyze root cause** (dùng `st.switch_page`) làm mode quay về Live và mất cửa sổ/timezone | Giữ bản sao các widget sidebar trong session state và khôi phục khi Streamlit xóa key (`app.py`). Đã kiểm lại trên trình duyệt. AppTest tương ứng pass cả trước khi sửa (AppTest không tái hiện được hành vi xóa key của trình duyệt), nên trình duyệt là bằng chứng chính. |
| Sơ đồ topology Pipeline quá nhỏ ở 1366 px | Bố cục lưới 5 hàng, chữ 13 pt. |
| Bảng freshness: dòng `no_data` hiện thanh trống | Ghi "no value (no_data)" trong nhãn trục. |
| Tiêu đề trục y đè số trục; nhãn cột bị cắt | `automargin` cho mọi biểu đồ, tăng lề phải biểu đồ layer. |
| KPI thời gian bị cắt ("2026-12-13 15:01:00 …") | Đưa ngày vào nhãn, giờ vào giá trị; thời gian pilot thành chú thích. |
| Overview historical ghi RCA "QUERY OK" chỉ vì đọc được file | Historical không đánh dấu thành phần nào là đã probe; thêm chú thích. |
| Market Data snapshot vẫn ghi "read through Trino" | Chú thích theo mode. |
| Bảng SLO: cột "actual = Not measured" nằm ngoài khung | Đưa cạnh cột target. |
| Endpoint probe hiện "None" ở cột mode | "(not in payload)". |

## Chưa kiểm được

- Trang Incidents/RCA với incident **live**: API live hiện không có incident trong lookback 180 phút, và dashboard
  không được phép seed/replay để tạo incident. Luồng này được kiểm bằng mock transport (provider test), bằng
  dữ liệu evidence (historical, cùng schema đã đối chiếu bằng contract test) và bằng snapshot.
- Auto-refresh chạy lâu dài (chỉ kiểm bật/tắt và chu kỳ ngắn).

Ảnh chụp: `docs/streamlit/screenshots/` (01–17).
