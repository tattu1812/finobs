# Cài đặt và chạy dashboard

## Yêu cầu

- Windows 10/11 với PowerShell 5.1+ (hoặc Linux/WSL với Python 3.12).
- Python 3.12 (`py -3.12` hoặc `python`).
- Chế độ `live`: stack test **finobs-it** đang chạy và API trả lời ở `http://127.0.0.1:18090/health`.
  Dashboard không tự bật stack; xem `scripts/finobs.ps1` (do người phụ trách stack chạy).
- Chế độ `snapshot` và `historical` (phần evidence) không cần Docker.

## Cách nhanh nhất

Từ thư mục gốc của repo:

```powershell
.\scripts\run-streamlit.ps1
```

Lần đầu script tạo `.venv-streamlit` và cài `streamlit_app/requirements-dev.txt`; các lần sau chỉ cài lại khi
file requirements thay đổi. Mở `http://localhost:8501`.

Các biến thể:

```powershell
.\scripts\run-streamlit.ps1 -Mode live
```

```powershell
.\scripts\run-streamlit.ps1 -Mode live -ApiUrl http://127.0.0.1:18090 -Port 8502 -Tz Asia/Ho_Chi_Minh
```

```powershell
.\scripts\run-streamlit.ps1 -Mode historical
```

```powershell
.\scripts\run-streamlit.ps1 -Test
```

`-Test` chạy `ruff` + `pytest tests/streamlit_app` (không cần Docker; bộ test với API thật là opt-in, xem
`testing-report.md`).

## Cài thủ công

```powershell
py -3.12 -m venv .venv-streamlit
.\.venv-streamlit\Scripts\python -m pip install -r streamlit_app\requirements-dev.txt
cd streamlit_app
$env:FINOBS_DASHBOARD_MODE = "live"; ..\.venv-streamlit\Scripts\python -m streamlit run app.py --server.port 8501
```

Streamlit phải chạy **từ thư mục `streamlit_app/`** để nhận `streamlit_app/.streamlit/config.toml` (theme tối,
headless, tắt thống kê sử dụng).

## Biến môi trường

Xem `streamlit_app/dashboard.env.example` (không chứa bí mật).

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `FINOBS_DASHBOARD_MODE` | `snapshot` | `snapshot`, `live` hoặc `historical` khi mở trang. Đổi được trong sidebar. |
| `FINOBS_API_URL` | `http://127.0.0.1:18090` | API read-only. URL có user/mật khẩu bị từ chối. |
| `FINOBS_HTTP_TIMEOUT_S` | `8` | Timeout mỗi request. |
| `FINOBS_HTTP_RETRIES` | `1` | Số lần thử lại (chỉ timeout, 502, 503, 504). |
| `FINOBS_CACHE_TTL_S` | `15` | TTL cache câu trả lời API (tối thiểu 15 s). |
| `FINOBS_STALE_AFTER_S` | `900` | Bản ghi mới nhất cũ hơn ngưỡng này → nhãn STALE. |
| `FINOBS_DASHBOARD_TZ` | `UTC` | `UTC` hoặc `Asia/Ho_Chi_Minh` (chỉ hiển thị). |
| `FINOBS_EVIDENCE_DIR` | `docs/integration/evidence/20261213` | Thư mục evidence cho mode historical (tương đối với gốc repo). |
| `FINOBS_MAX_ROWS` | `5000` | Giới hạn số dòng lấy mỗi truy vấn phân trang. |

## Gỡ lỗi nhanh

| Hiện tượng | Nguyên nhân thường gặp | Cách xử lý |
|---|---|---|
| Header đỏ "Live API unreachable" | API finobs-it chưa chạy hoặc sai cổng | Kiểm `curl http://127.0.0.1:18090/health`; đổi URL ở trang System & Settings; hoặc bấm **Switch to Snapshot**. |
| Khối báo `SERVICE (503) Trino unavailable` | Trino/PostgreSQL/Prometheus trong stack đang tắt | Báo người phụ trách stack; dashboard không tự khởi động lại. |
| Incidents / Source trust trống ở live | API chỉ nhìn 180 phút gần nhất | Bình thường khi stack không có hoạt động mới; xem tab Alert history với cửa sổ cũ hơn. |
| `UnicodeEncodeError` khi chạy Python trên console | Code page Windows | Script đã đặt `PYTHONUTF8=1`; khi chạy tay hãy đặt biến này. |
