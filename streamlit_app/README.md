# FinObs dashboard (Streamlit)

Dashboard quan sát chỉ đọc cho FinObs — Financial Data Observability Platform. Giao diện tiếng Anh, tài liệu bàn
giao tiếng Việt trong `docs/streamlit/`.

```powershell
.\scripts\run-streamlit.ps1                  # snapshot: demo offline, không cần Docker
.\scripts\run-streamlit.ps1 -Mode live       # API finobs-it http://127.0.0.1:18090
.\scripts\run-streamlit.ps1 -Test            # ruff + pytest tests/streamlit_app
```

Mở `http://localhost:8501`.

| Thư mục | Nội dung |
|---|---|
| `app.py` | Điểm vào: sidebar (mode, timezone, cửa sổ thời gian, refresh), header, điều hướng. |
| `views/` | 10 trang: overview, pipeline, data_quality, incidents, root_cause, source_trust, market_data, slo, experiments, system_health. |
| `components/` | Theme, KPI card, badge trạng thái/nhãn dữ liệu, biểu đồ, mô hình pipeline/lineage. |
| `services/` | `api_client` (chỉ GET, lỗi có kiểu), provider live/snapshot/historical, `runtime` (cache). |
| `models/` | Pydantic theo hợp đồng API. |
| `utils/` | Thời gian/múi giờ, biến đổi DataFrame, diễn giải template. |
| `.streamlit/config.toml` | Theme tối, headless, không thu thập thống kê. |
| `requirements*.txt`, `dashboard.env.example` | Thư viện và biến môi trường (không có bí mật). |

Tài liệu: [kiến trúc](../docs/streamlit/architecture.md) · [cài đặt](../docs/streamlit/installation.md) ·
[hướng dẫn](../docs/streamlit/user-guide.md) · [nguồn dữ liệu](../docs/streamlit/data-sources.md) ·
[yêu cầu API](../docs/streamlit/api-requirements.md) · [chỉ số](../docs/streamlit/dashboard-metrics.md) ·
[kiểm thử](../docs/streamlit/testing-report.md) · [kịch bản demo](../docs/streamlit/demo-script.md) ·
[giới hạn](../docs/streamlit/known-limitations.md)
