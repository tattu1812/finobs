# Giới hạn đã biết

## Do API / backend

| Giới hạn | Ảnh hưởng | Hướng xử lý |
|---|---|---|
| `/incidents` và `/sources/trust` cố định lookback 180 phút | Ngoài giờ stack hoạt động, Incident Explorer, RCA, Source Trust (live) trống | `api-requirements.md` mục 3; demo dùng Historical. |
| `/slo` chỉ trả target | Không có compliance, error budget đã dùng, burn rate | Mục 1. |
| `/incidents` thiếu severity/sources | Dashboard gọi chi tiết tối đa 30 incident để lấy severity/nguồn của first alert | Mục 2. |
| Trust live chỉ có điểm mới nhất | Trend chỉ có từ báo cáo pilot | Mục 4. |
| Không có endpoint lineage, Kafka lag theo partition, spread/VWAP | Lineage vẽ từ cấu hình tĩnh; độ lệch giá do dashboard tính so với median | Mục 5–7. |
| `api/main.py` ở checkpoint chưa có endpoint phân trang trong snapshot | Snapshot thiếu Data Quality, Pipeline gauges, SLO SLI, pilot | Mục 8. |
| Hợp đồng API và `api/dashboard.py` mới ở worktree backend, chưa commit | Nếu backend đổi tên trường, cần cập nhật `models/api.py` | Phối hợp với Agent backend. |

## Do dữ liệu

- Stack finobs-it dùng topic synthetic (`synth.<source>.trade`); producer sàn thật bị tắt → producer/airflow DOWN
  là đúng thiết kế.
- Metric/alert/OHLCV thật gần nhất nằm trong cửa sổ E2E-2 (2026-12-13 14:50–16:50 UTC).
- Evidence E2E-2 chỉ lưu top-5 candidate mỗi incident → Top-K > 5 ở Historical bị giới hạn (trang có ghi chú).
- Historical không có chuỗi metric, layer stats, OHLCV, gauge (evidence không lưu) → UNAVAILABLE.
- So sánh giá giữa sàn không quy đổi USDT↔USD (giống backend).

## Do dashboard

- Polling, không streaming: cache 15 s, auto-refresh tối thiểu 30 s.
- Mỗi truy vấn phân trang lấy tối đa `FINOBS_MAX_ROWS` (5000) dòng; vượt quá thì trang ghi "truncated".
- Cửa sổ thời gian tối đa 24 h (theo giới hạn API).
- Diễn giải RCA là template; không có LLM (thiếu API key; E2E-2 dùng LLM giả, nhãn SIMULATED).
- Mô tả metric lấy nguyên văn từ `observability/metric_catalog.yaml` (một số câu bằng tiếng Việt) trong khi giao
  diện bằng tiếng Anh.
- Các bộ lọc trong từng trang (search, severity...) đặt lại khi rời trang; mode, timezone, cửa sổ, incident đang
  chọn và Top-K được giữ.
- AppTest không tái hiện được việc Streamlit xóa trạng thái widget khi `st.switch_page` trên trình duyệt; lỗi này đã
  được kiểm và sửa bằng trình duyệt.
- Chưa kiểm luồng incident live đầu-cuối vì API live hiện không có incident và dashboard không được seed dữ liệu.
