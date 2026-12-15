# Kịch bản demo (7–9 phút)

Chuẩn bị trước buổi demo:

```powershell
.\scripts\run-streamlit.ps1 -Mode live
```

- Mở `http://localhost:8501`, đặt trình duyệt ở 1366×768 hoặc lớn hơn, timezone UTC.
- Nếu API finobs-it không chạy: dùng `-Mode historical` cho phần incident/RCA và `-Mode snapshot` cho phần còn lại;
  nói rõ nhãn HISTORICAL / SYNTHETIC trên màn hình.
- Không bấm Refresh liên tục khi trình bày (cache 15 s giữ số ổn định).

| Thời gian | Phần | Thao tác | Nói gì |
|---|---|---|---|
| 0:00–1:00 | Kiến trúc | Trang **Pipeline** (Live). Chỉ sơ đồ topology. | Luồng Binance/Coinbase → producer → Kafka → Spark Bronze/Silver/Gold trên Iceberg → Trino → metric store → detectors → RCA → API. Khung là kiến trúc tĩnh; nhãn UP/DOWN/QUERY OK là phép đo thật (Prometheus, truy vấn Trino/PostgreSQL). Producer DOWN là đúng thiết kế stack test. |
| 1:00–2:00 | Trạng thái pipeline | Sidebar → **Jump to E2E-2 data window**. Trang **Overview**. | Mọi KPI cùng một cửa sổ; nhãn LIVE và dòng provenance cho biết endpoint, backend, thời điểm. 7/9 target up, 584 alert, throughput Bronze. Incidents = 0 không có nghĩa là khỏe: API chỉ nhìn 180 phút. |
| 2:00–3:00 | Phát hiện bất thường | **Data Quality** → Freshness → `last_live_trade_age_seconds`. | Chuỗi tuổi trade mới nhất theo nguồn/symbol, ngưỡng rule 180 s từ `config/detectors.yaml`, dấu × là alert thật. Giá trị null (no_data) tách riêng, không vẽ như 0. |
| 3:00–4:00 | Phân tích incident | Đổi **Historical evidence**. **Incident Explorer** → tích `INC-FFAE0C29`. | 2 incident của E2E-2 (dữ liệu đã kiểm chứng). First alert, evidence detector (`last_live_trade_age_seconds > 180`, giá trị 186.2), 66 alert gom theo cùng nguồn/symbol trong 600 s. |
| 4:00–5:30 | RCA | Bấm **Analyze root cause**; kéo Top-K. | Bốn phần tách biệt: output thuật toán (hybrid score = fusion thứ hạng heuristic/BARO/RCD, không phải xác suất), evidence thô, lineage (candidate #1 `raw.binance.trade` viền đỏ, downstream viền vàng), diễn giải template — không LLM. |
| 5:30–6:30 | Source trust | **Source Trust**. Chọn pilot và scenario `FT01_stale_feed.binance`. | Công thức C1: 0.7·agreement + 0.3·stability, thang 0–1. Trend lấy từ báo cáo pilot (HISTORICAL). Trust thiếu hiển thị "No C1 score", không phải 0. |
| 6:30–8:00 | Kết quả thực nghiệm | **Experiments & Validation**: Summary → Fault injection → RCA → Real-data pilot. | E2E-2: 35 PASS, 1 FAIL (FT06, giới hạn thuật toán ALG-01), 1 SIMULATED (LLM giả). RCA AC@1 0.636, AC@3 1.0. Pilot 1 giờ dữ liệu thật: 504 754 bản ghi, reconciliation PASS. Bước FAIL được hiện, không ẩn. |
| 8:00–9:00 | Giới hạn | **SLO & Reliability**, rồi **System & Settings**. | SLO chỉ có target từ cấu hình → "Not measured" (cần endpoint compliance). Bảng 13 endpoint đều 200. Các giới hạn và yêu cầu API trong `known-limitations.md`, `api-requirements.md`. |

Câu hỏi thường gặp:

- *Vì sao incident trống ở Live?* API lấy incident từ 180 phút gần nhất; stack test không có hoạt động mới.
  Dashboard không tự seed dữ liệu.
- *Score có phải xác suất?* Không. Hybrid score chỉ để xếp hạng; C1 alert score là tỷ lệ vượt ngưỡng.
- *Có "điểm chất lượng tổng" không?* Không. Dự án không định nghĩa chỉ số đó; dashboard không tự tạo.
