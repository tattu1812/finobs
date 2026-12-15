# Bảng giá trực tiếp trên FinObs

Mở [Thị trường trực tiếp](http://127.0.0.1:8502/?view=live) trên máy chạy FinObs. [API dữ liệu trực tiếp](http://127.0.0.1:18092/demo/live) trả JSON của phiên thu hiện tại. [Trang lịch sử và thực nghiệm](four-markets.md) tiếp tục sử dụng kho dữ liệu đã đối soát. Các phép đo C1–C3 giữ nguyên phạm vi dữ liệu đã thu.

## Bật, kiểm tra và dừng

Dùng PowerShell tại thư mục `D:\ki1\Big Data\finobs-real-data` trên máy đã cài môi trường demo. [Script producer](../../../scripts/start-live.ps1) chạy độc lập với API và Streamlit. Có thể bật lại producer khi dashboard đang mở. Khi khởi động từ đầu, dùng `.\scripts\start-demo.ps1 -Live` để chạy cả bộ thu và hệ thống demo.

```powershell
.\scripts\start-live.ps1
$result = Invoke-RestMethod -Uri 'http://127.0.0.1:18092/demo/live'
$result.state
$result.publication.sources
```

Mỗi phiên chạy tối đa tám giờ kể từ lúc bật. Để chạy mười lăm phút, dùng `.\scripts\start-live.ps1 -Minutes 15` khi chưa có phiên hoạt động. Chạy lệnh khởi động lần nữa sẽ giữ phiên hiện tại, không gia hạn và không tạo kết nối thứ hai cho cùng thư mục. Để kết thúc sớm, dùng lệnh sau rồi đợi trạng thái chuyển sang `stopped`.

```powershell
.\scripts\start-live.ps1 -Stop
```

Tại `state=running`, kiểm tra thời điểm `publication.updated_at` và số lệnh mới `publication.sources.binance.live_count` ở hai lần gọi cách nhau vài giây. Nếu không thấy giá mới, kiểm tra riêng trạng thái nguồn, mã và giờ khớp lệnh cuối. Dấu thời gian API dùng UTC. Cộng 7 giờ khi đọc theo giờ Việt Nam.

## Nguồn và dữ liệu

[Producer bảng giá](../../../platform/ingest/live_market.py) dùng các adapter của [producer FinObs](../../../platform/ingest/produce.py), danh sách [40 mã được cấu hình](../../../config/symbols.json) và bước kiểm hợp đồng `ContractGate`. Các kết nối chỉ đọc dữ liệu công khai từ sàn, không cần khóa giao dịch hay khóa LLM.

| Nguồn | Kết nối | Dữ liệu đầu phiên |
|---|---|---|
| Binance | [WebSocket trade](../../../platform/ingest/binance_ws.py) | Chờ lệnh khớp mới trên từng mã USDT. |
| Coinbase | [Advanced Trade WebSocket](../../../platform/ingest/coinbase_ws.py) | Giữ nhãn snapshot cho lệnh cũ khi đăng ký. Giá theo USD. |
| Kraken | [WebSocket v2](../../../platform/ingest/kraken_ws.py) | Yêu cầu snapshot khi mở bảng giá. Cấu hình mặc định của producer Kafka giữ nguyên. Giá theo USD. |
| VNStock | [REST Vietcap qua adapter VCI](../../../platform/ingest/vnstock_poll.py) | Lần lấy đầu của từng mã là snapshot. Trong giờ giao dịch, tối đa 60 yêu cầu/phút cho cả 10 mã. Giá theo VND. |

Adapter VNStock theo khung giờ 09:00–11:30 và 13:00–14:45 giờ Việt Nam, thứ Hai đến thứ Sáu. Nếu bắt đầu ngoài phiên, producer thử lấy một lượt cuối cho từng mã rồi chờ phiên kế tiếp trong thời hạn chạy. Lịch chưa loại trừ ngày lễ. Nếu nguồn không trả lệnh mới, không tạo giá thay thế.

## Đọc trạng thái

| Mức | Ý nghĩa |
|---|---|
| API `running` | Producer đang cập nhật tệp. Từng nguồn có thể đang ở trạng thái khác nhau. |
| API `expired` | Bản cập nhật gần nhất cũ hơn 15 giây hoặc lệch về tương lai quá 5 giây. Kiểm tra tiến trình và đồng hồ máy. |
| API `stopped` | Phiên đã kết thúc hoặc quá hạn. |
| API `unavailable` | Tệp chưa có, không đọc được hoặc không khớp cấu trúc 40 mã. |
| Nguồn hoặc mã `live` | Đã nhận được lệnh mới trong 90 giây gần nhất theo giờ sự kiện. Một nguồn có thể có mã ít giao dịch. |
| `snapshot` / `stale` | Chỉ có dữ liệu đầu phiên / đã có giao dịch mới nhưng quá 90 giây kể từ lần khớp gần nhất. |
| `connecting` / `disconnected` | Đang kết nối hoặc chờ lệnh đầu / gặp lỗi kết nối và đang thử lại. |
| `closed` / `stopped` | Ngoài giờ giao dịch của VNStock / phiên producer ngừng hoạt động. |

## Cách tính và giới hạn

- Giá mở và đóng của nến một phút lấy theo thời gian sự kiện UTC. Khi nhiều lệnh cùng mili giây, ID giao dịch dạng số quyết định thứ tự. Giá cao, thấp và tổng khối lượng dùng số thập phân. Nến hiện tại có thể thay đổi. Không sinh nến rỗng hay điền giá khi chưa có giao dịch.
- Mỗi mã giữ tối đa 60 nến thuộc các phút có giao dịch gần nhất, gồm cả snapshot khởi tạo. `trade_count` bằng `live_count` cộng `snapshot_count` trên toàn phiên. Từng nến có số giao dịch và số snapshot riêng. Số giao dịch trên cả phiên có thể lớn hơn tổng các nến còn hiển thị.
- Khử trùng theo 4.096 ID gần nhất của từng mã. Khi mất kết nối hoặc số lệnh mới vượt kích thước trang trả về, vẫn có thể thiếu giao dịch. Bảng giá chỉ phản ánh những lệnh nhận được. Dùng [báo cáo đối soát C2](c2.md) cho kiểm tra độ đầy đủ trên lịch sử.
- Producer xuất tệp `market.json` khoảng hai giây một lần trong `D:\ki1\Big Data\finobs-experiments\live`. [FastAPI](../../../api/live_market.py) đọc tệp đã thay thế nguyên tử và kiểm tra thời hạn. Nếu đặt `FINOBS_LIVE_DIR`, hãy dùng cùng đường dẫn tuyệt đối cho producer và API trước khi khởi động cả hai.
- Phiên này dùng bộ nhớ giới hạn và tệp tổng hợp riêng trên D. Nó không ghi nối tiếp các giao dịch thô, không đẩy dữ liệu vào Kafka thử nghiệm và không sửa các bảng Iceberg hoặc DuckDB. [Chỉ số cục bộ](http://127.0.0.1:18094/metrics) gồm `finobs_demo_live` và `finobs_demo_snapshots` theo nguồn. Đích `producer:8000` trong Prometheus Docker vẫn thuộc về producer Kafka riêng của hệ thống thử nghiệm.

## Kiểm chứng trên máy ngày 15/12/2026

Lúc 10:26:42 giờ Việt Nam, bốn nguồn có 9.186 giao dịch mới và 2.500 lệnh snapshot kể từ lúc khởi động 10:24:27, chưa ghi nhận lỗi hợp đồng. Trong hai lần đọc qua hàm kiểm tra của API cách nhau bảy giây sau đó, Binance tăng 170 giao dịch, Coinbase tăng 58, Kraken tăng 20 và VNStock tăng 2. Đây là kết quả của phiên kiểm tra tại thời điểm đó. Số đếm được đặt lại khi bắt đầu phiên mới.

Bộ kiểm thử ngoại tuyến gồm [kiểm thử producer](../../../tests/test_live_producer.py), adapter Kraken và các đích ghi dữ liệu. Chạy trong môi trường Python của dự án.

```powershell
.\.venv-it\Scripts\python.exe -m unittest tests.test_live_producer tests.test_kraken_adapter tests.test_producer_sinks
```
