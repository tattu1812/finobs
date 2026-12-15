# Demo bốn nguồn trên laptop

Mở [FinObs](http://127.0.0.1:8502/) hoặc [bản dự phòng](http://127.0.0.1:8501/). Hai trang dùng chung giao diện Streamlit và hai API độc lập. Kiểm tra tên bộ máy truy vấn ở góc trên. Tab Thị trường hiển thị các khoảng lịch sử theo giờ Việt Nam. [Tab Trực tiếp](http://127.0.0.1:8502/?view=live) hiển thị dữ liệu của [phiên thu riêng](live-markets.md), cập nhật sau mỗi ba giây. Kết quả của kho 12 ngày được giữ riêng.

| Nguồn | Mã | Giao dịch dùng để tính nến | Phạm vi tại Việt Nam | Đơn vị giá |
| --- | ---: | ---: | --- | --- |
| Binance | 10 | 90.271.397 | 26/11–07/12/2026 | USDT |
| Coinbase | 10 | 32.973.250 | 26/11–07/12/2026 | USD |
| Kraken | 10 | 951 | 11/12–14/12/2026, tùy mã | USD |
| VNStock qua VCI | 10 | 11.334 | 14/12/2026, tùy mã | VND |

**123.256.932 giao dịch** gồm 123.244.647 giao dịch Silver của [kho lịch sử](spark-batch.md) và 12.285 giao dịch riêng biệt của [hai nguồn bổ sung](kraken-vnstock.md). Số 123.535.902 ở Bronze là lượng đầu vào trước khi lọc trễ và loại trùng của hai nguồn cũ. Không cộng lại Bronze vào kết quả. Lượt ghi trực tiếp Kraken và VCI kéo dài 5 phút, có lấy thêm lịch sử từ sàn. Không dùng chênh lệch giá khác ngày để phân tích spread.

## Thao tác trình diễn

1. Nhấn từng thẻ nguồn để đổi sàn. Bên phải là 10 mã và biến động từ giá đóng cửa đầu đến cuối trong tối đa 20 nến gần nhất có giao dịch. Đồ thị nhỏ trên thẻ nguồn dùng BTC hoặc FPT.
2. Chọn Binance rồi **Xem giờ BTC 05/12** để xem 52 nến của giờ 11–12 UTC. Coinbase cùng giờ có 60 nến. Tổng cộng 507.870 giao dịch. Biểu đồ giá dùng giá mở cửa đầu và giá đóng cửa cuối của các nến đang xem để tính phần trăm.
3. Chọn Kraken rồi BTC/USD để xem 404 giao dịch. BAND/USD, CELR/USD và CTSI/USD chỉ có snapshot. Chọn VNStock rồi FPT để xem 1.231 giao dịch. Hàng giá là từng phút có lệnh, khoảng trống được thu gọn. Chạm hoặc rê chuột lên biểu đồ để xem OHLC và khối lượng, đổi múi giờ hoặc xuất CSV có timestamp UTC.
4. **Nguồn dữ liệu** hiển thị mốc đầu cuối và số bản ghi của từng mã. **Hệ thống → Kiểm tra dịch vụ** kiểm tra 14 dịch vụ nội bộ và bộ thu trực tiếp. Mở [Phân tích nâng cao](http://127.0.0.1:8502/?classic=1) để xem giao diện tiếng Việt với các chỉ số, sự cố và chất lượng lịch sử. Khoảng mặc định là 18–19 giờ ngày 05/12/2026 tại Việt Nam. Mục **Mục tiêu dịch vụ** hiển thị cả [kết quả 12 ngày](full-history.md) và khoảng đang chọn.
5. Chọn **Thực nghiệm** để xem [C1, C2 và C3](research-results.md). Trong C2, chọn ô ở cột 11, hàng 05/12 của biểu đồ theo giờ UTC. Dùng **Tải JSON** ở mỗi trang để lấy số liệu đối chiếu. Báo cáo C3 đã lưu có thể mở khi phiên Groq hết hạn.

## Khởi động lại môi trường đã cài đặt

Trong PowerShell ở thư mục worktree `D:\ki1\Big Data\finobs-real-data`, chạy `.\scripts\start-demo.ps1 -Live` để mở hệ thống cùng phiên thu. Bỏ `-Live` nếu chỉ cần khởi động các dịch vụ. Nếu chỉ cần thị trường, dùng `.\scripts\start-demo.ps1 -MarketsOnly` để bỏ qua việc bật các dịch vụ kiểm thử khác. Không dừng các tiến trình đang chạy. Script dùng container có sẵn, cần ổ D chứa đúng kho MinIO batch. Tham số `-DashboardRoot` trỏ đến checkout có `streamlit_app` và `.venv-streamlit`. Không xóa các volume hoặc thư mục dữ liệu. Đĩa hệ thống còn ít chỗ, nên kiểm tra trước khi chạy thêm workload.

- Cổng 8502 đọc [FastAPI 18092](http://127.0.0.1:18092/docs) với Trino cổng 18083 và Iceberg. Cổng 8501 đọc [FastAPI 18091](http://127.0.0.1:18091/docs) với DuckDB và Parquet đã kiểm tra checksum. Giao diện bốn nguồn nằm trong `dashboards/market_demo`, bật bằng `-FourSources` khi dùng `scripts/run-history.ps1`.
- Stack kiểm thử `finobs-it` có Kafka, Spark Streaming, kho Iceberg/Trino riêng, giám sát, Airflow và Marquez. Không dùng các topic thử nghiệm làm nguồn giá của dashboard. Hai job streaming có thể ở trạng thái chờ. Prometheus có 8/9 đích phản hồi khi producer trực tiếp bị khóa. Lịch Airflow tự động đã tắt. Cảnh báo đi đến bộ nhận cục bộ. Không khởi động production `finobs` trong WSL.
- Khi triển khai trên máy này, hai dịch vụ Airflow và Grafana dùng `infra/docker-compose.it-demo.yml` chồng lên hai tệp Compose test. Thư mục DAG chỉ đọc từ worktree hiện tại. Kafka dùng container và offset hiện có.
- Ngày 14/12/2026 đã kiểm tra 40 mã, 3.474 nến giữa hai backend (toàn bộ Kraken, VNStock và 120 nến gần nhất cho mỗi mã Binance, Coinbase), đổi nguồn, tải CSV, chuyển kiểu đồ thị, kiểm tra dịch vụ và bố cục 1366×768, 1440×940, 390×860. Trang gốc của mỗi cổng là đường dẫn khuyến nghị.
