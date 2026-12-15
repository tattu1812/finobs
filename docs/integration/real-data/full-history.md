# Toàn bộ lịch sử Bronze trên dashboard

**Ngày 14/12/2026 đã xử lý 123.535.902/123.535.902 dòng của snapshot ghim `194418672198530857`.** Xem [Market Data](http://127.0.0.1:8501/market_data), [Data Quality](http://127.0.0.1:8501/data_quality), [tổng hợp API](http://127.0.0.1:18091/history/summary) và [số đo đã lưu](evidence/full-history.json).

## Dữ liệu hiển thị

- Chọn **Live API** trong Streamlit để dùng kết nối HTTP. API tại cổng 18091 trả `mode=historical`, `backend=duckdb` cho các truy vấn lịch sử. Khi mở phiên mới bằng script bên dưới, khoảng mặc định là Custom, ngày 05/12/2026 từ 11:00 UTC trong 1 giờ. Đổi thời lượng tới 24 giờ. Nút E2E-2 và các khoảng gần hiện tại nằm ngoài dữ liệu này. Chế độ Historical evidence của UI là bộ bằng chứng thử nghiệm riêng.
- Có nến từ 26/11/2026 07:56 đến 07/12/2026 08:55 UTC, 20 cặp nguồn và mã, 13 tài sản chuẩn hóa. Có thể có phút trống. Giao diện hiện cho chọn BTC, ETH, SOL và XRP. Cả 13 tài sản có trong API. Khi chọn trọn ngày 05/12, BTC có 2.665 nến và 10.373.467 giao dịch.
- Dòng chú thích cố định về Trino trong giao diện thuộc cấu hình tích hợp gốc. Máy đang đọc **DuckDB từ Parquet lịch sử**. Không khởi động Docker, không ghi Kafka, không cập nhật Iceberg, Trino hay PostgreSQL trong lần này. Không sửa checkout của Agent Streamlit. Cổng 18090 của stack test tách biệt với API này.
- API theo hợp đồng [dashboard](../dashboard-api-contract.md) cho các trang `/ohlcv`, `/layers/stats`, `/metrics`, `/alerts` dùng khoảng UTC nửa mở, biên tròn phút, mặc định 05/12 lúc 11–12 UTC, tối đa 24 giờ. `/history/summary` trả tổng toàn snapshot. `/pilots`, `/historical` và `/historical/scenarios` vẫn đọc kết quả pilot một giờ. `/slo` là mục tiêu cấu hình. Từ 15/12/2026, `/incidents` và `/incidents/{id}` nhận cùng khoảng thời gian, nhóm cảnh báo cách nhau tối đa 600 giây theo mã hoặc nguồn và xếp hạng nguyên nhân bằng heuristic trên đồ thị tĩnh. `/pipeline/health` trả `available=false` vì kho lịch sử không có dữ liệu giám sát tiến trình. Dashboard dùng `/layers/stats?rollup=true` để đọc bảng đếm DuckDB đã đối soát, tránh quét lại toàn bộ ba tầng khi mở Tổng quan.
- `/history/quality` tổng hợp 317.675 mẫu mã–phút từ bảng `receipt` cho Binance và Coinbase trên 12 ngày UTC. Mỗi chuỗi bắt đầu ở phút nhận lệnh đầu và kết thúc ở phút nhận lệnh cuối. Tính cả các phút trống giữa hai mốc và bỏ bản ghi khởi tạo. Có 230.494 mẫu với tuổi giao dịch cuối không quá 30 giây (72,56%) và 250.236 mẫu có ít nhất một lệnh mới (78,77%). Hai ngày biên có dữ liệu một phần. Mẫu số tính theo thời gian nhận, khác với việc đối soát từng ID theo thời gian sự kiện trong [C2](c2.md). Tỷ lệ quan sát này không phải kết quả nghiệm thu SLO 14 ngày.

## Đối soát

| Nguồn | Bronze nguồn | Trễ trên 600 giây | Bản dư sau lọc trễ | Silver | Nến phút |
|---|---:|---:|---:|---:|---:|
| Binance | 90.296.287 | 24.890 | 0 | 90.271.397 | 131.336 |
| Coinbase | 33.239.615 | 174.873 | 91.492 | 32.973.250 | 112.786 |
| Tổng | 123.535.902 | 199.763 | 91.492 | 123.244.647 | 244.122 |

1. Kiểm SHA-256 provenance, active index, metadata và manifest list theo profile thư mục đã ghim. Chỉ đọc 52.634 đường dẫn active và kiểm kích thước. Dùng bounds theo event time để chia 589 lô giờ và nguồn. File giao biên được lọc lại theo khoảng nửa mở. Tổng mỗi nguồn khớp manifest. Không kiểm lại JSON Schema đầy đủ cho từng envelope như đường replay.
2. Kiểm tra các trường giá, khối lượng, ID và độ chính xác số trước khi giữ ở DECIMAL(18,8). Lọc trễ rồi lấy lần nhận sớm nhất theo mã và trade ID trong lô, xét offset nếu đồng thời. Kiểm lại khoảng ID theo mã qua các giờ để phát hiện trùng liên lô. Các khoảng ID của các lô đã xử lý không chồng lên nhau. Silver gồm 123.232.414 dòng không gắn cờ snapshot và 12.233 dòng snapshot. Đường dẫn ở máy là `data/history-194418672198530857/`, mỗi JSON theo giờ chỉ đến một Parquet Silver có SHA-256. Dữ liệu máy nằm ngoài Git.
3. Đã sửa lỗi tràn khi nhân hai giá trị DECIMAL(18,8) bằng cách nâng độ rộng trước phép nhân. Cài pytz để đọc thời gian có múi giờ. Hai tệp thử nghiệm dở dang được tách vào vùng báo cáo bỏ qua bởi Git. Kiểm lại 589 lô thành công, tính lại nến từ Silver với sắp xếp theo event time và ID, kiểm tổng số giao dịch và 100.784 spread. Đối chiếu tất cả số lượng qua API theo từng ngày. Đây là kiểm tra nhất quán theo hai lượt tính trong DuckDB, dùng chung hàm làm tròn quote_volume và VWAP.
4. Đối chiếu độc lập 504.727 giao dịch Silver theo cửa sổ nhận BTC của pilot với gói trước đó. Số thiếu, thừa và sai khác ID, thời gian, giá, khối lượng, chiều giao dịch đều bằng 0. Trong **giờ sự kiện** 11–12 UTC, toàn snapshot có 507.870 giao dịch BTC so với 503.376 khi trước đó chỉ chọn gói theo thời gian nhận. Có 4.477 Binance và 17 Coinbase đến từ 12:00 trở đi. Streamlit hiển thị 112 nến của hai nguồn, tám phút Binance vẫn trống.

## Cảnh báo lịch sử

Chạy bộ detector với cấu hình đã đóng băng cho 12 ngày UTC có Silver. Mỗi ngày dùng tối đa 180 phút liền trước để khởi tạo, ngày đầu thiếu lịch sử. Đã xử lý 1.062.269 điểm quan sát, tạo 45.196 cảnh báo luật độ tươi, 5.046 cảnh báo historical_bounds và 494 cảnh báo C1. Z-score không phát cảnh báo. Không có nhãn để đánh giá tỷ lệ cảnh báo sai. Một khoảng gián đoạn có thể kích hoạt nhiều cảnh báo theo phút và mã. Không gửi thông báo ra ngoài.

- Độ tươi, số lượng và p95 độ trễ dùng giờ nhận của Silver đã lọc trễ và bỏ cờ snapshot, với `scope=silver_non_snapshot`. Phút không có mẫu giữ giá trị null cho count và p95. Độ tươi tính đến cuối phút dựa vào lần nhận gần nhất. Không suy ra các metric của toàn bộ raw từ tập đã lọc này.
- Giá đóng và spread tính từ Gold theo giờ sự kiện. So BTCUSDT và BTC-USD theo giá gốc, chưa đổi tỷ giá. Metric có mốc kết thúc phút, nến có mốc bắt đầu phút. Không chạy lại kiểm thử tiêm lỗi, không thay ngưỡng, không kết luận đã sửa FT06.
- `/alerts` trả `status=historical`, dùng bộ lọc trạng thái mặc định của UI để thấy toàn bộ cảnh báo. `/sources/trust` lấy điểm C1 gần nhất có trong cảnh báo từng nguồn của toàn kho lịch sử, không phụ thuộc khung giờ sidebar. Dữ liệu ngoài khoảng đã đánh giá trả 503 khi truy vấn cảnh báo. Kiểm thử Streamlit đã thấy 3 biểu đồ thị trường và 2 biểu đồ chất lượng. Có cảnh báo tương thích NumPy trong phần tô khoảng trống trên đồ thị, không có ngoại lệ khi kiểm thử.

## Thời gian và khởi động lại

Lượt xử lý chính mất 687,28 giây, kiểm và xuất bản mất 75,25 giây, chạy detector khoảng 105,5 giây. Tổng khoảng 14 phút 28 giây cho ba bước, không tính chuẩn bị, thử nghiệm và phát triển mã. Tốc độ đọc và biến đổi khoảng 179.746 dòng/giây. Trong 50 mẫu từ sau khi bắt đầu, RSS cao nhất của tiến trình xử lý là 493 MiB. Silver chiếm 1.918.036.409 byte và DB phục vụ dashboard 29.896.704 byte. Ước tính 71 giờ trước đây dành cho quy trình replay Kafka và kiểm tra toàn trình khác.

**Nếu đã có DB, chỉ cần chạy lệnh mở lại sau khi các tiến trình cũ đã dừng.** Chạy trong worktree `feature/real-data-validation` với môi trường Python riêng. Script khởi chạy ẩn trên loopback, in PID và vị trí log. Các view trong thư mục chạy là bản sao nguyên trạng của dashboard để Streamlit tìm được đường dẫn tương đối. Tham số khởi tạo đặt sẵn thời gian lịch sử cho phiên mới.

```powershell
.\scripts\run-history.ps1 -DashboardRoot "D:\ki1\Big Data\finobs\.claude\worktrees\finobs-streamlit-dashboard-295232"
```

Chỉ khi **xây lại trên worktree mới** có index và provenance đã đăng ký, chạy lần lượt các bước dưới đây, yêu cầu mã thoát 0. Công cụ không ghi đè DB đã xuất bản. Các lô đã có được kiểm checksum khi tiếp tục.

```powershell
$py = ".\.venv-it\Scripts\python.exe"
& $py -m pip install -r requirements-history.txt
& $py -m tools.e2e.bulk_history --all
& $py -m tools.e2e.history_publish
& $py -m tools.e2e.history_signals
& $py -m unittest tests.test_bulk_history
```
