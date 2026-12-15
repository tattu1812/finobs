# C1, C2 và C3 trên dữ liệu thị trường thực

**Bàn giao ngày 15/12/2026.** Vào [Thực nghiệm trên Streamlit](http://127.0.0.1:8502/?view=c1) hoặc [bản dự phòng](http://127.0.0.1:8501/?view=c1). Chọn C1, C2 hoặc C3 và nhấn **Tải JSON** để lấy báo cáo của phép đo đang xem. Mỗi báo cáo đi kèm phiên bản dữ liệu và thông tin kiểm tra đầu vào. Có thể trình bày cả ba kết quả khi chưa bật Groq.

| Phép đo | Phạm vi và kết quả | Giới hạn |
|---|---|---|
| [C1 · Giá liên sàn](c1.md) | 100.784 cặp nến Binance và Coinbase trên 12 ngày UTC. Trong 25 cặp tài sản–phút có dấu hiệu biến động chung, cảnh báo giảm từ 23 xuống 6. Với lỗi một sàn chủ động tạo trên giá thật, tỷ lệ phát hiện tăng từ 68,11% lên 92,39%. | 25 cặp chỉ thuộc 4 thời điểm. Toàn bộ mức giảm 17 cảnh báo đến từ ngày 29/11. Chưa có nhãn độc lập để kết luận về tỷ lệ báo giả. |
| [C2 · Đối soát D+1](c2.md) | 10 ngày BTCUSDT, 27/11–06/12/2026 UTC. Bronze khớp 47.829.104 trên 71.872.580 giao dịch Binance công bố, đạt 66,55%. Thiếu 24.043.476 ID. Không có ID thừa hoặc giao dịch trùng ID nhưng sai giá trị ngoài dung sai. | Chỉ 2/10 ngày khớp đầy đủ. Đối soát hồi cứu chưa xác nhận độ trễ M3 hay lịch phát hành D+1. Kho gốc được giữ nguyên để đưa ra đối chứng. |
| [C3 · Xếp hạng nguyên nhân](c3.md) | Tám ca tiêm lỗi trên cùng một giờ BTC thật, có hai nguồn ứng viên. Heuristic và Hybrid xếp đúng nguồn 7/8 ca, RCD và Groq GPT-OSS-120B đúng 5/8, BARO đúng 4/8. | Các phương pháp biết trước khoảng thời gian điều tra. Khi cần cả tín hiệu đúng và xếp đúng, Groq đạt 3/8 ở lượt chính. Tám ca đảo thứ tự là phép đo lặp. Chưa thể khái quát cho sự cố tự nhiên. |

## Gợi ý trình diễn trong ba phút

1. Mở [C2](http://127.0.0.1:8502/?view=c2) và chọn ô 05/12, cột 11 UTC (18 giờ Việt Nam). Sàn công bố 673.840 giao dịch, Bronze có 284.189. Trong số 389.651 ID thiếu, **72,33% nằm ở các phút vẫn có giao dịch**. Nhìn số phút trống sẽ bỏ sót phần lớn số thiếu trong giờ này.
2. Mở [C1](http://127.0.0.1:8502/?view=c1). Tách kết quả quan sát giá gốc khỏi các can thiệp trên 81 cửa sổ giá. Xem thêm bảng 20–100 bps để thấy mức giảm phụ thuộc cách chọn thời điểm biến động. Các ngưỡng này chỉ dùng chọn mẫu.
3. Mở [C3](http://127.0.0.1:8502/?view=c3). Đối chiếu các ca lệch đồng hồ FT06 với cột phát hiện. Lượt chính Groq xếp đúng cả hai khi được chỉ trước cửa sổ. Bộ phát hiện bỏ sót cả hai. Đảo thứ tự trong dữ liệu công cụ làm đổi hai dự đoán dù tổng số đúng vẫn là 5/8.

## Dữ liệu và cách tái lập

- [Spark Batch, Iceberg và Trino](spark-batch.md) đã xử lý snapshot `194418672198530857` gồm 123.535.902 dòng Bronze, 123.244.647 dòng Silver, 244.122 nến một phút và 100.784 cặp giá Gold. Đó là phạm vi kho đã thu. C2 so với nguồn độc lập để đánh giá phần chưa thu.
- C1 dùng kho DuckDB đã đối soát với Spark cùng các cảnh báo lịch sử. C2 đọc Bronze theo khối và mười ZIP đã kiểm SHA-256, đối chiếu thêm với số giao dịch theo phút của DuckDB. Tổng thời gian ghi nhận cho mười lượt xử lý ngày khoảng 510 giây, tùy trạng thái bộ nhớ đệm. C3 dùng metric của [pilot BTC](observability-evaluation.md) với 504.754 giao dịch chọn theo giờ nhận. C2 nhóm theo giờ sự kiện, chỉ dùng BTCUSDT của Binance.
- [Bốn nguồn](four-markets.md) có trên trang thị trường. Kraken và VNStock có thời gian thu khác và không nằm trong mẫu C1–C3. Trang thị trường cổng 8502 ưu tiên Trino và có thể dùng DuckDB nếu truy vấn lỗi. Các trang thực nghiệm hiển thị báo cáo đã tính của cùng snapshot, không chạy lại mô hình hay truy vấn toàn bộ kho khi mở trang.
- Mỗi tài liệu C1, C2, C3 ở trên có lệnh tái lập riêng. Dùng Python 3.12 và [các thư viện thực nghiệm](../../../requirements-experiments.txt). Lệnh `.\scripts\start-demo.ps1` mở lại môi trường demo đã cài đặt. [Kích hoạt Groq](../../../scripts/enable-demo-llm.ps1) chỉ cần cho yêu cầu điều tra mới bằng LLM. Phiên kích hoạt có hiệu lực ba giờ.
- Các tệp [C1](evidence/real-c1.json), [C2](evidence/real-c2.json) và [C3](evidence/real-c3.json) chứa kết quả tổng hợp. Mã kiểm tra snapshot, cấu trúc và số liệu trước khi hiển thị. ZIP Binance, dữ liệu giao dịch, nội dung hội thoại và khóa API không nằm trong báo cáo.

## Kiểm tra và phạm vi nghiệm thu

| Hạng mục | Kết quả |
|---|---|
| Các phép đo đã nêu | PASS về thực thi. C2 cho thấy dữ liệu thu thiếu. C3 chưa cho thấy Groq vượt Heuristic. |
| Đối chiếu hai API lịch sử | PASS. Tổng quan 40 mã và các nến BTCUSDT, BTC-USD, BTC/USD, FPT lần lượt 360, 360, 6, 20 dòng đều trùng giữa Trino và DuckDB. |
| Kiểm thử liên quan | 133 ca đạt trên Windows. Bốn ca yêu cầu Airflow được chạy riêng trong container tách mạng và đều đạt. Các ca này mô phỏng dịch vụ ngoài. |
| Kiểm tra trình duyệt | Hai cổng 8502 và 8501, màn hình máy tính và điện thoại. Ba tệp tải xuống khớp dữ liệu báo cáo. Đã kiểm tra ô 05/12 lúc 11 UTC, trang điều tra và đường quay về thị trường. |
| Đo trực tiếp M3, thu liên tục 14 ngày, đối soát mọi mã và bộ 44 sự cố gốc | Chưa thực hiện trong phép đo này. [Danh sách nghiệm thu Sprint 9](../../sprint9/pending-validation.md) mô tả phạm vi cũ. |
