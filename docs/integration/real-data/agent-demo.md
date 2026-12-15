# Điều tra AI trên máy demo FinObs

Mở [Điều tra AI](http://127.0.0.1:8502/?view=ai) hoặc [bản dự phòng](http://127.0.0.1:8501/?view=ai). Giao diện chính dùng FastAPI cổng 18092. API cổng 18091 đọc kho tham chiếu. Cách mở lại từ thư mục dự án trên máy đã cài đặt được ghi ở [hướng dẫn bốn nguồn](four-markets.md).

## Trình diễn trong ba phút

1. Chọn **Khoảng trống nến BTC** rồi **Kiểm tra dữ liệu**. Giờ 18–19 ngày 05/12/2026 tại Việt Nam tương ứng 11–12 UTC. Bronze và Silver cùng có 284.189 giao dịch BTCUSDT. Gold có 52 nến, tổng 284.189 giao dịch. Không có dòng Bronze trong tám phút 11:03, 11:07, 11:13, 11:17, 11:37, 11:41, 11:49 và 11:50 UTC. Chưa thể quy lỗi cho Producer hay Binance.
2. Chọn **Đối soát giao dịch BTC** của Coinbase. Trong giờ 09–10 UTC ngày 03/12/2026, Bronze có 364.624 giao dịch BTC-USD, không có dòng trễ, giảm 1.042 bản ghi sau loại trùng. Silver và 58 nến Gold ghi nhận 363.582 giao dịch. Các bộ đếm Bronze và Silver lấy từ bản tham chiếu DuckDB. API so khớp số lệnh từng phút với Gold trên Trino/Iceberg. Nếu Trino không phản hồi, giao diện ghi rõ nguồn dự phòng.
3. Chọn **Cảnh báo hợp đồng dữ liệu**. Trên cụm tích hợp, PostgreSQL có 178 và 28 vi phạm thử nghiệm trong hai phút từ 14:00 UTC ngày 13/12. Agent đối chiếu cảnh báo với metric, đọc đồ thị Marquez của cụm thử nghiệm và schema Binance trong dự án. Cửa sổ này tách biệt với hai giờ BTC trong kho lịch sử. Không suy diễn sự cố trên sàn từ bài thử.
4. Chọn **Lỗi schema Binance** để phát lại bản ghi Groq v1.2. Đây là dữ liệu mô phỏng có nhãn. Ba trích dẫn đã khớp. Lệnh đọc schema trong bản ghi gốc từng thất bại nên UI vẫn báo thiếu một phần dữ liệu. Bản ghi gốc nằm trong thư mục cục bộ reports/integration/llm, không đi kèm Git.
5. Mở **So sánh RCA** để xem [benchmark](agent-benchmark.md). Kết quả trên một sự cố có gợi ý nguồn không đại diện cho hiệu quả thực tế.

## Gọi Groq trực tiếp

Dùng khóa mới của tài khoản có hạn mức miễn phí. Thu hồi khóa đã lộ trước khi chạy. Tại PowerShell trong thư mục dự án, chạy lệnh sau. Script đọc FINOBS_LLM_API_KEY trong phiên hiện tại, hoặc hỏi khóa qua ô nhập ẩn nếu chưa có biến. Không đặt khóa trong dòng lệnh.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\enable-demo-llm.ps1
```

Tải lại trang và chọn **Điều tra bằng AI** trên một trong ba ca đầu. Kiểm tra trạng thái, mô hình, công cụ và các đường dẫn bằng chứng. Chế độ này gửi cho Groq thông tin ca và các trường tổng hợp theo phạm vi đã chọn. Không gửi từng giao dịch, thông tin kết nối hay khóa trong prompt. Phiên có tối đa 5 bước, kiểm tra ngân sách 16.000 token trước mỗi bước, thời gian chờ Agent 150 giây. Mã 429 được xử lý theo Retry-After hoặc chờ tăng dần. Không nhấn nhiều lần khi đang chờ. Nếu không đủ hạn mức, dùng **Kiểm tra dữ liệu** hoặc phát lại S002.

Khóa được mã hóa bằng Windows DPAPI cho tài khoản hiện tại trong reports/integration/llm/groq.dpapi, được Git bỏ qua. API chỉ chấp nhận dùng trong 3 giờ. Tệp mã hóa vẫn nằm trên đĩa cho đến khi xóa. Lệnh sau xóa bản dùng cho dashboard, không thu hồi khóa tại Groq và không xóa biến trong PowerShell.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\enable-demo-llm.ps1 -Disable
```

## Kiểm tra vận hành

- Dùng `.\.venv-it\Scripts\python.exe dashboards/market_demo/services.py` để kiểm tra 14 địa chỉ. Prometheus có thể báo 8/9 khi Producer bị tắt trong môi trường tích hợp. Hai job Spark chạy chờ dữ liệu. Lịch tự động Airflow tắt.
- Dùng `.\.venv-it\Scripts\python.exe -m unittest tests.test_demo_ai tests.test_market_ai_ui tests.test_market_demo tests.test_react_agent tests.test_agent_s6 tests.test_agent_tools tests.test_readonly_tools tests.test_s9_methods tests.test_agent_benchmark` để kiểm tra logic ngoại tuyến. Kiểm thử kết nối LLM dùng câu trả lời giả lập. Việc chạy bằng API thật cần khóa của người vận hành.
- Trên laptop này, data/history-194418672198530857 là junction tới `D:\ki1\Big Data\finobs-history-194418672198530857`. Tệp SHA-256 cùng tên có đuôi .sha256.json ở thư mục cha trên ổ D ghi nhận 1.191 tệp. Giữ nguyên cả đích và đường dẫn liên kết. Không xóa thư mục dữ liệu để giải phóng ổ C.
- Các dịch vụ chỉ phục vụ demo máy cá nhân. Không mở cổng API ra mạng công cộng. Không bật các thao tác tự sửa dữ liệu. Chỉ số verified xác nhận trích dẫn tồn tại, không xác nhận quan hệ nhân quả.
