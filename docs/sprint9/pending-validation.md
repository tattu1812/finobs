# Những phép đo cần đầu vào bổ sung

> Bảng dưới ghi nhận tình trạng tại thời điểm bàn giao Sprint 9. [Kết quả bổ sung ngày 15/12/2026](../integration/real-data/research-results.md) đã có quan sát C1 trên 12 ngày, C2 hồi cứu trên 10 ngày BTCUSDT và C3 với Groq trên 8 ca tiêm lỗi. M3 trực tiếp cùng phép đo trên đúng 44 sự cố cũ vẫn cần dữ liệu bổ sung.

| Phép đo hoặc thao tác | Trạng thái và nguyên nhân | Điều kiện để thực hiện |
|---|---|---|
| NFR-01, thu liên tục ≥14 ngày | Chưa đo. Capture S6 dùng được khoảng một ngày, snapshot là một thời điểm. | Máy thu đủ dung lượng, heartbeat độc lập, đồng bộ thời gian và nhật ký liên tục cho từng nguồn. |
| RQ1, NFR-03 nhiều ngày biến động | So sánh sơ bộ trên các cửa sổ có sẵn. Thiếu nhiều ngày biến động có nhãn sự kiện thị trường. | Chọn ngày, định nghĩa episode và cố định ngưỡng trên tuning trước khi đánh giá. Thu cả số báo giả/ngày và chênh lệch recall. |
| RQ2, M3 và NFR-04 trên ngày giao dịch đầy đủ | Có thuật toán, fixture và báo cáo mẫu; thiếu cặp stream/file chính thức D+1 khớp ngày trọn vẹn. | Cấp capture, file Binance và checksum cùng ngày. Đối soát từng giờ và từng mã, đếm ngày thiếu báo cáo. |
| Kafka → Bronze, availability, throughput toàn stack | DryRunSink và thời gian cục bộ của detector chỉ bao phủ một phần đường đi. | Máy thử riêng có Kafka, Spark, Iceberg, đồng hồ đồng bộ và tài nguyên để chạy tải. |
| RQ3 trên 44 sự cố capture và 9 ca khó gốc | Archive chỉ lưu thứ hạng heuristic. Thiếu chuỗi metric từng nút để chấm BARO/RCD/hybrid trên đúng các ca đó. Kết quả trên 44 recipe tổng hợp có bảng riêng. | Cấp gói JSONL theo ngày và manifest đúng cửa sổ benchmark (hoặc xuất các cửa sổ tương ứng từ Bronze). Chạy runner với cấu hình S6 đã khóa. |
| Agent thật, M5/M6, thời gian từ incident tới chẩn đoán | `not_run`. Lần chạy được giao loại trừ khóa dịch vụ ngoài; fake provider phục vụ test hợp đồng. | Cấp `FINOBS_LLM_API_KEY` qua biến môi trường; ghi model/version, số lần lặp, chi phí và bằng chứng xác minh. |
| Azure/VM, nghiệm thu triển khai và SLA | Ngoài phạm vi chạy cục bộ. | Cấp máy thử biệt lập, quyền truy cập, cấu hình và ngân sách. |
| Quay video | Nhóm phụ trách thao tác quay. | Chạy `make demo` và quay theo `demo-script.md`. |

File snapshot Bronze là bản sao Iceberg, khác định dạng gói ngày mà FinObs-Bench đọc. Chạy lại benchmark trên capture khác cần xuất từng ngày kèm manifest/checksum rồi chọn cửa sổ phù hợp. [Bàn giao dữ liệu](../sprint6/capture-validation-handoff.md)
