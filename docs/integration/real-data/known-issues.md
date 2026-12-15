# Vấn đề cần theo dõi sau kiểm chứng

## Chưa xử lý

| Vấn đề | Ảnh hưởng và bằng chứng | Hành động đề xuất |
|---|---|---|
| Kafka thử nghiệm ghi ngoài volume | [Thư mục log](evidence/disk-kib.json) tăng 25.020 KiB ở `/tmp/kafka-logs`, mount `/var/lib/kafka/data` chỉ 4 KiB. Nếu tạo lại container có thể mất log và làm sai checkpoint. | Giữ nguyên broker hiện tại. Chỉ stop/start khi cần. Trước mở rộng, thiết kế di chuyển có kiểm chứng hoặc tạo broker riêng đặt log trên volume, thử tái tạo broker mới và kiểm offset. |
| RAM, VHDX và file nhỏ | [Tài nguyên](performance-report.md) có lúc chỉ trống 332,6 MiB RAM. Không đủ dự phòng cho dự báo toàn bộ trên C. | Cấp vùng trống riêng, chạy từng lô, đo tăng dung lượng và thời gian commit trước khi mở rộng. |
| Khoảng hở Binance | [20 lần nhảy thời gian](evidence/event-gaps.json), tám phút sự kiện trống và 388.580 ID vắng trong dãy ở mẫu đọc theo giờ nhận. Hở đã có trước khi gửi vào Kafka test. | So với log collector ban đầu và nguồn tham chiếu có thẩm quyền. Không tự backfill, không điền nến 0, không gắn nhãn mất dữ liệu tại Spark. |
| ALG-01 và FT06 | [Thử nghiệm](observability-evaluation.md) bỏ sót cả hai nguồn. Biến thiên Binance lớn. Coinbase có một điểm vượt biên trùng đối chứng. Loại điểm từng bị cảnh báo chưa khắc phục trên mẫu này. | Giữ ngưỡng hiện tại. Đánh giá các ngày có nhãn và chi phí cảnh báo giả trước khi quyết định. Hai nguồn cũng chưa đủ để quy kết duy nhất FT10. |
| Dữ liệu live | [Kiểm tra metric gần hiện tại](evidence/metric-store.json) thất bại do toàn bộ mẫu Binance là null. Producer sàn đã tắt. | Chỉ xác nhận live khi có nguồn liên tục được phép chạy. Không dùng dữ liệu lịch sử để kết luận detector live. |
| OBS-03 trên stack thật | [Checkpoint cũ](../bug-fix-report.md) tham chiếu snapshot Bronze đã hết hạn. Compose thật trong WSL còn thiếu CATALOG_CLIENTS. | Chờ duyệt kế hoạch [khôi phục riêng](full-import-plan.md). Không sửa stack thật trong pilot này. |
| Snapshot mới nhất | [Manifest list hiện hành](evidence/snapshot.json) của 4083171805643766355 bị thiếu. | Duy trì snapshot ghim 194418672198530857. Muốn dùng bản mới hơn cần bộ metadata và manifest đầy đủ đã xác minh lại. |
| Ranh giới lô | Converter chưa qua nửa đêm UTC. Logic kiểm pilot giới hạn theo giờ và mã. Thử lại ở một phút, chưa mô phỏng mọi điểm dừng giữa các commit. | Bổ sung test cho nhiều lô, sự kiện trễ qua biên, trùng giữa batch, gián đoạn và phục hồi từng bước trước mở rộng. |

## Đã khắc phục trong nhánh kiểm chứng

- Tích Decimal bị làm tròn trước khi cộng khiến sai quote_volume và VWAP. [Test trước và sau](evidence/steps.json) tái hiện sai số, [audit](evidence/audit.json) xác nhận giá trị Gold sau sửa.
- Gói đọc toàn bộ JSON tốn RAM. Verify nay đọc tuần tự, giữ tập khóa và phút, replay dùng SQLite tạm. Vẫn cần giới hạn kích thước lô do số khóa duy nhất và bộ đối soát tăng theo dung lượng.
- Cải thiện kiểm tra trước replay, xác nhận hash bằng input PASS, chặn cửa sổ có dữ liệu và marker đã phát. Thêm chờ tổng trade_count và số dòng spread. Đủ số dòng spread vẫn có thể xảy ra trước cập nhật phút cuối, vì vậy cần đối chiếu giá trị và checkpoint sau commit.
- Bước storage yêu cầu audit PASS, đúng topology Kafka, cùng snapshot và không có delete file. Chạy lại phép đọc sau khi bổ sung điều kiện, 75 tệp khớp. Không phát lại gói.
- Manifest converter từng ghi cảnh báo thiếu file cả khi không thiếu. Đã sửa nội dung điều kiện, không sửa provenance hoặc checksum đã đăng ký.
- Đã kiểm lại phép so sau khởi động khi khóa partition dạng số trên client và dạng chuỗi trong báo cáo. [Mọi offset khớp](evidence/post-restart.json) sau khi đồng nhất kiểu khóa.
