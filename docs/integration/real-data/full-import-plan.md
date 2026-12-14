# Đề xuất mở rộng sau pilot

**Chưa sẵn sàng nhập toàn bộ. Chưa chạy 6 giờ, 24 giờ, nhiều ngày hoặc toàn snapshot.** Đề xuất mốc tiếp theo là 6 giờ BTC ở môi trường tách riêng sau khi được duyệt. Việc kiểm chứng dữ liệu một giờ đạt. Chất lượng nguồn, khả năng phục hồi và phát hiện lệch đồng hồ vẫn cần đánh giá.

## Quy mô dự kiến

Đọc [bounds của active index](evidence/index-windows.json) theo ingest_time. Cận dưới cộng số bản ghi các tệp nằm trọn cửa sổ, cận trên cộng mọi tệp giao cửa sổ, chưa lọc mã. Công thức dự báo dùng cận trên chia 504.754 rồi nhân [chi phí pilot](performance-report.md). Tính thời gian tuần tự ở tốc độ 483,2 bản ghi/giây kèm các bước đối soát. Dòng toàn bộ dùng đúng summary snapshot ghim.

| Phạm vi UTC | File | Cận số bản ghi mọi mã | Giờ | Kafka MiB | Bronze / Silver / Gold active MiB | Tổng du MiB |
|---|---:|---:|---:|---:|---:|---:|
| 05/12 11–17 | 536 | 4.610.672–4.644.241 | 2,67 | 225 | 109 / 67 / 0,23 | 523 |
| 05/12 cả ngày | 2.202 | 16.585.877–16.604.088 | 9,54 | 804 | 391 / 239 / 0,82 | 1.868 |
| 03/12 đến trước 06/12 | 6.983 | 49.649.121–49.654.763 | 28,54 | 2.404 | 1.170 / 716 / 2,46 | 5.587 |
| Toàn snapshot | 52.634 | 123.535.902 | 71,01 | 5.980 | 2.911 / 1.782 / 6,13 | 13.899 |

- Nếu chỉ lấy hai mã BTC với mật độ đúng như giờ mẫu, 6 giờ khoảng 3,03 triệu dòng và 1,74 giờ, 24 giờ khoảng 12,11 triệu và 6,96 giờ, 72 giờ khoảng 36,34 triệu và 20,89 giờ. Cần đếm lại thực tế. Giá trị cận trên là cận về số dòng theo index, không bảo đảm cận trên về thời gian.
- Gửi riêng Kafka toàn tập khoảng 18,22 giờ. Toàn bộ luồng mất khoảng 71 giờ ở tốc độ đã đo, khoảng 101 giờ nếu tốc độ giảm 30%. Chưa tính thời gian dừng, xử lý sai lệch, compaction hay benchmark. Các bảng tăng kích thước sẽ tác động đến tốc độ quét và MERGE. Gold phụ thuộc số mã và số phút có giao dịch nên phép nhân theo số dòng có độ bất định lớn.
- Dự báo toàn bộ khoảng 55,47 GiB payload chưa nén, 5,84 GiB log Kafka nếu giữ cùng độ nén và không hết hạn, 13,57 GiB tổng tăng thư mục Kafka, warehouse và catalog, cộng khoảng 1,89 GiB nếu giữ mọi gói gzip. Nếu VHDX tăng theo mẫu, riêng VHDX có thể tăng 22,94 GiB. Hai số đo gồm nhiều thành phần trùng nhau. Máy chỉ còn khoảng 17 GiB trên C và từng chỉ còn 333 MiB RAM trống. Đề xuất dành ít nhất 40–60 GiB trống trên ổ dành riêng cho tải lớn, cấp thêm nếu cần giữ bản song song, kiểm lại bằng mốc 6 giờ. Đây là dự phòng vận hành, chưa phải mức tối thiểu đã kiểm chứng.
- Trên máy hiện tại chỉ nên chạy từng cửa sổ một, một workload Spark nặng, không bật thêm Ops trong lúc nhập. Giới hạn bộ nhớ theo lượng dòng mỗi lô, tách benchmark ra khỏi tải nạp. Đo RAM, dung lượng tạm, checkpoint, số file, thời gian commit, lỗi catalog và lag theo từng lô. Đề xuất tạm dừng nếu RAM trống dưới 1 GiB kéo dài, không đủ đĩa cho hai lô tiếp theo và rollback, có OOM hoặc lag không giảm sau khi dừng phát.

## Nguồn, đích và checkpoint

**Không cần restore cả stack** để đọc tập Bronze đã ghim. Đọc index và Parquet chỉ đọc đủ cho converter. Không dùng toàn bộ thư mục như một tập active, không đăng ký thẳng metadata hiện hành thiếu manifest list. Nếu mục tiêu chỉ là phân tích lịch sử, có thể duyệt thử nghiệm riêng đọc các tệp active vào bảng Iceberg mới, giữ provenance và đối soát với replay. Cách này cần benchmark khác và không kiểm chứng đường Kafka.

Với replay, tạo project mới có network, broker và volume riêng, Kafka log đặt trong volume thật, thử ghi rồi kiểm tra sau khi tái tạo broker **mới** trước khi nạp. Không tái tạo broker finobs-it hiện tại. Tách bucket, REST catalog, PostgreSQL, warehouse và đường dẫn checkpoint theo lần nhập. Dùng một client catalog khi còn dùng SQLite. Đánh giá catalog dùng PostgreSQL qua thử tải commit trước khi chọn cho nhiều luồng ghi. Không dùng volume `finobs_*` hoặc `finobs-it_*`.

## Các mốc đề xuất và cách phục hồi

1. **Chuẩn bị.** Mở rộng có test phần giới hạn BTC một giờ trong audit, converter hiện từ chối hai ngày UTC khác nhau kể cả điểm cuối đúng 00:00. Hỗ trợ cửa sổ nửa mở, file giao biên, thời gian nhận lệch ngày sự kiện, mã thiếu ánh xạ và nguồn có snapshot. Giữ kiểm tra profile, hash, contract và namespace. Cửa sổ cùng ngày có thể dùng chung phút sự kiện với lô trước. Cần đối chiếu theo delta offset và tính lại các phút bị ảnh hưởng từ hợp các lô, không tắt điều kiện cửa sổ rỗng của pilot này.
2. **6 giờ BTC.** Chạy sáu lô tuần tự, kiểm soát ngắt giữa lô, bản trùng qua hai lô và khởi động lại checkpoint. Đối chiếu mọi bước, kể cả giá trị Decimal và spread. Đo số file nhỏ, thời gian commit và tài nguyên. Phân tích khoảng hở Binance, mở rộng đối chứng FT06 trước bất kỳ thay đổi detector nào.
3. **24 giờ rồi 72 giờ.** Sau khi duyệt từng mốc, kiểm biên nửa đêm, các mã tiếp theo, trễ, trùng, schema và checkpoint qua ngày. Đo lại trên dữ liệu nhiều mã trước khi duyệt toàn bộ. Lập lịch compaction theo partition đã đóng, xác minh trước và sau bằng số liệu nghiệp vụ. Bảo lưu snapshot cần cho reader và rollback. Không expire snapshot khi còn checkpoint phụ thuộc.
4. **Theo dõi tiến độ.** Khóa lô bằng ID snapshot, khoảng nhận, danh sách mã, hash manifest và phiên bản mã. Ghi trạng thái từ đã kiểm đầu vào, đang phát, đã nhận callback, đã commit ở từng tầng đến đã đối soát. Lưu watermark đầu cuối mỗi partition, batch, hash và snapshot ID từng bảng. Chỉ bỏ qua lô đã khớp toàn bộ. Idempotence của producer không loại bản phát lại sau khi đổi phiên.
5. **Resume.** Nếu đã phát đủ nhưng Spark chậm, tiếp tục từ checkpoint. Khi trạng thái gửi chưa rõ, dừng, so dãy offset và hash theo partition với thứ tự nguồn, chỉ phát phần dư khi chứng minh được biên liên tục. Nếu không thể chứng minh, cô lập lần thử và dựng đích mới sau phê duyệt. Không dùng khử trùng Silver để che bản trùng Bronze. Điều kiện chuyển mốc là 0 sai khác ngoài quy tắc đã công bố, lag về 0, checkpoint dùng lại được, đủ tài nguyên và các ngoại lệ nguồn đã được đánh giá.
6. **Rollback.** Giữ nguyên đích trước và chưa cho ứng dụng dùng bản nhập khi chưa đạt. Nếu lỗi, dừng phát, ghi bằng chứng, giữ nguyên lô lỗi. Khi đã chuyển người đọc sang bản mới, trả cấu hình đọc về bộ bảng đã kiểm trước đó. Cần chuyển nhất quán nhiều bảng, vì snapshot của từng bảng không tạo một giao dịch xuyên cả hệ thống.

## OBS-03 và stack thật

[Hồ sơ sự cố](../bug-fix-report.md) ghi nhận snapshot Bronze `8150980941430118802` mà checkpoint Silver/Gold yêu cầu đã hết hạn theo chính sách 7 ngày. Việc nhập vào môi trường riêng không cần sửa stack thật. Khôi phục stack thật là quyết định riêng.

Sau phê duyệt, kiểm lại Compose WSL, áp dụng `CATALOG_CLIENTS=1` nếu còn dùng SQLite, lưu bản sao trạng thái và checkpoint, xác định snapshot Bronze còn đọc được và khoảng thiếu so với Silver/Gold. Dựng bảng song song cho khoảng thiếu kèm biên trễ và phút giao nhau, kiểm lại trước khi chuyển. Tạo checkpoint mới ở đường dẫn riêng với điểm bắt đầu kiểm chứng được từ Bronze thật. Không thay ID snapshot ghi trong checkpoint cũ và không dùng ID của bản laptop cho catalog thật. Thử dừng, chạy tiếp và so giá trị trước chuyển đọc. Giữ snapshot lâu hơn thời gian nghỉ tối đa cộng biên phục hồi, cảnh báo khi reader sắp mất snapshot tham chiếu.
