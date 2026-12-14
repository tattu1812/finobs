# Đối chiếu Parquet, Kafka, Iceberg và Trino

**PASS cả 7 dòng [reconcile](evidence/reconcile.json) và kiểm tra [giá trị chi tiết](evidence/audit.json).** Đáp án số lượng được lưu trong [verify](evidence/verify.json) trước khi phát. Đáp án giá trị được tính lại trong Python từ dữ liệu đã so SHA-256 với Parquet. Không dùng kết quả Spark làm đáp án.

## Dữ liệu gốc và Kafka

| Nguồn | Đầu vào | Topic và partition | Offset [đầu, cuối) | Giao thành công | Trùng ID | Bronze | Silver |
|---|---:|---|---|---:|---:|---:|---:|
| BTCUSDT | 281.023 | synth.binance.trade · 0 | [108913, 389936) | 281.023 | 0 | 281.023 | 281.023 |
| BTC-USD | 223.731 | synth.coinbase.trade · 2 | [57681, 281412) | 223.731 | 27 | 223.731 | 223.704 |

[Đầu vào](evidence/input.json) so đa tập SHA-256 nên giữ được cả số lần lặp. [Watermark và callback](evidence/replay.json) xác nhận 504.754 bản ghi, 0 thất bại. Các partition còn lại không tăng, kể cả 1.377 bản ghi DLQ cũ. Consumer đối chiếu đọc đúng dải offset, tắt commit và lưu offset tự động. So khóa theo mã native, thời điểm Kafka, thứ tự, nội dung từng message và số ID trùng. Không thiếu hay thừa.

## Bronze và Silver

- Bronze nhận đủ dữ liệu theo đúng topic, partition, offset. So từng payload, mã gốc, canonical, ID, thời điểm sự kiện, thời điểm nhận và thời điểm Kafka. Không có offset trùng, null ngoài dự kiến hoặc sai khác. Giữ 27 lần trùng nghiệp vụ.
- Silver tính tuổi bằng thời điểm nhận gốc trừ thời điểm sự kiện. Không có dòng trễ quá 600 giây. Khóa lọc trùng là nguồn, mã gốc và trade ID, ưu tiên ingest sớm rồi offset thấp. Điều kiện MERGE còn dùng event_ts. Toàn gói có 504.727 khóa duy nhất, 0 trùng còn lại, 0 null, 0 sai khác. So cả side, price, qty, quote_asset, cờ snapshot, thời gian và nguồn gốc Kafka. Binance dùng BTC-USDT và Coinbase dùng BTC-USD, cùng ánh xạ BTC/USD. Không quy đổi tỷ giá USDT/USD.
- Cả bốn bảng đạt Iceberg v2, tên và kiểu cột đúng. Bronze partition theo nguồn và ngày event_ts, Silver theo ngày event_ts, hai bảng Gold theo ngày minute. Kiểm UUID bảng trước sau trong quá trình chạy. Chỉ lưu schema, partition và snapshot ID trong báo cáo đã lọc. Số dòng tăng toàn bảng bằng đúng số dòng của cửa sổ cô lập.

## Gold theo phút UTC

[Phép tính độc lập](../../../tools/e2e/real_audit.py) dùng Decimal, sắp theo event_ts rồi trade_id, lấy giá đầu và cuối theo thứ tự đó. So min/max giá, tổng qty, tổng số giao dịch và min/max trade_id. Tổng giá nhân số lượng được làm tròn HALF_UP ở 6 chữ số sau dấu thập phân. VWAP dùng tổng chưa làm tròn chia tổng qty rồi làm tròn ở 18 chữ số. So bằng tuyệt đối cho Decimal. Spread so từng giá đóng, trung vị, số nguồn và giá trị double với dung sai 0,000001 điểm cơ bản. Đúng 114/114 nến, 53/53 spread, 0 dòng thiếu và 0 ô sai.

**Lỗi làm tròn đã sửa.** Cách nhân hai DECIMAL(38,18) trước đây trong Spark làm tròn về scale 6 trên từng giao dịch. Test hồi quy trước sửa cho 0,003000 thay vì 0,003001. [Mô phỏng cách tính cũ](evidence/boundaries.json) trên gói thật cho 111 sai khác quote_volume, tối đa 0,000382 và 114 sai khác VWAP, tối đa 0,000182284362989673. Đây là so sánh trên bản tính độc lập. Chỉ phát gói vào stack với mã đã sửa. Spark hiện tách tích chính xác thành phần nguyên và hai phần thập phân cơ số 10^18, dùng SUM phân tán cho từng phần rồi ghép và làm tròn ở cuối. Không gom toàn bộ giao dịch của phút vào danh sách trên executor.

## Hai cách đếm thời gian

| Khoảng sự kiện trên các dòng đã nhận trong một giờ | Bronze | Silver | Nến Binance | Nến Coinbase | Spread |
|---|---:|---:|---:|---:|---:|
| [10:59, 12:00) | 504.754 | 504.727 | 53 | 61 | 53 |
| [11:00, 12:00) | 503.403 | 503.376 | 52 | 60 | 52 |

[Biên sự kiện](evidence/times.json) và [API](evidence/api-window.json) khớp. Có 1.311 Binance và 40 Coinbase thuộc phút 10:59, mốc sớm nhất 10:59:38.644 UTC. Nến 10:59 chỉ là một phần phút. Cuối giờ có thể còn giao dịch nhận sau 12:00 nằm ngoài mẫu. Không tự điền nến cho tám phút trống của Binance.

[Kiểm tra khoảng hở](evidence/event-gaps.json) trên toàn gói cho thấy đủ 60 phút nhận ở từng nguồn nhưng Binance có 20 khoảng nhảy sự kiện trên 60 giây, 388.580 ID vắng trong dãy 669.603 ID nếu giả định ID liên tục. Không có sai lệch so với thời gian giao dịch trong payload Binance. Khoảng lớn nhất 213,217 giây theo sự kiện ứng với 2,112 giây giữa lần nhận. Độ trễ giảm từ 211.372 xuống 267 ms. Coinbase không có ID thiếu trong dãy quan sát. Trung vị / p95 / lớn nhất của độ trễ gói tính bằng ms là 45.871 / 93.700 / 211.372 cho Binance và 258 / 8.119 / 15.787 cho Coinbase. Cần log thu gốc và đối chứng sàn để xác định lý do có khoảng hở. Không suy rộng độ phủ toàn thị trường từ một mẫu theo thời gian nhận.

## Storage và xử lý lại

- [MinIO](evidence/storage.json) đọc trực tiếp 54 Parquet Bronze, 16 Silver, 1 OHLCV và 4 spread. Mọi kích thước, số dòng trong metadata, số dòng lọc và tổng trade_count đều khớp. Không có delete file. Checkpoint Bronze batch 266 bằng watermark cuối trên 12 partition giao dịch. Batch Silver/Gold 188 tham chiếu snapshot Bronze `6578201095673928542`. Kết hợp với số dòng và kiểm tra giá trị để xác nhận đã xử lý hết mẫu.
- [Chạy lại cùng batch](evidence/retry.json) ở catalog Hadoop tạm tách mạng với 17.242 giao dịch thật phút 11:06 UTC, gồm 8 ID trùng. Cả hai lần đều cho 17.234 Silver, 2 nến và 1 spread. So từng dòng bỏ hai thời điểm xử lý silver_ts và updated_at, không đổi giá trị nào. Chưa mô phỏng lỗi giữa các commit hoặc phát lại toàn bộ Kafka.
- [Khởi động lại hai driver test](evidence/post-restart.json) giữ nguyên snapshot, số dòng, watermark, batch và ID broker. Kiểm lại cả 75 file sau khởi động. Lần so watermark thủ công đầu tiên dùng khóa partition kiểu số ở Kafka và kiểu chuỗi ở JSON nên báo khác. Sau chuẩn hóa kiểu khóa, mọi offset bằng nhau. Không thay đổi giá trị so sánh.
