# Đánh giá observability trên gói BTC một giờ

**Kết quả hồi cứu đạt 10/12 ca. FT06 không tạo thêm cảnh báo độ trễ trên cả hai sàn.** Benchmark kết thúc với mã 1 sau 329,928 giây và tạo đủ 5.766 dòng metric. SHA-256 của các tệp trong gói trước và sau giống nhau. Đỉnh bộ nhớ làm việc đo được khoảng 382,6 MiB cho tiến trình Python, lấy mẫu 15 giây, tách khỏi Docker. Xem [báo cáo tóm tắt](evidence/historical-summary.json) và [chỉ số chẩn đoán](evidence/historical-diagnostics.json).

## Phạm vi kết luận

| Phép kiểm | Đồng hồ | Cách đọc kết quả |
|---|---|---|
| Đúng dữ liệu lịch sử | Gói lấy theo `ingest_time` gốc. Nến tính theo `event_ts` | [Đối soát pilot](reconciliation-report.md) kiểm Kafka, Iceberg và Gold qua Trino. |
| Giám sát đang chạy | Thời gian máy ở thời điểm chạy | Collector tìm tệp raw gần hiện tại và truy vấn bảng. Runner mặc định nhìn lại 180 phút, chấm 10 phút cuối. Phát lại qua Kafka với thời điểm cũ không cung cấp tín hiệu live tương ứng về ngày 05/12. |
| Đánh giá detector lịch sử | Cuối phút UTC theo `event_time` | Benchmark offline đọc gói đã chuyển đổi, tính lại metric trên bản đối chứng và từng bản tiêm lỗi. Không ghi PostgreSQL, không gửi Kafka, Telegram hoặc LLM. |

`evaluation/bench/pilot_historical.py` kiểm metadata, SHA-256 của hai tệp gzip, nguồn, mã, contract, số lượng và thứ tự theo thời gian nhận. Các hash của manifest, profile, index, cấu hình detector và nhóm sự cố ở [evidence](evidence/historical-summary.json). Gói nguồn giữ nguyên. Trong RAM, gỡ các bản có `transport.is_snapshot=true` và các giao dịch có thời gian sự kiện ngoài [11:00, 12:00) UTC ngày 05/12/2026. Bản ghi chậm qua biên giờ có thể bị thiếu do gói được cắt theo thời gian nhận.

Chia 60 phút theo thời điểm sự kiện, giữ thứ tự nhận khi phát hiện trùng và đảo ID. Chốt giá theo cặp (thời điểm sự kiện, ID giao dịch) lớn nhất. Bộ tính metric dùng `float` cho detector. Số thập phân chính xác được kiểm ở bước đối soát Gold riêng. Mốc metric từ 11:01 đến 12:00 UTC. Dùng 40 phút đầu để khởi tạo, chỉ tính cảnh báo trong 20 phút sau. Phút 11:40 là mốc kết thúc khởi tạo. Cửa sổ ngắn hơn lịch sử tối đa của Z-score và C1. Bản đối chứng dùng dữ liệu thật chưa tiêm lỗi. Cảnh báo nền chưa có nhãn đúng sai.

### Kiểm tra kho metric đang chạy

Ca `MetricStoreIntegrationTest.test_live_trade_count` chạy riêng với kho PostgreSQL test trả mã 1. Truy vấn đúng schema, bốn chuỗi Binance đều không có giá trị khác null. [Kiểm tra chéo](evidence/metric-store.json) từ 00:18:06 đến trước 00:48:06 UTC ngày 14/12 cho 116 điểm `source_unavailable` qua HTTP, còn truy vấn cửa sổ test cũ có 116 giá trị hợp lệ. [Collector](../../../observability/collectors/run_loop.py) chọn tệp raw theo thời gian máy và đánh dấu nguồn không có giao dịch trong phút. Producer sàn đang tắt, pilot gửi Kafka giữ mốc gốc. Không ghi đè thời gian nhận hoặc chèn điểm giả vào metric store. Việc đọc được báo cáo lịch sử qua API không đáp ứng điều kiện test live này.

## Dữ liệu đối chứng

| Chỉ số | Binance BTCUSDT | Coinbase BTC-USD |
|---|---:|---:|
| Số bản ghi đã kiểm tra | 281.023 | 223.731 |
| Cờ snapshot | 0 | 0 |
| Ngoài giờ sự kiện, đều thuộc phút 10:59 | 1.311 | 40 |
| Trùng event_id trong giờ | 0 | 27 |
| Giao dịch duy nhất trong giờ | 279.712 | 223.664 |
| Phút có giao dịch | 52/60 | 60/60 |
| ID thiếu giữa hai đầu dãy | 388.580 | 0 |
| ID đảo sau hơn hai giây | 0 | 0 |
| Vi phạm contract / giá null | 0 / 0 | 0 / 0 |
| Tuổi giao dịch lớn nhất ở cuối phút | 166,047 giây | 0,332 giây |
| Khoảng p95 độ trễ theo từng phút có giao dịch | 229–209.745 ms | 301–14.661 ms |
| Khoảng điểm trust, 51 mẫu có đủ tín hiệu mỗi sàn | 0,348835–0,999749 | 0,348835–0,999749 |

**Độ phủ của nguồn.** Binance có 20 khoảng nhảy ID. Tỷ lệ ID quan sát trong đoạn từ ID nhỏ nhất đến lớn nhất là 279.712 / 668.292 ≈ 41,85%, với giả thiết ID tăng liên tục theo mã. Coinbase đạt 100% trên đoạn của mình. Đây là kiểm tra nội bộ của mẫu đã thu. Chưa có số liệu độc lập từ sàn để xác nhận tổng giao dịch đúng theo giờ. Không gán các khoảng hở này cho Kafka hoặc Silver. [Bằng chứng về khoảng hở](evidence/event-gaps.json) ghi nhận khoảng dài nhất 213,217 giây giữa hai thời điểm sự kiện nhưng chỉ 2,112 giây giữa hai lần nhận. Trong đó có 72.184 ID không xuất hiện và độ trễ giảm từ 211.372 xuống 267 ms. Hiện chưa đủ log thu ban đầu để xác định cơ chế gây mất đoạn.

**Độ tươi và độ trễ.** [Cả 60 phút nhận đều có dữ liệu](evidence/boundaries.json) ở mỗi sàn. Các phút sự kiện trống của Binance bắt đầu lúc 11:03, 11:07, 11:13, 11:17, 11:37, 11:41, 11:49 và 11:50 UTC. Tuổi giao dịch đo tại cuối từng phút bằng mốc đóng trừ thời gian sự kiện gần nhất. Trong khoảng trống dài nhất, mốc 11:51 mới đạt 166,047 giây và mốc 11:52 đã có giao dịch mới. Rule > 180 giây không bắt trọn khoảng trống này. p95 là phân vị gần nhất của thời gian nhận trừ thời gian sự kiện sau khi bỏ trùng. Phút trống không có p95 hay giá đóng, không điền số 0.

**Tín hiệu nền.** Trong 20 phút chấm, có 7 cảnh báo thiếu ID Binance, 4 cảnh báo p95 Coinbase và 2 cảnh báo C1 chia đều hai sàn. Tổng 13 cảnh báo. Tất cả 27 bản trùng Coinbase được đếm trước khi bỏ trùng. Không có cảnh báo mới về số bản trùng trên đối chứng trong cửa sổ chấm. Không thể suy ra tỷ lệ báo giả từ một giờ chưa gán nhãn.

## Thử nghiệm tiêm lỗi độc lập

Tạo một bản dẫn xuất riêng cho mỗi cặp loại lỗi và nguồn. `evaluation/injector/injector_v2.py` chạy dry-run, seed 37, intensity 0,5. Chỉ chọn bản ghi có `ingest_time` gốc từ 11:45 đến trước 11:50 UTC trên một nguồn. Không sửa `event_time`. Không gộp thay đổi của hai lần thử.

| Ca | Thay đổi | Điều kiện để được tính là phát hiện |
|---|---|---|
| FT01 | Bỏ tất cả giao dịch trong đoạn | Rule báo tuổi giao dịch > 180 giây |
| FT02 | Bỏ ngẫu nhiên từng giao dịch với xác suất 0,5 | Rule báo thiếu ID > 0 |
| FT03 | Sao thêm một bản với xác suất 0,5 | Rule báo > 5 bản trùng trong phút |
| FT06 | Giảm thời gian nhận 3.000 ms trên bản sao | `historical_bounds` báo p95 độ trễ ngoài biên |
| FT07 | Đổi tên trường giá, đếm vi phạm trước khi loại bản ghi | Rule báo ít nhất một vi phạm schema |
| FT10 | Tăng giá 2,5%, giữ kiểu chuỗi theo sàn | C1 báo `close_price` và quy về đúng nguồn đã tiêm |

Mỗi ca cần ít nhất một cảnh báo mới khớp đúng nguồn, mã, detector, metric và mốc cuối phút trong (11:45, 11:50]. Loại khỏi điểm số các cảnh báo đã có cùng khóa với nhóm đối chứng. Có thể có cảnh báo liên đới sau thời gian tiêm. Mốc đầu tiên trong bảng là thời gian dữ liệu, không đo độ trễ xử lý thật. Với hai sàn, C1 luôn đánh dấu quy kết nguồn là `ambiguous`. Chênh lệch BTCUSDT và BTC-USD cũng gồm ảnh hưởng USDT/USD.

| Ca | Binance, bản ghi tác động | Mới / khớp | Đầu tiên UTC | Coinbase, bản ghi tác động | Mới / khớp | Đầu tiên UTC |
|---|---:|---:|---|---:|---:|---|
| FT01 | 19.839 | 2 / 1 | 11:48 | 21.660 | 3 / 2 | 11:48 |
| FT02 | 9.910 | 3 / 3 | 11:46 | 10.846 | 6 / 5 | 11:46 |
| FT03 | 9.910 | 5 / 4 | 11:46 | 10.846 | 5 / 5 | 11:46 |
| FT06 | 19.839 | 0 / 0 | FAIL | 21.660 | 0 / 0 | FAIL |
| FT07 | 19.839 | 7 / 4 | 11:46 | 21.660 | 9 / 5 | 11:46 |
| FT10 | 19.839 | 4 / 3 | 11:46 | 21.660 | 4 / 3 | 11:46 |

Số cảnh báo mới tính trên cả 20 phút, gồm các metric phụ. Ví dụ, loại bản sai schema ở FT07 còn gây cảnh báo độ tươi và thiếu ID. Cửa sổ tiêm theo thời gian nhận có thể tác động tới phút sự kiện trước 11:45, hoặc bỏ qua các giao dịch nhận trễ sau 11:50. Không chấm các cảnh báo ngoài khoảng quy định. FT02 kiểm chứng luật hở ID. Chưa đo được recall riêng của Z-score cho khối lượng.

**Nhất quán và trust.** Cả sáu cảnh báo FT10 khớp đều mang phân loại `ambiguous`. Ở mốc 11:46, điểm trust của nguồn được tiêm giảm từ 0,964344 xuống 0,486521 trong thử nghiệm Binance và từ 0,968420 xuống 0,482431 trong thử nghiệm Coinbase. Điểm dựa trên phần dư lợi suất và xác suất thay đổi. Với hai nguồn, tín hiệu có thể đối xứng. Do đó không thể nhận dạng chắc chắn sàn sai từ riêng trust hay chênh lệch giá.

**Gộp và RCA.** `group_alerts` gộp bắc cầu nếu chênh lệch từng cặp không quá 600 giây và cùng nguồn hoặc cùng mã. Đối chứng có hai nhóm, gồm 8 cảnh báo Binance (11:43–11:59) và 5 Coinbase (11:49–11:52). Mỗi biến thể cũng có hai nhóm, bao gồm cả tín hiệu nền. Xếp hạng heuristic, BARO, RCD và hybrid dùng lineage tĩnh, với dữ liệu tối đa đến năm phút sau khi nhóm kết thúc. Chấm hybrid theo nhóm chứa cảnh báo khớp đầu tiên, chia điểm nếu đồng hạng, 0 khi không có cảnh báo khớp. Hạng 1 trùng nguồn đã tiêm ở 10/10 ca phát hiện, tổng 10/12 khi tính cả bỏ sót. Cả hai nhóm nền vốn đã xếp nguồn tương ứng lên đầu. Kết quả không xác nhận năng lực phân biệt nguyên nhân liên tầng hay suy luận online.

## ALG-01 và nguy cơ nền bị nhiễm

[Checkpoint synthetic](../evidence/20261213/e2e-2/alg01-historical-bounds-offline.txt) cho thấy bốn điểm lệch đồng hồ cũ làm biên nới tới [−5.952, 3.066] ms. Cặp −2.941 và −2.942 ms nằm trong biên. Thí nghiệm sau dùng chuỗi BTC thật riêng cho từng nguồn.

- Vòng A dùng các giá trị p95 có sẵn trong 40 phút đầu làm nền.
- Vòng B trừ 3.000 ms vào các **giá trị metric** có sẵn kết thúc lúc 11:21–11:24 UTC trong bản sao của nền. Sự cố lần hai dùng FT06 trên giao dịch trong đoạn tiêm.
- Vòng C fit 20 phút đầu, dùng detector đó đánh dấu các điểm trong 20 phút kế tiếp. Loại riêng các điểm đã bị đánh dấu rồi fit lại trên phần nền còn lại. Không dùng nhãn tương lai để chọn điểm.
- Mỗi vòng chấm các mốc p95 có dữ liệu trong đoạn FT06 và trong 20 phút đối chứng sau giai đoạn khởi tạo. Giữ nguyên phân vị 1% và 99%, hệ số nới biên 1, tối thiểu 10 mẫu. Đây là thử nghiệm lọc nền offline, không thay chính sách đang chạy.

| Nguồn | Vòng | Điểm fit | Biên ms | Cảnh báo trên p95 đối chứng | Cảnh báo trên p95 trong đoạn FT06 |
|---|---|---:|---|---:|---:|
| Binance | A | 35 | [−123.770, 248.227] | 0/17 | 0/4 |
| Binance | B | 35 | [−127.506, 250.095] | 0/17 | 0/4 |
| Binance | C | 35 | [−127.506, 250.095] | 0/17 | 0/4 |
| Coinbase | A | 40 | [−2.824, 6.551] | 4/20 | 1/5 |
| Coinbase | B | 40 | [−8.686, 9.482] | 2/20 | 1/5 |
| Coinbase | C | 38 | [−7.150, 8.714] | 2/20 | 1/5 |

- Binance có lịch sử độ trễ biến động rất lớn. Khi đã dịch 3.000 ms, bốn điểm p95 là 52.601, 81.767, 3.697 và 209.745 ms, đều nằm trong biên ban đầu. Điểm cuối không đổi do lô đến trễ ngoài đoạn tiêm. Không có điểm nền nào bị đánh dấu để loại.
- Coinbase có ba điểm p95 âm từ −2.674 đến −2.321 ms vẫn trong biên ban đầu. Ở 11:50, p95 giảm từ 14.661 xuống 11.661 ms. Cảnh báo trên tại mốc này đã có ở đối chứng nên số khớp mới bằng 0. Vòng C chỉ loại hai điểm 11:21 và 11:22, không khôi phục khả năng phát hiện.
- Mẫu hồi quy tổng hợp cho thấy quy trình lọc có thể phục hồi 5/5 mốc lỗi khi nền ít biến động. Mẫu thật phủ nhận việc áp dụng trực tiếp kết quả đó cho mọi nguồn. **Để mở ALG-01.** Cần kiểm tra các đoạn độc lập, nhiều mức trễ và khoảng đối chứng có nhãn, theo dõi đồng thời bỏ sót và báo giả trước khi thay thuật toán hoặc ngưỡng.

## Cách tái lập

Sau khi `verify` xác nhận không có bản ghi vi phạm, chạy trong worktree bằng PowerShell.

```powershell
.\.venv-it\Scripts\python -X utf8 -m evaluation.bench.pilot_historical --pack data/pilot/20261205T1100Z-laptop-dir-20261212
```

Đầu ra `reports/integration/pilot-20261205T1100Z-laptop-dir-20261212/historical.json` chứa các metric chi tiết, nằm ngoài Git. Chương trình từ chối ghi đè. Nếu muốn lặp, dùng bản sao của gói đã xác minh dưới tên khác trong `data/pilot`, giữ nguyên manifest và checksum. Không cần phát thêm vào Kafka. Hàm `summarize` bỏ các chuỗi theo phút, tính lại thống kê đối chứng và điểm hạng 1 từ báo cáo. Mã thoát 0 khi toàn bộ ca có ít nhất một lần khớp, 1 khi có ca thiếu khớp hoặc lỗi thực thi. Đối chiếu trạng thái trong JSON để phân biệt.

Streamlit có thể đọc `GET /historical` với `scenario=control` và `GET /historical/scenarios` theo [hợp đồng dashboard](../dashboard-api-contract.md). Bỏ bộ lọc thời gian khi lấy đủ mẫu của một pilot hoặc lọc từ 11:01 đến trước 12:01 UTC theo thời điểm đóng phút. Không dùng `/alerts` hay `/sources/trust` để chấm các cảnh báo lịch sử này.
