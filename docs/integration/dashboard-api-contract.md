# Hợp đồng API FinObs cho Streamlit

Ứng dụng Streamlit chạy trên máy chủ Windows gọi **GET** tại [http://127.0.0.1:18090](http://127.0.0.1:18090) của `finobs-it`. Xem [OpenAPI](http://127.0.0.1:18090/openapi.json) hoặc [Swagger UI](http://127.0.0.1:18090/docs) khi dịch vụ đang chạy. Nếu Streamlit chạy trong cùng mạng Compose, dùng `http://api:8000`. Chỉ truy vấn dữ liệu qua API.

## Bốn nguồn đã ghi nhận

Xem [hướng dẫn trình diễn](real-data/four-markets.md). Dùng GET trên cổng 18092 hoặc 18091. Cả hai endpoint trả `mode=historical`, `backend=trino|duckdb` và `items`. Kiểm tra backend từng phản hồi. Trino truy vấn Gold và bảng bổ sung riêng, DuckDB dùng các nến đã xác thực và tệp Parquet bổ sung. Chỉ hai nguồn mới có số lượng snapshot riêng ở đây.

| Endpoint | Tham số và kết quả |
|---|---|
| [`/demo/overview`](http://127.0.0.1:18092/demo/overview) | Một dòng mỗi mã. Có `source`, `symbol`, `symbol_canonical`, `quote`, `first_minute`, `last_minute`, `close`, `candle_count`, `trade_count`, `snapshot_count` và `sparkline` (tối đa 20 giá đóng cửa gần nhất theo thứ tự thời gian). |
| [`/demo/candles`](http://127.0.0.1:18092/demo/candles?source=kraken&symbol=BTC%2FUSD) | Bắt buộc `source` và mã gốc `symbol`, như `binance/BTCUSDT`, `coinbase/BTC-USD`, `kraken/BTC%2FUSD`, `vnstock/FPT`. Có thể gửi cả `start`, `end` kèm múi giờ, khoảng nửa mở. `limit` từ 1 tới 1500, mặc định 120. Lấy các nến có lệnh gần nhất trong khoảng, trả tăng dần UTC. Mỗi nến có `minute`, `open`, `high`, `low`, `close`, `volume`, `trade_count`, `snapshot_count`. |

Giá và khối lượng là chuỗi decimal, đơn vị giá theo `quote`, khối lượng theo tài sản gốc hoặc cổ phiếu. Khoảng trống trả danh sách rỗng. Sai mã hoặc thời gian trả 422. Không đọc được bản đối soát khi Trino lỗi trả 503. Tổng quan lưu đệm tối đa 120 giây ở API và 90 giây trong Streamlit. Không phát sinh nến giả cho khoảng trống.

## Xem toàn bộ snapshot trên máy

Bản [Spark Batch và Iceberg](real-data/spark-batch.md) có [API cổng 18092](http://127.0.0.1:18092/docs) và [Market Data cổng 8502](http://127.0.0.1:8502/market_data). Chọn Live API để kết nối HTTP, dữ liệu vẫn là lịch sử. Hai endpoint `/ohlcv` và `/layers/stats` trả `mode=historical` và `backend=trino` khi đọc Iceberg thành công. Nếu Trino không khả dụng và truy vấn chuyển sang bản đối soát, trang kết quả ghi `backend=duckdb`. Kiểm tra trường này trên từng trang. Metric, cảnh báo và trust vẫn lấy từ kho lịch sử dự phòng. Hai cổng lịch sử không cung cấp giám sát live.

Bản [lịch sử đầy đủ](real-data/full-history.md) có [API cổng 18091](http://127.0.0.1:18091/docs) và [Market Data](http://127.0.0.1:8501/market_data). Chọn Live API để UI kết nối HTTP. Các trang dữ liệu kho này trả `mode=historical`, `backend=duckdb`. Xem tổng tại `/history/summary`. Cửa sổ mặc định là 11–12 UTC ngày 05/12/2026, dùng biên tròn phút. Đây là dịch vụ riêng, có phạm vi khác các endpoint live của finobs-it bên dưới.

## Chọn đúng nguồn dữ liệu

| Màn hình | Endpoint | Cách đọc |
|---|---|---|
| Trạng thái dịch vụ | `/health`, `/pipeline/health` | Health kiểm tra API và khả năng truy vấn metric store ở chế độ live. Prometheus cho biết tình trạng từng tiến trình. |
| Sự cố và RCA | `/incidents`, `/incidents/{id}`, `/sources/trust`, `/slo` | Chế độ xem tại `/health`. SLO là mục tiêu cấu hình. |
| Chất lượng dữ liệu và lịch sử cảnh báo | `/metrics`, `/alerts` | Đọc PostgreSQL của stack đang chạy. Cảnh báo phân loại theo thời điểm bất thường. |
| Giao dịch và nến | `/layers/stats`, `/ohlcv` | Đọc Trino tại thời điểm gọi. Bảng có thể chứa dữ liệu lịch sử đã replay và dữ liệu synthetic của lần chạy khác. |
| Đối soát và đánh giá hồi cứu | `/pilots`, `/historical`, `/historical/scenarios` | Đọc các báo cáo đã lưu. Chọn chính xác `pilot` và `scenario`. |

**Nhãn hiển thị.** `mode=live` mô tả nguồn truy vấn hiện tại. `finobs-it` dùng topic `synth.*` cho cả pilot thật và thử nghiệm tổng hợp. Không suy ra nguồn gốc giao dịch từ tên topic, nhãn live hoặc ngày tạo báo cáo. `mode=synthetic_replay` là bản demo mặc định khi API chạy ở chế độ snapshot. Khi nạp snapshot khác, dùng nhãn từ `/health`. `mode=historical` đánh dấu báo cáo hồi cứu, độc lập với chế độ của API. `control` dùng dữ liệu nền, các kịch bản FT dùng bản dẫn xuất có tiêm lỗi. Không gán kết quả detector lịch sử cho detector đang chạy.

## Mẫu truy vấn đã kiểm chứng ngày 14/12/2026

Dùng `pilot=pilot-20261205T1100Z-laptop-dir-20261212` cho [đối soát](http://127.0.0.1:18090/pilots?pilot=pilot-20261205T1100Z-laptop-dir-20261212) và [12 kịch bản](http://127.0.0.1:18090/historical/scenarios?pilot=pilot-20261205T1100Z-laptop-dir-20261212). Pilot có 504.754 giao dịch đầu vào, 27 lần trùng và 0 bản sai contract. Đối soát và kiểm tra giá trị PASS, lag cuối lần phát bằng 0. Đánh giá hồi cứu có 10 PASS, 2 FAIL ở FT06. Khi vẽ, phân biệt `result` của từng kịch bản với `reconciliation` của đường dữ liệu.

| Khoảng sự kiện UTC ngày 05/12/2026 | Bronze | Silver | Nến Binance + Coinbase |
|---|---:|---:|---:|
| [11:00 đến trước 12:00](http://127.0.0.1:18090/ohlcv?start=2026-12-05T11:00:00Z&end=2026-12-05T12:00:00Z&symbol_std=BTC%2FUSD&limit=200) | 503.403 | 503.376 | 52 + 60 |
| [10:59 đến trước 12:00](http://127.0.0.1:18090/ohlcv?start=2026-12-05T10:59:00Z&end=2026-12-05T12:00:00Z&symbol_std=BTC%2FUSD&limit=200) | 504.754 | 504.727 | 53 + 61 |

Gói chọn theo giờ nhận. 1.351 giao dịch xảy ra trong phút 10:59 và đến sau 11:00. Gắn nhãn nến biên chưa đủ phút, để trống tám phút Binance không có giao dịch trong mẫu. `/layers/stats` và `/ohlcv` chỉ lọc bảng theo thời gian và mã, không lọc theo pilot. [Kết quả HTTP](real-data/evidence/api-smoke.json) và [đối chiếu cửa sổ](real-data/evidence/api-window.json) dùng vùng dữ liệu biệt lập ở thời điểm kiểm chứng.

## Thời gian, phân trang và kiểu dữ liệu

- Mọi thời điểm `ts` trong bảng kiểu bên dưới là chuỗi ISO 8601 có múi giờ. Gửi UTC với hậu tố `Z`. Khi dùng offset như `+07:00`, mã hóa `+` thành `%2B`. Chỉ đổi múi giờ lúc hiển thị.
- Bộ lọc khoảng dùng `start` và `end` cùng nhau, `start < end`, lấy đầu và bỏ cuối. `W` trong bảng là cặp tham số này. Với PostgreSQL và Trino, mặc định 60 phút gần nhất, tối đa 24 giờ. Báo cáo lịch sử mặc định lấy mọi thời điểm. Prometheus nhận riêng `at`, mặc định là lúc truy vấn.
- Tám endpoint mới nhận `limit` từ 1 đến 500, mặc định 100 và `offset` nguyên không âm, mặc định 0. Giữ nguyên bộ lọc, đặt `offset` bằng `next_offset` của trang trước cho đến khi bằng `null`. Cố định mốc giờ khi lật trang để tránh cửa sổ trượt. Không có trường `total`. Dữ liệu đang được cập nhật có thể thay đổi giữa hai trang.
- `str` là chuỗi, `int` là số nguyên, `num` là số hữu hạn, `dec` là **chuỗi thập phân** cần đọc bằng `Decimal`, `bool` là boolean, `?` cho phép `null`, `T[]` là mảng. Các mã định danh như `snapshot_id` luôn giữ kiểu chuỗi.
- `source` khớp `^[a-z][a-z0-9_]{0,31}$`, mã giao dịch khớp `^[A-Za-z0-9_./-]{1,48}$`. Bộ lọc so sánh chính xác. Binance dùng `BTCUSDT` (native), `BTC-USDT` (canonical), Coinbase dùng `BTC-USD` ở cả hai dạng. Cả hai có `symbol_std=BTC/USD`. Không tự đổi USDT sang USD để tính chênh lệch.

Ví dụ dưới đây và các JSON tiếp theo dùng số minh họa đã làm sạch. Dạng trả về chung `Page<T>` có `mode`, `backend`, `offset`, `limit`, `next_offset` và `items: T[]`.

```json
{"mode":"live","backend":"metric_store","offset":0,"limit":100,"next_offset":null,"items":[]}
```

## Năm endpoint tương thích

Các danh sách dưới đây là mảng JSON trực tiếp, không phân trang. Trong chế độ live, sự cố và trust dùng chung cache 15 giây và khoảng nhìn lại mặc định 180 phút (`FINOBS_API_LOOKBACK_MINUTES`). Không truyền `W` cho nhóm này.

| GET | Tham số | Phản hồi HTTP 200 |
|---|---|---|
| `/health` | Không | `{status:str, mode:str, backend:str?}`. Backend là thông tin chẩn đoán, có thể rỗng ở chế độ snapshot. |
| `/incidents` | Không | `{id:str, detected_at:ts, detector:str}[]`. Trong live, `detected_at` là thời điểm bắt đầu nhóm, các detector ghép bằng dấu phẩy. |
| `/incidents/{id}` | Lấy `id` từ danh sách, `k:int` mặc định 5, từ 1 đến 50 | Các trường của phần tử danh sách và `alert_evidence:object`, `candidates:Candidate[]`. Chỉ lấy ứng viên `rank <= k`. |
| `/sources/trust` | Không | `{source:str, ts:ts, trust_score:num}[]`. Điểm 0–1, lấy từ bằng chứng cảnh báo C1 gần nhất có điểm của mỗi nguồn trong live. Mảng rỗng khi không có điểm. |
| `/slo` | Không | `{name:str, target:num, window_days:int}[]`. `target` là tỷ lệ mục tiêu, ví dụ 0.995 tương ứng 99,5%. `window_days` tính bằng ngày. |

`Candidate` gồm `candidate_node:str`, `rank:int` tính từ 1, `score:num` là điểm xếp hạng và `evidence:str[]`. Trong live, `alert_evidence` có `first_alert`, `evidence`, `alert_count`, `lineage_source`, `grouping_reasons`. Snapshot có thể khác cấu trúc bằng chứng. RCA là xếp hạng ứng viên theo dữ liệu có sẵn.

```json
{"id":"incident-demo","detected_at":"2026-12-05T11:45:00Z","detector":"rule_threshold","alert_evidence":{"alert_count":1},"candidates":[{"candidate_node":"finobs:raw.binance.trade","rank":1,"score":0.83,"evidence":["trade_id_gap_missing_1m"]}]}
```

## Dữ liệu đang vận hành

Các endpoint này yêu cầu `FINOBS_API_MODE=live`. Mỗi hàng trong bảng mô tả kiểu phần tử `items`. Truy vấn PostgreSQL và Trino sắp theo thời gian mới nhất trước, riêng thống kê nhóm theo tầng, nguồn và mã.

| GET | Bộ lọc ngoài phân trang | Trường trả về |
|---|---|---|
| `/metrics` | `W` theo `observed_at`, `metric`, `source`, `symbol`, `pillar` | `observed_at:ts, metric_name:str, dimensions:map<str,str>, window_start:ts?, window_end:ts?, value:dec?, status:str, sample_count:int?, unit:str?, pillar:str?` |
| `/alerts` | `W` theo `ts`, `detector`, `source`, `symbol`, `severity` thuộc low, medium, high, critical và `status` thuộc open, resolved | `alert_id:str, detector:str, metric:str, source:str, symbol:str, asset:str, ts:ts, detected_at:ts, severity:str, status:str, score:num, observed:num?, baseline:num?` |
| `/layers/stats` | `W`, `source`, `symbol_canonical` | `layer:str, source:str, symbol_canonical:str, row_count:int`. `layer` là bronze, silver hoặc gold. |
| `/ohlcv` | `W` theo đầu phút, `source`, `symbol_std` | `minute:ts, source:str, symbol_std:str, symbol_canonical:str, open:dec, high:dec, low:dec, close:dec, volume:dec, trade_count:int` |
| `/pipeline/health` | `at:ts` | `metric:str, job:str, instance:str, query:str?, stat:str?, ts:ts, value:num?`. Truy vấn tức thời, sắp theo metric và nhãn. |

**PostgreSQL** (`backend=metric_store`). Với `/metrics`, `symbol` khớp khóa đầu tiên có giá trị trong `symbol_canonical`, `symbol_std`, `symbol` của `dimensions`. Dùng `pillar=completeness` để theo dõi thiếu, trùng và đảo thứ tự ID, `pillar=schema` để xem vi phạm contract, `pillar=freshness` để xem độ trễ và độ tươi. Đơn vị lấy từ [catalog](../../observability/metric_catalog.yaml). `unit` và `pillar` có thể thiếu nếu metric chưa có trong catalog. `status=ok` có số đo, các trạng thái `no_data`, `source_unavailable`, `insufficient_data`, `error` trả `value=null`. Với `/alerts`, `symbol` khớp cột lưu trong cảnh báo. `ts` là thời điểm bất thường, `detected_at` là mốc detector, không dùng hiệu hai trường làm độ trễ xử lý thực tế. `observed` và `baseline` theo đơn vị metric, `score` phụ thuộc detector.

**Trino** (`backend=trino`). Thống kê Bronze và Silver đếm giao dịch theo `event_ts`. Gold đếm nến theo `minute` trong `ohlcv_1m`. Mỗi nến dài một phút. Giá theo đồng định giá gốc trên một đơn vị tài sản cơ sở, `volume` theo tài sản cơ sở, `trade_count` là số giao dịch. Khoảng pilot chọn theo `ingest_time` nên số đếm theo `event_ts` có thể khác ở hai biên. Dùng `/pilots` cho kết quả riêng của lần phát.

`GET /ohlcv?source=binance&symbol_std=BTC%2FUSD&start=2026-12-05T11:00:00Z&end=2026-12-05T12:00:00Z&limit=1`

```json
{"mode":"live","backend":"trino","offset":0,"limit":1,"next_offset":1,"items":[{"minute":"2026-12-05T11:59:00Z","source":"binance","symbol_std":"BTC/USD","symbol_canonical":"BTC-USDT","open":"100.00","high":"102.00","low":"99.00","close":"101.00","volume":"0.125","trade_count":8}]}
```

**Prometheus** (`backend=prometheus`). `up` là 1 khi scrape thành công và 0 khi lỗi. Producer sàn bị vô hiệu hóa trong môi trường thử. `finobs_stream_offsets_behind_latest` là lag do Spark báo theo `query` với `stat` là min, avg hoặc max, tính bằng offset. Không dùng số này làm offset commit của consumer group. `finobs_stream_batch_duration_ms` tính bằng mili giây, `finobs_stream_processed_rows_per_second` bằng dòng/giây. `finobs_stream_last_progress_timestamp_seconds`, `finobs_detector_last_run_timestamp_seconds` và `finobs_gold_last_minute_timestamp_seconds` là giây Unix. `ts` của phản hồi là thời điểm đánh giá truy vấn. Mẫu không hữu hạn trả `null`.

**Trạng thái đã thấy trong pilot.** [Kết quả kho metric](real-data/evidence/metric-store.json) có 116 mẫu Binance `trade_count_1m` đều `source_unavailable` trong cửa sổ 30 phút gần lúc kiểm tra, dù HTTP trả 200. Hiển thị “Nguồn chưa có dữ liệu trực tiếp” và giữ giá trị null. Khi người xem chọn pilot, dùng `/historical?pilot=pilot-20261205T1100Z-laptop-dir-20261212&scenario=control&metric=trade_count_1m` cho biểu đồ lịch sử.

## Báo cáo hồi cứu

Cả ba endpoint trả `mode=historical`, `backend=report`. Mỗi phần tử có ba trường chung `pilot:str`, `dataset_profile:str`, `snapshot_id:str`. Chọn `pilot` theo tên thư mục, ví dụ `pilot-20261205T1100Z-laptop-dir-20261212`. API đọc `reports/integration/pilot-*/` hoặc thư mục gốc cấu hình bởi `FINOBS_API_REPORTS_DIR`. Thư mục chỉ có kế hoạch chưa xuất hiện trong API.

| GET | Bộ lọc ngoài phân trang | Trường thêm của phần tử |
|---|---|---|
| `/pilots` | `pilot`, `W` giao với khoảng event time của gói | `event_time_range:[ts,ts], records:int, by_symbol:map<str,int>, contract_invalid:int, duplicate_event_ids:int, reconciliation:str, rows:Check[], audit:str, kafka_lag:int?, has_historical:bool` |
| `/historical` | `pilot`, `W` theo `ts`, `scenario`, `source`, `symbol` native, `metric` | `scenario:str, source:str, symbol:str, metric:str, ts:ts, value:num?, alerts:int`. Sắp theo thời gian tăng dần. |
| `/historical/scenarios` | `pilot`, `scenario`, `W` giao với khoảng tiêm | `scenario:str, injection_window:[ts,ts], warmup_end:ts, changed_records:int, expected:[str,str], alerts:int, new_alerts:int, matches:int, first_match:ts?, ambiguous:int, incidents:HistoricalIncident[], result:str` |

- `Check` gồm `layer:str, expected:int, actual:int?, result:str`. `by_symbol` dùng khóa dạng `binance|BTCUSDT`. `records` và `contract_invalid` đếm bản ghi, `duplicate_event_ids` đếm số lần xuất hiện dư. `reconciliation` đối soát số lượng và `audit` kiểm sâu giá trị, hiển thị riêng PASS, FAIL hoặc NOT RUN. `kafka_lag` là tổng chênh lệch offset kết thúc pilot với offset kế tiếp sau dãy Bronze liên tục từng partition. Thiếu audit trả `null`.
- `historical.json` phải có cùng profile và snapshot với `verify.json`. `control` là chuỗi nền, ví dụ `FT06_clock_skew.binance` là kịch bản tiêm riêng. `ts` là **cuối phút** theo event time. Để lấy đủ 60 phút của pilot, lọc theo `pilot` rồi bỏ `W`, hoặc dùng `11:01Z` đến `12:01Z` ngày 05/12/2026. Truy vấn kết thúc lúc `12:00Z` loại mẫu cuối. Phần khởi tạo 40 phút chỉ hiện đầy đủ trong `control`.
- `ingest_delay_p95_ms` tính bằng mili giây, `last_live_trade_age_seconds` bằng giây, `close_price` theo đồng định giá, `source_trust_score` từ 0 đến 1. `trade_count_1m`, `trade_id_duplicate_count_1m`, `trade_id_out_of_order_count_1m`, `trade_id_gap_missing_1m`, `contract_violation_count_1m`, `null_price_count_1m` là các số đếm theo phút. `alerts` đếm cảnh báo tương ứng.
- `expected` chứa tên detector và metric. `changed_records` đếm bản ghi bị tác động, `new_alerts` loại các cảnh báo đã có ở nhóm đối chứng. `matches` đếm cảnh báo mới khớp nguồn, mã, detector, metric và thời gian tiêm. `result=PASS` khi có ít nhất một lần khớp, nếu không là FAIL. `ambiguous` đếm kết quả khớp có phân loại chưa rõ nguồn. `HistoricalIncident` gồm `start:ts, end:ts, alerts:int, reasons:str[], top:map<str,str[]>`. `top` ánh xạ từng phương pháp RCA sang các ứng viên hạng nhất. Danh sách kịch bản chỉ gồm các biến thể đã tiêm.

```json
{"mode":"historical","backend":"report","offset":0,"limit":1,"next_offset":null,"items":[{"pilot":"pilot-demo","dataset_profile":"demo","snapshot_id":"123456789012345678","scenario":"control","source":"coinbase","symbol":"BTC-USD","metric":"trade_count_1m","ts":"2026-12-05T11:01:00Z","value":14.0,"alerts":0}]}
```

## Trạng thái UI và giới hạn

| HTTP | Ý nghĩa và cách xử lý |
|---|---|
| 200 với `[]` hoặc `items=[]` | Không có dữ liệu khớp, trang đã hết hoặc báo cáo chưa sinh. Hiển thị trạng thái trống. Giữ riêng giá trị 0 và `null`. |
| 404 | `{"detail":"Unknown incident"}`. Làm mới danh sách nếu sự cố đã ra ngoài cửa sổ. |
| 405 | API chỉ đọc, ví dụ từ chối POST. |
| 422 | Kiểm tra cặp thời gian có múi giờ, giới hạn trang, mã và enum. `detail` có thể là chuỗi hoặc danh sách lỗi validation. |
| 503 | Ví dụ `{"detail":"Trino unavailable"}` hoặc `{"detail":"Live mode required"}`. Báo nguồn đang thiếu, thử lại có giới hạn. Không thay bằng dữ liệu demo. |

Chưa có endpoint riêng cho lag từng partition theo thời gian, kết quả đạt SLO thực đo, chuỗi VWAP, spread hoặc streaming WebSocket. Các trang dùng HTTP GET. Cần tải lại khi đổi bộ lọc và đặt lại `offset=0`. Các endpoint và schema trên có trong [api/main.py](../../api/main.py) và [api/dashboard.py](../../api/dashboard.py). Kết quả kiểm tra trên máy xem [báo cáo pilot](real-data/final-status.md).

## Điều tra tại API lịch sử trên laptop

Phần mở rộng trong [api/demo_ai.py](../../api/demo_ai.py) dành cho hai dịch vụ lịch sử 18091 và 18092. Các API theo dõi trên 18090 giữ nguyên. Xem [kịch bản demo](real-data/agent-demo.md).

- GET `/demo/ai` trả cases, model, llm_ready, benchmark và recent trong bộ nhớ tiến trình. llm_ready chỉ cho biết đã có khóa cục bộ chưa hết hạn. API không gửi khóa cho trình duyệt.
- POST `/demo/ai/investigate` từ máy chủ Streamlit trên loopback, header `X-FinObs-Demo: 1`, JSON `{"case_id":"BTC-GAP","mode":"local"}`. BTC-GAP, BTC-DEDUP và IT-CONTRACT nhận local hoặc llm. INC-S002 chỉ nhận replay. Mỗi tiến trình xử lý tối đa một cuộc điều tra cùng lúc. Không nhận SQL, đường dẫn file hoặc URL từ máy khách.
- Kết quả gồm status, mode, actions, sources, hypotheses, verification_errors và thời gian. Mỗi trích dẫn có call_id, tool, path và excerpt. Kiểm tra trạng thái trong nội dung kể cả khi HTTP 200. partial cho biết thiếu một phần nguồn hoặc công cụ. rate_limited có thể có retry_after_s. rejected_unverified nghĩa là giả thuyết không đủ bằng chứng. HTTP 403 chặn yêu cầu ngoài phạm vi, 409 khi bận hoặc chưa bật Groq, 422 khi sai ca hoặc chế độ, 503 khi nguồn không đọc được hoặc đối chiếu thất bại.
