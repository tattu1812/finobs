# Đối chiếu 23 FR và 12 NFR

Mã và tiêu chí lấy từ *FinObs – Đặc tả thiết kế giải pháp*, Bảng 5–6, trang 3–5 (`SolutionDesign.pdf` do nhóm cung cấp cùng thư mục tài liệu đề tài). “Xong” chỉ phạm vi được ghi trong ô bằng chứng. “Một phần” đồng nghĩa còn thiếu một tiêu chí hoặc minh chứng. Các phép đo cần dữ liệu ngoài được ghi trong [sổ việc bị chặn](pending-validation.md).

| Mã | Tiêu chí | Trạng thái | Bằng chứng và phạm vi |
|---|---|---|---|
| FR-01 | WS Binance/Coinbase, topic riêng, hai đồng hồ | Xong | [Lần chạy Bronze, 20 mã](../sprint2/summary.md) |
| FR-02 | Tự kết nối lại và ghi khoảng gián đoạn | Xong | [Producer phục hồi sau mất mạng 5,5 phút](../sprint2/summary.md) |
| FR-03 | Kafka → Bronze → Silver có chuẩn hóa, khử trùng | Xong | [Kiểm thử stream và rebuild](../sprint3/summary.md) |
| FR-04 | Gold OHLCV, VWAP, spread, bảng đối soát | Một phần | [Gold](../sprint3/summary.md) và [báo cáo D+1](../sprint4/reconciliation.md). Báo cáo theo mã đã có; cần xác nhận bảng Gold đối soát theo thiết kế. |
| FR-05 | Nạp Binance D+1 sau khi kiểm SHA-256 | Xong | [9.220.592 giao dịch, ca checksum sai và nạp lại](../sprint2/summary.md) |
| FR-06 | 30 mã cổ phiếu VN theo phiên và hạn mức | Một phần | [Danh sách cấu hình](../../config/symbols.json) hiện có 10 mã VN. |
| FR-07 | Job phát OpenLineage về Marquez | Xong | [4 job, 6 dataset và DAG chính thức](../sprint3/summary.md) trong pipeline được nghiệm thu. |
| FR-08 | Truy vấn lakehouse qua Trino | Xong | [Truy vấn 3 tầng trên dữ liệu thật](../sprint7/infrastructure-stabilization.md) |
| FR-09 | Collector 5 trụ cột cho mỗi topic/bảng | Một phần | [Danh mục metric](../../observability/metric_catalog.yaml), [10 metric chạy thật](../sprint3/summary.md); thiếu ma trận độ phủ theo toàn bộ bảng. |
| FR-10 | KLL, HLL và drift PSI/KS | Một phần | [Sketch cửa sổ](../../observability/collectors/sketch_profiler.py) và [unit test](../../tests/test_sketch_profiler.py); thiếu kết quả PSI/KS trên stream thật. |
| FR-11 | Data contract cho từng topic/bảng | Một phần | [Contract cho raw](../../platform/contracts/README.md); contract Silver/Gold vẫn là [phần còn lại](../sprint6/summary.md). |
| FR-12 | Phân loại sự cố dữ liệu và biến động thị trường | Xong | [C1, phân loại và quy tắc emit mặc định](../sprint7/c1-diagnostics.md). Xác minh đầu-cuối trên Gold thật còn mở. |
| FR-13 | Phát hiện khoảng hở trade ID trong ngày | Xong | [Thuật toán và ca kiểm thử](../sprint4/reconciliation.md) |
| FR-14 | Đối soát theo giờ, completeness và mismatch | Một phần | [Dashboard và backfill](../sprint5/stream-completeness.md); thiếu kết quả cả ngày với file chính thức khớp. |
| FR-15 | SLO YAML, error budget, burn rate và lịch HOSE/HNX | Một phần | [SLO](../../observability/slo/slos.yaml), [lịch hai sàn](../../config/trading_calendar.yaml); có ngày nghỉ mang cờ `verified: false`. |
| FR-16 | Điểm tin cậy nguồn theo giờ trong ngày | Một phần | [Điểm C1 theo nguồn và timestamp](../sprint7/c1-diagnostics.md); thiếu kết quả thẩm định theo từng giờ trong ngày. |
| FR-17 | Gộp alert, BFS tính ảnh hưởng, ưu tiên P1–P4 | Xong | [Bộ gộp](../../observability/rca/incident_grouper.py), [BFS](../../observability/rca/impact_bfs.py), [ưu tiên](../../observability/rca/priority_ranker.py) |
| FR-18 | RCA top-k heuristic, BARO/RCD, LLM và hybrid | Một phần | [Runner RCA](../../evaluation/bench/run_rca_eval.py); đánh giá agent thật `not_run`. |
| FR-19 | Agent chỉ đọc, kết luận kèm bằng chứng | Xong | [Giao thức và verifier](../sprint5/agent-v1.md), [test provider](../../tests/test_agent_s6.py). Kết quả mô hình thật chưa đo. |
| FR-20 | API/Grafana, nhãn sự cố, đề xuất có người duyệt | Một phần | [API](../../api), [dashboard C1](../../dashboards/finobs-c1.json); quy trình duyệt đề xuất sửa chưa nghiệm thu. |
| FR-21 | Injector ít nhất 8 loại lỗi, lưu đáp án | Xong | [11 loại và quy trình benchmark](../sprint6/summary.md) |
| FR-22 | ≥100 YAML, tự động đo MTTD, MTTDiag và AC@k | Một phần | [132 kịch bản](../sprint6/results.md); runner tách thời gian tính toán khỏi thời gian incident → diagnosis chưa đo. |
| FR-23 | Replay lịch sử tốc độ cao, mở rộng, ngày biến động | Một phần | [Replay lịch sử và hỗ trợ dữ liệu nguồn](../sprint6/historical-replay.md); thử nghiệm nhiều ngày biến động còn mở. |

| Mã | Tiêu chí | Trạng thái | Bằng chứng và phạm vi |
|---|---|---|---|
| NFR-01 | Chạy ≥14 ngày liên tục, 2 × 20 mã crypto và 30 mã VN | Chưa đo | [Đợt thu và sự cố](../sprint6/summary.md) |
| NFR-02 | Phát hiện hở ID trong <60 s | Một phần | [Kết quả mô phỏng](../sprint5/targets-m2-m6.md); thiếu trung vị/p95 trên sự cố thật. |
| NFR-03 | Giảm ≥50% báo sai ngày biến động, recall giảm ≤5 điểm | Thất bại | Mục tiêu vận hành vẫn chưa đạt theo [đánh giá S6](../sprint6/results.md). Điều kiện so sánh tương đối trên nhiều ngày biến động chưa đo. Đơn vị đã ghi là phút có báo giả, khác số episode. |
| NFR-04 | 100% ngày có báo cáo đối soát D+1 | Chưa đo | [Fixture và quy trình](../sprint5/stream-completeness.md); thiếu chuỗi đủ ngày để tính mẫu số. |
| NFR-05 | Replay 10/100/500 mã không mất sự kiện, đo latency end-to-end | Một phần | [DryRunSink](../../reports/sprint6/scalability.md); chưa đo Kafka → Bronze. |
| NFR-06 | So sánh tài nguyên và sai số KLL với profiling chính xác | Một phần | [Bộ test sketch](../../tests/test_sketch_profiler.py); chưa có bảng đo CPU/RAM và sai số theo cỡ cửa sổ sản xuất. |
| NFR-07 | Silver khử trùng, Bronze append-only, SHA-256 trước nạp | Xong | [Kiểm checksum](../sprint2/summary.md), [khớp stream/rebuild](../sprint3/summary.md) |
| NFR-08 | `make up` trên máy sạch và benchmark cùng seed | Một phần | [Makefile](../../Makefile), [kịch bản](../../evaluation/scenarios); thiếu lần nghiệm thu toàn bộ release mới trên máy sạch. |
| NFR-09 | Agent chỉ đọc, người duyệt sửa, bảo vệ khóa | Một phần | [Tool chỉ đọc](../../agent/tools/readonly_tools.py), [biến môi trường mẫu](../../.env.example); chưa nghiệm thu quy trình duyệt thay đổi. |
| NFR-10 | Thay nguồn qua adapter | Xong | [Thêm Kraken và kiểm thử](../sprint3/summary.md) |
| NFR-11 | Mọi thay đổi qua PR có người duyệt và CI | Một phần | [Workflow CI](../../.github/workflows/ci.yml); [ngoại lệ review PR #27](../sprint6/summary.md). |
| NFR-12 | Giữ hạn mức vnstock 20–60 lượt/phút và kết nối sàn | Một phần | [Cơ chế theo phiên và ≤60 request/phút](../sprint3/summary.md); chưa có chuỗi 429/reconnect cho toàn kỳ. |
