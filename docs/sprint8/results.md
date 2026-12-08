# Sprint 8 · Kết quả thực nghiệm

Chạy `make sprint8-results` từ thư mục gốc. Có thể chạy trực tiếp `python -m evaluation.bench.sprint8_results`. Đầu vào S6 nằm trong `reports/sprint6/`, commit lưu kết quả `12bb1ffd2f1cd768cac1ca0cf0b0f0994122d159`. SHA-256 của nội dung `config/detectors.yaml` (chuẩn hóa LF) là `d753950f42a48eba1ba24dcd0ffc81c2cd19e5f642b50724383513d4e577bcd3`. Các bảng CSV và dữ liệu theo từng kịch bản nằm trong `reports/sprint8/`.

## RQ1 · Cảnh báo giả

| detector | control_scenarios | scenario_hours | alerts | alerts_per_24_scenario_hours |
|---|---|---|---|---|
| zscore_single | 14 | 7.0 | 0 | 0.0 |
| cross_source_c1 | 14 | 7.0 | 0 | 0.0 |

Sơ bộ trên các cửa sổ đối chứng của tập eval từ capture ngắn 25–26/11. Mẫu số là tổng thời lượng các kịch bản, có thể trùng giờ thực. Hai detector đều có 0 cảnh báo trên mẫu đối chứng này nên tỷ lệ giảm tương đối không xác định. Z-score đóng băng chỉ theo dõi số giao dịch; C1 theo dõi độ lệch giá liên sàn. Chưa có so sánh cùng tín hiệu giá qua nhiều ngày thị trường biến động.

## RQ2 · Đối soát stream–batch

| fault | method | n | detected | recall | median_s | p95_s |
|---|---|---|---|---|---|---|
| FT02_volume_loss | batch_D+1 | 4 | 4 | 1.0 | 46800.0 | 46800.0 |
| FT02_volume_loss | pillar_baseline | 4 | 4 | 1.0 | 60.0 | 60.0 |
| FT03_duplicate_events | batch_D+1 | 4 | 0 | 0.0 | — | — |
| FT03_duplicate_events | pillar_baseline | 4 | 0 | 0.0 | — | — |
| FT05_late_out_of_order | batch_D+1 | 4 | 0 | 0.0 | — | — |
| FT05_late_out_of_order | pillar_baseline | 4 | 4 | 1.0 | 60.0 | 60.0 |
| FT06_clock_skew | batch_D+1 | 4 | 0 | 0.0 | — | — |
| FT06_clock_skew | pillar_baseline | 4 | 4 | 1.0 | 60.0 | 60.0 |
| FT10_cross_source_mismatch | batch_D+1 | 4 | 4 | 1.0 | 46800.0 | 46800.0 |
| FT10_cross_source_mismatch | pillar_baseline | 4 | 4 | 1.0 | 60.0 | 60.0 |

**Benchmark tiêm lỗi trên fixture BTC tổng hợp.** Cùng stream và tham số tiêm từ các recipe eval ở hai nhánh; ánh xạ nguồn về Binance để có đối chứng batch. Đối chứng là bản ghi nguyên vẹn trước tiêm. Baseline dùng z-score khối lượng và lợi suất từng nguồn (cùng ngưỡng z đóng băng), lịch sử độ trễ, quy tắc freshness và contract của S6. Đồ thị lineage của fixture cố định; thí nghiệm không tiêm lỗi job hoặc đo độ tươi bảng thật. Kết quả phản ánh baseline năm trụ cột trong điều kiện này. Nhánh batch gọi `reconcile_symbol`, so khớp ID, giá, lượng và event time. Status batch bỏ qua ingest time và khử trùng ID trước so khớp. Bởi vậy lỗi trùng hoặc trễ chỉ ở khâu nhận có thể không đổi kết quả cuối ngày. Median và p95 (nearest rank) chỉ trên ca được phát hiện. Độ trễ batch là **mô phỏng** lịch 05:00 UTC D+1; M3 production chưa đo.

## RQ3 · Xếp hạng nguyên nhân

| scope | subset | method | n | status | ac1 | ac3 | avg5 |
|---|---|---|---|---|---|---|---|
| capture_preliminary | all_incidents | heuristic | 44 | measured | 0.81818 | 0.97727 | 0.93182 |
| capture_preliminary | all_incidents | baro | 44 | not_run | — | — | — |
| capture_preliminary | all_incidents | rcd | 44 | not_run | — | — | — |
| capture_preliminary | all_incidents | hybrid | 44 | not_run | — | — | — |
| capture_preliminary | all_incidents | llm | 44 | not_run | — | — | — |
| capture_preliminary | archived_hard_ids | heuristic | 9 | measured | 0.22222 | 1.0 | 0.77778 |
| capture_preliminary | archived_hard_ids | baro | 9 | not_run | — | — | — |
| capture_preliminary | archived_hard_ids | rcd | 9 | not_run | — | — | — |
| capture_preliminary | archived_hard_ids | hybrid | 9 | not_run | — | — | — |
| capture_preliminary | archived_hard_ids | llm | 9 | not_run | — | — | — |
| synthetic_BTC_fixture | all_incidents | heuristic | 44 | measured | 1.0 | 1.0 | 1.0 |
| synthetic_BTC_fixture | all_incidents | baro | 44 | measured | 1.0 | 1.0 | 1.0 |
| synthetic_BTC_fixture | all_incidents | rcd | 44 | measured | 0.95455 | 1.0 | 0.98636 |
| synthetic_BTC_fixture | all_incidents | hybrid | 44 | measured | 1.0 | 1.0 | 1.0 |
| synthetic_BTC_fixture | all_incidents | llm | 44 | not_run | — | — | — |
| synthetic_BTC_fixture | archived_hard_ids | heuristic | 9 | measured | 1.0 | 1.0 | 1.0 |
| synthetic_BTC_fixture | archived_hard_ids | baro | 9 | measured | 1.0 | 1.0 | 1.0 |
| synthetic_BTC_fixture | archived_hard_ids | rcd | 9 | measured | 1.0 | 1.0 | 1.0 |
| synthetic_BTC_fixture | archived_hard_ids | hybrid | 9 | measured | 1.0 | 1.0 | 1.0 |
| synthetic_BTC_fixture | archived_hard_ids | llm | 9 | not_run | — | — | — |

Tính trên mọi sự cố của từng nhóm, ca bỏ sót nhận 0. Mỗi sự cố có một đáp án; Avg@5 lấy trung bình hit@1…5. File CSV cung cấp khoảng percentile 95% từ 2.000 lần bootstrap theo kịch bản, seed 20261207, chỉ khi n ≥ 20. Khoảng này mô tả biến thiên trong bộ recipe cố định, các cửa sổ capture chồng lấn và cùng thị trường nên không diễn giải là khoảng tin cậy cho ngày vận hành mới.

Capture lưu thứ hạng heuristic, thiếu chuỗi metric cho BARO/RCD/hybrid. Hàng tổng hợp chạy lại 44 recipe, giữ nguồn, loại lỗi, cường độ, thời lượng và seed; dùng cùng một cửa sổ BTC tổng hợp ba sàn thay cho ngày và mã trong capture. Nhóm 9 ID là giao với danh sách khó của lần đo cũ; độ khó thực tế của chín bản mô phỏng có thể khác. Chẩn đoán neo vào cảnh báo đúng nguồn đầu tiên theo giao thức S6 (có dùng đáp án khi xác định cửa sổ), xem [-15,+5] phút. Có tối đa ba nguồn có metric, vì vậy AC@3 cao cung cấp rất ít thông tin. LLM thật chưa chạy.

## NFR-03 · Giảm báo giả

| split | suppressed | selected | detected | incidents | recall | control_pages | pages_per_24_scenario_hours |
|---|---|---|---|---|---|---|---|
| tuning | none | True | 62 | 66 | 0.9394 | 7 | 42.0 |
| tuning | historical_bounds | False | 56 | 66 | 0.8485 | 3 | 18.0 |
| tuning | rule_threshold | False | 22 | 66 | 0.3333 | 4 | 24.0 |
| tuning | zscore_single | False | 62 | 66 | 0.9394 | 7 | 42.0 |
| eval | none | True | 43 | 44 | 0.9773 | 8 | 27.4286 |
| eval | historical_bounds | False | 37 | 44 | 0.8409 | 4 | 13.7143 |

Thử đổi chính sách gửi thông báo, không sửa detector. Mỗi cảnh báo được giữ là một thông báo. Chọn trên tuning chính sách ít thông báo sai nhất với recall ≥ 90%, ưu tiên recall và chính sách gốc nếu hòa. Đóng băng lựa chọn trước khi áp lên eval. Bảng eval cũng giữ đối chứng gốc và phương án ít thông báo nhất trên tuning để thấy phần recall đánh đổi. Mục tiêu ≤ 1 báo giả/ngày biến động chưa đạt. Số thông báo khác đơn vị với số phút có báo giả trong báo cáo S6.

## Khả năng mở rộng

| symbols | events | replay_eps | features_s | detectors_s | processing_s_per_data_minute | detector_peak_ram_mb | cpu_percent_measured |
|---|---|---|---|---|---|---|---|
| 10 | 16514 | 2901 | 3.6 | 0.01 | 1.206 | 3.8 | — |
| 100 | 118276 | 2884 | 22.35 | 0.07 | 7.474 | 16.9 | — |
| 500 | 591380 | 2855 | 118.39 | 0.34 | 39.576 | 77.5 | — |

Đo lưu từ S6 trên ba phút replay DryRunSink, nhân bản mã tổng hợp. RAM là đỉnh allocation ghi bởi harness. Với 500 mã, dựng metric chiếm 118,39 giây trong 180 giây dữ liệu, tương đương 65,8% ngân sách thời gian. Đây là tỷ lệ wall time; CPU hệ điều hành và độ trễ Kafka → Bronze chưa đo. Có thể chia collector theo nguồn và hợp nhất cửa sổ theo event time trước C1; cần đo skew và độ trễ của nguồn chậm nhất. Các kết quả lưu có trước bản sửa replay `8384797`.

### Đo bổ sung trên fixture ba phút

| symbols | events | replay_eps | features_s | detectors_s | detector_peak_ram_mb | one_core_cpu_pct |
|---|---|---|---|---|---|---|
| 10 | 600 | 20291 | 0.02 | 0.0 | 0.1 | 81.5 |
| 100 | 6000 | 19572 | 0.17 | 0.01 | 1.6 | 100.0 |
| 500 | 30000 | 19427 | 0.86 | 0.05 | 8.6 | 96.9 |

Cùng harness, fixture BTC phát giao dịch ở ba sàn mỗi ba giây. CPU tính từ process time / wall time trong toàn bộ lời gọi benchmark, quy đổi theo một lõi; thời gian, thông lượng và CPU thay đổi theo máy. RAM trong bảng là allocation Python lúc dựng metric và chạy detector, không phải RSS của stack.
