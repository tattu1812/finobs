# Kế hoạch Sprint 6 — FinObs

> Bản đề xuất ngày 29/11/2026, dựa trên `main` tại `cfe02db` (Sprint 5, PR #26) và đợt kiểm tra dữ liệu thật ngày 28/11.
> Lịch dưới đây là đề xuất: nhóm chỉnh lại theo lịch học và người phụ trách thực tế.

## 1. Mục tiêu

**"Chạy trên dữ liệu thật, có số liệu chính thức."** Sprint 5 đã dựng đủ khung: detector baseline, agent v1, benchmark 22 kịch bản. Nhưng mọi số M2–M6 hiện mới đo trên fixture: agent dùng `ScriptedFakeLLM`, và baseline đạt 100% phát hiện, 0 FP, nên rất có thể là "đẹp giả". Sprint 6 chuyển toàn bộ sang dữ liệu thật.

Kết thúc Sprint 6, nhóm phải có:

1. **14 ngày dữ liệu thật liên tục**, có báo cáo đối soát D+1 cho từng ngày.
2. **Detector C1 (đối chứng chéo nhiều sàn)** và các detector baseline **chạy liên tục**, ghi alert thật. `list_alerts` của agent đọc alert thật.
3. **Agent chạy với LLM thật**, đo được AC@1, AC@3 và MTTDiag trên tập eval.
4. **FinObs-Bench ≥ 100 kịch bản**, tiêm lỗi vào dữ liệu thật đã replay thay vì fixture.
5. **Số M2–M6 chính thức**, nhãn `is_preliminary: false`, kèm các chương kết quả trong báo cáo.

## 2. Hiện trạng đầu sprint

| Mảng | Đã có (Sprint 5) | Khoảng trống cần lấp |
|---|---|---|
| Thu dữ liệu | Producer 4 nguồn, bronze/silver/gold, D+1 | Đợt 25–26/11 chỉ được khoảng 30 giờ: Spark lỗi mount khi Docker khởi động lại, lệch đồng hồ khoảng 2 s, file gzip bị cụt, ổ đĩa đầy. Cần một đợt thu 14 ngày sạch |
| Detector | z-score, historical-bounds (chạy tay trên fixture) | Chưa có C1; chưa chạy liên tục; chưa có bảng alert |
| Agent | ReAct v1, 5 tool chỉ đọc, evidence verifier | Có **2 bộ tool song song** (`agent/tools/registry.py` và `agent/tools/readonly_tools.py`); `query_table` và `list_alerts` vẫn dùng dữ liệu giả; chưa thử LLM thật |
| Evaluation | 22 kịch bản, harness MTTD, split tuning/eval | `run_sprint5_baseline.py` tự dùng stub khi thiếu detector; chưa đủ 100 kịch bản; chưa đánh giá trên dữ liệu thật |
| CI | Lint, contract, scenario, 3 nhóm test | Test Sprint 4–5 chưa chạy trong CI (đã sửa cùng PR với kế hoạch này) |
| Báo cáo | Nháp `01_introduction.tex` | Các chương phương pháp, thực nghiệm, kết quả; slide |

## 3. Lịch (2 tuần, khớp với cửa sổ thu 14 ngày)

| Mốc | Thời gian (đề xuất) | Nội dung |
|---|---|---|
| **W0** | 30/11 – 01/12 | PL sửa độ bền và khởi động đợt thu 14 ngày (ngày 1 = ngày đầu tiên đủ 24 giờ). Các vai chốt interface Sprint 6 (mục 6) |
| **W1** | 02/12 – 06/12 | Code C1 và detector-runner; hợp nhất tool agent và nối LLM thật; viết bộ sinh kịch bản; DE chạy D+1 hằng ngày |
| **W2** | 07/12 – 11/12 | Tuning chỉ trên tập `tuning`, đóng băng tham số ngày 09/12; chạy toàn bộ eval |
| **Chốt** | 12/12 – 14/12 | Đủ 14 ngày; chạy eval cuối; số M2–M6 chính thức; báo cáo, slide, demo |

**Quy tắc vàng:** không chạy tải nặng hay thử nghiệm trên máy đang thu ([detectors-baseline.md §4](../sprint5/detectors-baseline.md)). Mọi thử nghiệm chạy trên bản replay trong namespace `replay.*`.

## 4. Công việc theo vai

Mức ưu tiên: **P0** là bắt buộc để có số liệu cuối kỳ, **P1** là nên có, **P2** là làm nếu còn thời gian.

### PL — Platform

| ID | Việc | Ưu tiên | Tiêu chí hoàn thành |
|---|---|---|---|
| PL-1 | **Sửa lỗi Spark không khởi động lại**: bind mount `infra/configs/spark/metrics.properties` báo `not a directory` khi Docker Desktop khởi động trước WSL. Chuyển file cấu hình vào image (`COPY` trong `infra/spark/Dockerfile`) hoặc mount cả thư mục | P0 | Khởi động lại Docker Desktop hoặc máy, toàn bộ lõi tự chạy lại mà không cần thao tác tay (kiểm 2 lần) |
| PL-2 | **Dead man's switch**: khi Prometheus chết thì không ai biết. Thêm alert `Watchdog` luôn bắn, cộng một heartbeat ra ngoài (Telegram hoặc healthchecks) báo khi mất tín hiệu quá 10 phút | P0 | Tắt `prometheus` thì trong 10 phút có tin báo |
| PL-3 | **Alert lệch đồng hồ và ổ đĩa**: đưa `ntp_offset_ms` (đang ghi ở `_ops/producer.ops.jsonl`) thành metric Prometheus, alert khi > 250 ms; alert khi ổ chứa volume còn < 10% | P0 | Rule có trong `infra-alerts.yml` và có unit test hoặc `promtool test` |
| PL-4 | **Producer đóng file gzip an toàn**: xử lý SIGTERM, flush và đóng file trước khi thoát; xoay file theo giờ để file cụt chỉ mất tối đa vài giây | P1 | Sau `docker stop finobs-producer`, mọi file `.jsonl.gz` đọc được hết |
| PL-5 | **Chuyển máy thu**: thu trên VM, hoặc chuyển volume Docker/WSL sang ổ có ≥ 50 GB trống. Ước tính dung lượng 14 ngày theo tốc độ thu đo được | P0 | Ghi lại trong `docs/runbook-infra.md` |
| PL-6 | Thử khả năng mở rộng bằng replay (10 → 100 → 500 mã, 1× → 100×) **trên máy không thu**; đo throughput và độ trễ bronze | P1 | `reports/scalability.md` có bảng và biểu đồ |
| PL-7 | Template Helm cho các thành phần còn lại | P2 | `helm lint` và `helm template` qua |

### DE — Data Engineer

| ID | Việc | Ưu tiên | Tiêu chí hoàn thành |
|---|---|---|---|
| DE-1 | **Đối soát D+1 trên dữ liệu thật mỗi ngày** (DAG `binance_reconcile_daily`), lưu `reports/reconcile/YYYY-MM-DD.{md,json}` cho cả 14 ngày | P0 | 14 báo cáo, mỗi ngày có trạng thái `OK`, `MISSING_IN_STREAM`, `INCOMPLETE_DAY`... |
| DE-2 | **Đo M3 trên dữ liệu thật** bằng `measure_m3.py`: độ trễ phát hiện gap trade ID và tỷ lệ ngày có báo cáo | P0 | Số M3 thật trong `docs/sprint6/results.md` |
| DE-3 | **Export dữ liệu 14 ngày để replay**: đóng gói bronze theo ngày (Parquet) để EV và OB chạy thử nghiệm mà không chạm vào máy đang thu | P0 | Có script export, kèm checksum và mô tả trong `docs/replay.md` |
| DE-4 | Kiểm silver khử trùng đúng với bản ghi Coinbase gửi lại khi kết nối lại (thấy khoảng 15 000 bản trùng trong raw 25–26/11) | P1 | Test: số dòng silver bằng số `event_id` duy nhất |
| DE-5 | Contract cho bảng silver/gold; silver vnstock `vn_quotes` | P2 | Contract YAML trong `config/contracts/` và CI kiểm |

### OB — Observability

| ID | Việc | Ưu tiên | Tiêu chí hoàn thành |
|---|---|---|---|
| OB-1 | **Detector C1 (đối chứng chéo)**: so lợi suất và giá giữa Binance, Coinbase, Kraken cho cùng mã chuẩn (`return_1m_bps`, `cross_source_spread_bps`). Lệch ở một sàn thì là lỗi dữ liệu; cả 3 sàn cùng biến động thì là sự kiện thị trường | P0 | Bắt được S005 (sai đơn vị giá: contract không bắt được); **không** báo trên S021 và S100 (biến động thật) |
| OB-2 | **detector-runner chạy liên tục**: service mới trong compose, chỉ đọc metric store, chạy C1, z-score và historical-bounds mỗi phút, ghi bảng `alerts` (SQL migration `005_alerts.sql`) | P0 | Có alert thật trong DB; service không ghi vào bronze hay Kafka |
| OB-3 | Tuning tham số chỉ trên tập `tuning` và các ngày thật từ 1 đến 7; đóng băng vào `config/detectors.yaml` ngày 09/12 | P0 | Commit đóng băng có tag `s6-params-frozen` |
| OB-4 | Dashboard Grafana pipeline health (Kafka lag, micro-batch, job đứng, alert detector) | P1 | Provision tự động như `finobs-stream-completeness` |

### AI — Agent / RCA

| ID | Việc | Ưu tiên | Tiêu chí hoàn thành |
|---|---|---|---|
| AI-1 | **Hợp nhất 2 bộ tool**: `Toolbox` (`registry.py`: `list_alerts`, `query_metric`, `get_lineage`, `get_job_runs`, `get_contract_violations`) và `ReadOnlyToolkit` (`readonly_tools.py`). Giữ 1 bộ với schema JSON, các chốt chặn SQL/path của `readonly_tools` và backend thật | P0 | `react_agent.py` chỉ dùng 1 toolkit; test cũ vẫn qua |
| AI-2 | **Backend thật**: `list_alerts` đọc bảng `alerts` của OB-2; `query_table` đọc Trino (allowlist, LIMIT ≤ 100) | P0 | Chạy `run_agent.py` trên một sự cố thật ra kết luận có evidence hợp lệ |
| AI-3 | **LLM thật** qua `OpenAICompatibleProvider` (`FINOBS_LLM_*` trong `.env`); prompt `react_v1.1`; ghi log token, chi phí và thời gian từng lần chạy | P0 | Chạy hết tập eval không lỗi timeout; có bảng chi phí |
| AI-4 | **Đo M5/M6**: AC@1, AC@3, MTTDiag trên tập eval, mỗi kịch bản chạy 3 lần (LLM không tất định), so với baseline RCA heuristic | P0 | Bảng kết quả kèm trung bình ± độ lệch chuẩn |
| AI-5 | CI vẫn dùng `ScriptedFakeLLM`; test LLM thật chỉ chạy tay (không gọi API trong CI) | P0 | CI không cần API key |

### EV — Evaluation & tài liệu

| ID | Việc | Ưu tiên | Tiêu chí hoàn thành |
|---|---|---|---|
| EV-1 | **Bộ sinh kịch bản** theo tham số (loại lỗi × nguồn × mã × mức độ × thời điểm), sinh **≥ 100 kịch bản** hợp lệ với `scenario.schema.json`; giữ nguyên tách tuning/eval, eval chiếm ≥ 40% | P0 | `make validate-scenarios` qua; `benchmark_split.yaml` cập nhật |
| EV-2 | **Đánh giá trên dữ liệu thật**: tiêm lỗi vào ngày thật đã replay (DE-3 + replay namespace) thay vì fixture | P0 | Runner `run_sprint6_eval.py`; ghi rõ ngày nào làm nền cho kịch bản nào |
| EV-3 | **Bỏ fallback stub** trong runner: thiếu detector thì báo lỗi, không âm thầm dùng stub | P0 | Runner thất bại rõ ràng khi import detector lỗi |
| EV-4 | **M2 trên ngày biến động thật**: cập nhật `volatile_days.yaml` theo 14 ngày thu được; đo FP mỗi ngày | P0 | Bảng FP theo ngày |
| EV-5 | Chốt **M2–M6 chính thức** (`is_preliminary: false`) và so với mục tiêu ở [targets-m2-m6.md](../sprint5/targets-m2-m6.md) | P0 | `docs/sprint6/results.md` |
| EV-6 | Báo cáo LaTeX: phương pháp, thiết kế thực nghiệm, kết quả, hạn chế; slide demo cuối kỳ | P0 | Bản nháp đủ chương trước 12/12 |

## 5. Phụ thuộc giữa các việc

```text
PL-1, PL-2, PL-3, PL-5 ──> đợt thu 14 ngày ──> DE-1, DE-2
                                          └──> DE-3 (export) ──> EV-2, OB-3
OB-1 + OB-2 (bảng alerts) ──> AI-2 (list_alerts thật) ──> AI-4
EV-1 (≥ 100 kịch bản) + EV-3 ──> EV-2 ──> EV-5
OB-3 (đóng băng 09/12) ──> chạy eval cuối ──> EV-5, EV-6
```

Việc nằm trên đường găng là **PL-1/2/3/5**: đợt thu càng khởi động muộn thì 14 ngày càng lùi.

## 6. Interface cần chốt trong W0

| Interface | Bên cung cấp → bên dùng | Nội dung |
|---|---|---|
| Bảng `alerts` | OB → AI, EV | Cột theo `DetectorAlert` (`detector, source, symbol, ts, detected_at, asset, score, severity, evidence, metric, labels`) cộng thêm `alert_id`, `incident_id` |
| Gói export ngày thật | DE → EV, OB | Đường dẫn, định dạng Parquet, checksum, nhãn `is_partial_day` |
| Toolkit agent hợp nhất | AI → EV | Tên tool, schema, chế độ fake hoặc live |
| Định dạng kết quả eval | EV → tất cả | `reports/bench/sprint6_*.{json,csv,md}` |

Ghi vào `docs/sprint4-interfaces.md`, mục "Sprint 6", như các sprint trước.

## 7. Rủi ro

| Rủi ro | Ảnh hưởng | Giảm thiểu |
|---|---|---|
| Máy thu tắt, khởi động lại hoặc đầy đĩa (đã xảy ra 25–28/11) | Không đủ 14 ngày | PL-1/2/3/5; kiểm dashboard completeness mỗi ngày; nếu mất ≥ 2 ngày thì báo cáo trên các ngày đủ dữ liệu và nêu rõ |
| Kết quả "đẹp giả" (100% / 0 FP) | Số liệu không đáng tin | Tách tuning/eval nghiêm ngặt, đóng băng tham số, bỏ stub, eval trên ngày thật |
| Chi phí hoặc giới hạn API của LLM | Không chạy đủ 3 lần × tập eval | Đo chi phí sớm (AI-3); dùng model rẻ cho tuning prompt, model chính chỉ cho eval cuối |
| Lệch đồng hồ làm sai MTTD và độ trễ | M4 sai | PL-3; tính MTTD theo `ingest_time` của cùng máy; loại khoảng lệch > 250 ms khỏi phân tích độ trễ |
| Hợp nhất 2 bộ tool agent làm vỡ test | Chậm AI | Làm sớm trong W1, giữ test cũ làm lưới an toàn |

## 8. Definition of Done của Sprint 6

- [ ] Mọi việc P0 xong, đã merge vào `main` qua PR và CI xanh (gồm cả test Sprint 4–6).
- [ ] 14 báo cáo D+1 và dashboard completeness cho thấy số ngày thu liên tục.
- [ ] `reports/bench/sprint6_final.{json,md}` có M2–M6 với `is_preliminary: false`.
- [ ] `docs/sprint6/summary.md` và mục Sprint 6 trong `docs/sprint4-interfaces.md`; README cập nhật trạng thái.
- [ ] Báo cáo LaTeX đủ chương; slide demo.
