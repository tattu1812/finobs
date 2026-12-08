# Tóm tắt Sprint 6 — FinObs

**Mục tiêu sprint:** chạy trên dữ liệu thật, có số liệu chính thức. Kết quả: mọi phần **code** đã xong và có test; số liệu đã đo trên **dữ liệu thật** nhưng vẫn **sơ bộ**, vì đợt thu mới có khoảng 1 ngày dùng được thay vì 14 ngày. Số liệu chi tiết: [results.md](results.md).

## 0. Kết quả chính (tập eval, tham số đã đóng băng, dữ liệu thật 25–26/11)

| Chỉ số | Kết quả | Mục tiêu | |
|---|---|---|---|
| Recall (M2) | **43/44 = 97,7 %** | >= 90 % | đạt |
| MTTD (M4) | trung vị **60 s**, p90 120 s | <= 120 s | đạt |
| Độ chính xác theo cảnh báo | **91 %** | — | |
| Báo giả trên đối chứng (M2) | 1,14 phút/giờ (~27 phút/ngày); 4/14 đối chứng có báo giả (3/6 trên ngày đồng hồ lệch) | <= 1/ngày | **chưa đạt** |
| RCA heuristic AC@1 (M5) | 83,7 %, nhưng ở 9 ca khó (sàn khác cũng có cảnh báo) chỉ **22 %**; AC@3 = 100 % là tầm thường (chỉ 3 ứng viên) | AC@3 >= 80 % | chưa kết luận |
| Agent LLM thật (M5, M6) | chưa đo: không có API key | | chưa đo |
| C1 | bắt đầu tiên **20/20** ca giá x1000 và lệch giữa các sàn; **0** báo giả trên 132 kịch bản | | |

Tuning (chỉ trên tập tuning) giảm số kịch bản tuning có báo giả từ **74/74 xuống 15/74**, đổi lại recall tuning từ 98,5 % xuống 93,9 % (bỏ z-score trên độ trễ ingest làm mất 3/10 ca lệch đồng hồ).

## 1. Đã làm

### PL — Độ bền hạ tầng
- **Nguyên nhân gốc sự cố 26/11** (pipeline đứng 52 giờ): mọi container bind mount *file đơn lẻ* từ distro WSL (Spark, Trino, Prometheus, Marquez) lỗi `not a directory` khi Docker Desktop khởi động trước WSL, thoát mã 127 và không được thử lại. Đã đưa cấu hình vào image (`infra/{spark,trino,prometheus,alertmanager,marquez}/Dockerfile`); `tests/test_infra_robustness.py` chặn mount file đơn lẻ quay lại và kiểm mọi service chạy lâu dài có `restart: unless-stopped` (bắt thêm được `airflow-postgres`, `alertmanager` thiếu).
- **Dead man's switch:** alert `Watchdog` trước đây vào receiver `null`, nên Prometheus chết cùng thì không ai biết. Giờ đặt `HEARTBEAT_URL` thì Alertmanager ping dịch vụ ngoài mỗi 5 phút (URL không nằm trong file config).
- **Đĩa và đồng hồ:** producer xuất `finobs_producer_raw_volume_{free,size}_bytes`; alert `RawVolumeAlmostFull`, `RawVolumeFillingUp`. Bỏ `HostLowMemory`/`HostDiskAlmostFull` vì dựa trên node_exporter không có trong stack (chưa bao giờ bắn được). `ClockSkew` nâng lên high, `for: 15m`.
- **Producer đóng gzip an toàn:** đã có từ trước (xử lý SIGTERM, flush 5 s, file riêng mỗi tiến trình). File cụt chỉ xảy ra khi máy tắt cứng; nay đọc được tới lần flush cuối (DE-3).
- **Thử mở rộng** `infra/replay/scalability.py` (`make scalability`): ở 500 mã, chạy detector chỉ tốn 0,34 s cho 3 phút dữ liệu; dựng metric bằng Python tốn ~40 s mỗi phút dữ liệu (sát giới hạn một lõi). Xem results.md mục 4.
- **Runbook** ([infrastructure-runbook.md](../infrastructure-runbook.md) mục 5): bài học 25–28/11, kiểm ổ host trên Docker Desktop, cách sửa lỗi Docker Desktop `Secrets Engine ... engine.sock` (gặp 29/11; **không** bấm *Reset to factory defaults*).

### DE — Dữ liệu thật
- `platform/batch/export_day.py` (`make export-day`): gói ngày `data/real/<ngày>/` giữ **đúng luồng producer nhận** (thứ tự đến, cả bản trùng tự nhiên của Coinbase), đọc được file gzip cụt, `manifest.json` có khoảng trống, độ lệch đồng hồ, `sha256` (`--verify`). Bản đầu giữ cả ngày trong RAM (~6 GB, suýt làm máy ảo Docker hết bộ nhớ); bản cuối chạy luồng (~90 MB).
- Đã export **25/11** (6,63 triệu bản ghi; Binance/Coinbase 688/1440 phút, Kraken 564) và **26/11** (1,93 triệu; 277 phút), SHA-256 khớp. Cả hai ngày `latency_trustworthy: false` (đồng hồ lệch > 250 ms một phần ngày).
- DE-4: test silver khử trùng bản ghi Coinbase gửi lại khi kết nối lại (`tests/test_silver_gold.py`, chạy trong image Spark ở CI).

### OB — Detector
- **C1 đối chứng chéo** (`observability/detectors/cross_source.py`): so mức giá và lợi suất phút của mỗi sàn với **trung vị mọi sàn** cho cùng tài sản. Bản đầu dùng trung vị "bỏ một ra" của 2 sàn còn lại: thực chất là trung bình, bị sàn lỗi kéo theo và làm sàn đúng bị cờ oan; đã sửa và có test.
- **Luật ngưỡng** (`rules.py`) cho tín hiệu cấu trúc; **z-score có chiều** (`trade_count_1m` chỉ báo khi giảm).
- `features.py`: bản ghi -> metric phút, `ts` = cuối phút, xử lý theo **thứ tự đến** (sắp theo `ingest_time` sẽ tạo "đảo thứ tự" giả khi đồng hồ nhảy).
- `suite.py`: một cấu hình cho cả service lẫn bench. Service **`detector-runner`** (compose) ghi bảng **`alerts`** (`005_alerts.sql`, idempotent), alert `DetectorRunnerStalled`. Collector thêm `close_price_1m`.
- Dashboard Grafana **pipeline health** (`dashboards/finobs-pipeline-health.json`).
- Tham số chọn trên tập tuning rồi **đóng băng** (`config/detectors.yaml`, `frozen: true`).

### AI — Agent
- **Sửa lỗi chặn chạy LLM thật:** agent gửi message `tool` không có `tool_call_id` và không có message `assistant` chứa `tool_calls` phía trước, nên API OpenAI-compatible thật sẽ từ chối từ lượt thứ hai. Đã sửa theo chuẩn, thêm retry 429/5xx, ghi token / độ trễ / chi phí, parse JSON lẫn trong văn bản; prompt v1.1.
- **Bộ tool hợp nhất:** `ReadOnlyToolkit` là bộ duy nhất; `.live()` đọc bảng `alerts`, Trino, metric store; `.from_world()` cho từng kịch bản bench (không còn dữ liệu giả lẫn vào). `run_agent.py --live --use-live-llm`.
- `evaluation/bench/run_rca_eval.py`: AC@1/AC@3, MTTDiag; agent chạy 3 lần mỗi kịch bản khi có `FINOBS_LLM_API_KEY`.

### EV — Đánh giá
- **Baseline Sprint 5 "đẹp giả":** stub `stub_structural_check` của runner Sprint 5 đọc `fault_type` của kịch bản để tự sinh cảnh báo. Bỏ stub (EV-3), tỷ lệ phát hiện trên tập eval Sprint 5 **giảm từ 100 % xuống 22 %**.
- **FinObs-Bench 132 kịch bản** (`generate_scenarios.py`): 110 sự cố (11 loại lỗi) + 22 đối chứng trên dữ liệu thật, tách tuning/eval **theo thời gian**, eval 44 %. Injector thêm FT04, FT08, FT10 và tiêm theo khoảng thời gian.
- Runner `run_sprint6_eval.py`, tuning `tune_detectors.py`. Chương báo cáo: `docs/report/drafts/02_methodology.tex`, `03_experiments.tex`, `04_results.tex`, `05_limitations.tex`. Slide: [docs/slides/sprint-6-demo-outline.md](../slides/sprint-6-demo-outline.md).
- CI chạy thêm `test-reconcile`, `test-sprint4`, `validate-slo`, `test-sprint5`, `test-sprint6` và kiểm 132 kịch bản.

### Lỗi phương pháp tìm ra khi chạy trên dữ liệu thật (đã sửa, có test)

Dữ liệu mô phỏng không lộ ra các lỗi này; dữ liệu thật thì lộ ngay:

1. **Coinbase gửi trade theo lô, mới nhất đứng trước.** Định nghĩa "đảo thứ tự / hở trade ID" theo từng bản ghi đếm nhầm hàng nghìn mỗi phút (526/637 báo giả của lần chạy đầu). Sửa: hở tính trên tập ID đã sắp; "đến muộn" = tới sau > 2 s so với lần đầu có ID lớn hơn.
2. **MTTD = 0 giả.** Metric gắn `ts` = cuối phút, nên cảnh báo đúng lúc lỗi bắt đầu đến từ phút chỉ chứa dữ liệu *trước* lỗi. Harness thêm `strict_after_start`.
3. **Gói ngày khử trùng làm mất bản trùng tự nhiên** (9 159 bản Coinbase 25/11), làm báo giả của luật trùng bị đánh giá thấp. Gói ngày giờ giữ đúng luồng producer nhận.
4. **Đồng hồ máy thu nhảy −0,5…+3 s trong 15:01–16:12 ngày 25/11** (ops log NTP). Tập tuning dời sang 17:10–19:30 để không học trên đồng hồ sai; ngày 26/11 (lệch ~2 s cả ngày) chỉ dùng làm đối chứng.
5. **Hiệu năng:** export và bench bản đầu giữ cả ngày (~6,6 triệu bản ghi) trong RAM; kiểm jsonschema chiếm ~70 % thời gian bench. Đã chuyển sang đọc luồng, nhớ kết quả kiểm contract của bản ghi gốc, chỉ sao chép đoạn quanh khoảng tiêm.

## 2. Chưa làm được (và vì sao)

| Việc | Lý do | Cần gì |
|---|---|---|
| 14 ngày dữ liệu liên tục, 14 báo cáo D+1, M3 trên dữ liệu thật (DE-1, DE-2) | Đợt thu 25–28/11 chỉ được ~30 giờ (sự cố 26/11) | Chạy lại đợt thu với hạ tầng đã sửa, trên VM hoặc ổ đủ chỗ; sau 14 ngày chạy lại `make bench-s6`, `make rca-s6` |
| Số đo agent với LLM thật (AI-4, M5/M6 cho agent) | Không có `FINOBS_LLM_API_KEY` | Đặt key (và giá token) rồi `make rca-s6` |
| Số liệu M2–M6 **chính thức** (`is_preliminary: false`) | Phụ thuộc hai dòng trên | — |
| Báo giả M2 <= 1/ngày | Còn ~27 phút báo giả/ngày: `historical_bounds` trên độ trễ ingest (đợt trễ mạng thật, vd. 4,1 s) và luật trùng trade ID trên bản trùng tự nhiên của Coinbase khi kết nối lại | Tune lại trên 14 ngày; gộp cảnh báo theo sự kiện kết nối lại (`ws_events`); ngưỡng độ trễ theo nguồn |
| Heuristic RCA ở ca nhiều sàn cùng báo | Hoà điểm, phá theo tên (AC@1 22 %) | Dùng điểm detector / attribution của C1 để phá hoà, hoặc agent LLM |
| Collector ở 500 mã | Dựng metric bằng Python ~66 % một lõi ở 500 mã | Chia collector theo nguồn hoặc tính trong Spark |
| P2: Helm cho các thành phần còn lại (PL-7), contract silver/gold và silver vnstock (DE-5) | Ưu tiên thấp, để sau | — |

## 3. Việc cho đợt thu 14 ngày
1. Build lại image (`make up`) để nhận cấu hình nằm trong image; đặt `HEARTBEAT_URL`, `TELEGRAM_*`.
2. Chuyển ổ ảnh Docker sang ổ có >= 50 GB trống; bật `timesync` trên Docker Desktop.
3. Kiểm hằng ngày: dashboard *Pipeline Health* và *Stream Completeness*, ổ host.
4. Sau 14 ngày: `make export-day` cho từng ngày; đổi `DAYS`/`SLOTS` trong `generate_scenarios.py` (tuning = ngày 1–7, eval = ngày 8–14); `make tune-s6`, `make bench-s6 SPLIT=eval`, `make rca-s6`.

## 4. Ghi nhận thay đổi ngoài quy trình (rà soát 01/12/2026)

### 4.1. PR #27 sửa file bronze bị khóa mà chưa được duyệt

Theo [bronze-freeze.md](../conventions/bronze-freeze.md) mục 4, ghi lại mốc thay đổi:

| | |
|---|---|
| File | `platform/ingest/produce.py`, `platform/ingest/sinks.py` |
| Thay đổi | Thêm 2 gauge Prometheus `finobs_producer_raw_volume_{free,size}_bytes` và hàm `update_disk_metrics` gọi trong vòng heartbeat 30 s |
| Merge vào `main` | 2026-11-29 10:30 UTC (PR #27, commit `3f4d924`) |
| Ảnh hưởng tới bản ghi | **Không**: không đổi cách đóng vỏ bản ghi, topic, contract hay danh sách mã; chỉ thêm metric. Silver không cần xử lý hai phiên bản |
| Triển khai lên máy thu | Chưa: producer đang chạy vẫn là image cũ; thay đổi có hiệu lực ở lần `make up` (build lại image) tiếp theo. **Ghi lại thời điểm build lại vào đây khi triển khai.** |
| Quy trình | CI (bước *Bronze freeze*) đã chặn PR vì thiếu nhãn `bronze-change-approved`, nhưng PR vẫn được merge. **Còn cần:** review riêng của DE (Phạm Thành Trung) và nhóm trưởng, rồi gắn nhãn hồi tố cho PR #27 |

### 4.2. Thay đổi `config/detectors.yaml` sau khi đóng băng (PR #31, Sprint 7)

PR #31 thêm 8 tham số cho C1 (residual z, BOCPD, phân loại sự kiện thị trường; `emit_market_events: false`). Không đổi tham số đã tune. Đã chạy lại cả 132 kịch bản Sprint 6 với code và cấu hình của PR #31: **mọi chỉ số tuning và eval giữ nguyên** (recall eval 43/44, MTTD trung vị 60 s, 16/58 kịch bản có báo giả), nên `results.md` vẫn đúng. Nếu sau này bật `emit_market_events` hoặc đổi ngưỡng, phải chạy lại `make bench-s6 SPLIT=all` và cập nhật kết quả.

### 4.3. Sửa sau rà soát

- `detector-runner` không in cả danh sách `diagnostics` mỗi chu kỳ (~128 KB/tài sản/phút, ước ~1,3 GB log/ngày); log chỉ còn số đếm và phân loại mới nhất mỗi tài sản; container có xoay vòng log (3 × 10 MB).
- Bằng chứng cảnh báo C1 không còn ghi cứng `classification = data_incident`: ca 2 sàn ghi `ambiguous`; thêm `diagnostic_classification` (kết luận BOCPD/residual cùng phút).
- Replay lịch sử đọc được file raw của producer (bộ đệm sắp lại `reorder`, bản trễ hơn bộ đệm bị bỏ và đếm) và chấp nhận Kraken, vnstock. Kiểm trên ngày thật 25/11: phát lại 6,6 triệu sự kiện cả 3 nguồn; bỏ 0,17 % Binance, 0,81 % Coinbase (trade cũ gửi lại khi kết nối lại, trễ tới ~2,5 ngày), 0 % Kraken.
- CI chạy thêm `test-sprint7` và 5 file test trước đây không nằm trong target nào; `tests/test_infra_robustness.py` kiểm mọi `tests/test_*.py` đều được CI chạy.
