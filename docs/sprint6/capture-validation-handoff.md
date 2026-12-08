# Sprint 6 — checklist bàn giao cho Trung Nguyễn (EV)

Nguồn phân công: tài liệu *FinObs – Kế hoạch chia việc 9 sprint*, Sprint 6
(27/11–03/12/2026). Mục tiêu kỹ thuật: ít nhất **100 kịch bản có nhãn chạy tự động end-to-end**.
Method/IEEE tạm hoãn theo yêu cầu người dùng.

## Đã có trên branch trungnguyen-s6 (chưa đồng nghĩa nghiệm thu)

- Generator 132 scenario, gồm 110 incident / 22 control, 11 nhóm lỗi;
  split 74 tuning / 58 eval.
- `run_sprint6_eval.py` đo detection, MTTD và false alert trên dữ liệu capture,
  cùng precision/recall/F1 ở cấp scenario. `run_rca_eval.py` đánh giá AC@1/AC@3.
- Cache observation hiện gắn với nội dung scenario, manifest và metadata file
  capture để tránh tái sử dụng kết quả cũ sau khi thay gói dữ liệu. Khi thay
  logic trích đặc trưng, cần nâng phiên bản cache; chỉ số từ các lần chạy cũ
  không được trộn với lần chạy mới.
- Bản nháp Method: `docs/report/drafts/02_methodology.tex`.
- Preflight đọc dữ liệu và cấu hình **không ghi file**:

  ```bash
  python -m evaluation.bench.preflight_s6 --json --verify-sha256 --data /duong/dan/data/real
  ```

  Exit 0: scenario inventory hợp lệ, file capture có mặt và checksum khớp
  (nếu bật `--verify-sha256`).
  Exit 2: có lỗi cấu trúc hoặc thiếu file. Thành công **không** xác nhận
  data coverage / kết quả end-to-end. Mặc định không tính checksum trừ khi
  bật cờ `--verify-sha256`.

## Đường găng nghiệm thu

1. **Tú / Data Engineer:** bàn giao manifest và gói capture ngày 25/11,
   26/11 (Binance, Coinbase, Kraken theo runner hiện tại); xác minh SHA-256,
   thời gian đủ phủ tất cả cửa sổ. Đồng thời cung cấp bằng chứng replay ít nhất
   ba ngày biến động thực tế trên cả hai sàn theo phân công của Tú. Đây là
   hai mốc khác nhau, không dùng smoke test thay cho bằng chứng replay ba ngày.
2. **Trung Nguyễn:** chạy preflight, sau đó kiểm tra bộ test trong checkout
   cách ly, không sửa `main` trực tiếp:

   ```bash
   python -m unittest tests.test_sprint6_eval tests.test_sprint6_preflight -q
   python evaluation/bench/run_sprint6_eval.py --split eval --data /duong/dan/data/real --out /duong/dan/output
   ```

   Lưu kết quả JSON/CSV, SHA hoặc phiên bản commit, ngày capture, cấu hình
   detector frozen và môi trường chạy. Không đưa kết quả từ fixture vào bảng
   nghiệm thu dữ liệu thật.
3. **Khánh:** xác nhận RCA top-k / timestamp, chạy:

   ```bash
   python evaluation/bench/run_rca_eval.py --split eval --data /duong/dan/data/real --out /duong/dan/output
   ```

   Khi thiếu `FINOBS_LLM_API_KEY`, chỉ số LLM phải để `not_run`; không thay
   bằng điểm của heuristic.
4. **Cả nhóm:** định nghĩa chính thức `Avg@5` trong PLAN trước khi công bố.
   Hiện runner chỉ có AC@1/AC@3; không giả định Avg@5 là MRR@5 hay AP@5.
5. **Trung Nguyễn:** kiểm tra provenance, coverage và log trước khi công bố;
   Method/IEEE đang tạm hoãn.

## Tiêu chí đóng S6

- [ ] Ít nhất 100 scenario có nhãn **thực sự chạy** qua harness trên dữ liệu
      đạt kiểm tra coverage (không chỉ có file YAML).
- [ ] Tập eval tách khỏi tuning theo thời gian, cấu hình detector đã đóng băng.
- [ ] Có detection metrics và RCA metrics, định nghĩa mẫu số được ghi rõ.
- [ ] Kết quả có log, manifest, commit, cấu hình và khả năng chạy lại.
- [ ] Kết quả phản ánh đúng những gì đã đo; phần thiếu dữ liệu/LLM
      được đánh dấu sơ bộ hoặc chưa đo.

## Ghi chú blocker tại workspace hiện tại (29/11/2026)

- **BLOCKED — benchmark thật:** chưa có manifest và capture của `2026-11-25`
  và `2026-11-26` trong `data/real/`. Chưa được phép tính 132 YAML là 132
  kịch bản đã chạy. Sau khi nhận file, chạy preflight với `--verify-sha256`,
  xác minh coverage từng cửa sổ rồi mới chạy runner.
- **BLOCKED — replay Tú:** chưa có bằng chứng replay ít nhất ba ngày biến
  động trên hai sàn theo tài liệu phân công; code replay đã merge không thay
  thế bằng chứng chạy thật.
- **BLOCKED — Avg@5:** chưa được nhóm định nghĩa chính thức, không tự thay bằng
  AP@5 hoặc MRR@5.
- **BLOCKED — agent thật:** cần quyền truy cập LLM và interface/hợp đồng đầu
  ra với Khánh; heuristic không phải số liệu agent.
- Commit `96ad328fcab61a62396f3ce600bd109308dba42c` đã push lên
  `origin/trungnguyen-s6`; chưa có bằng chứng đã merge vào main.


## Audit và hợp đồng metric bổ sung

- Artifact cũ `reports/sprint6/bench_all.json`: 132 ID khác nhau; 110 incident
  có `affected_records > 0`, 105 detected. Đây là kết quả *được báo cáo* trên
  capture thực tế, chưa xác minh độc lập manifest/capture trong checkout mới.
- `python -m evaluation.bench.audit_artifact reports/sprint6/bench_all.json --legacy`
  kiểm tra các mẫu số và ID. Bỏ `--legacy` với artifact mới: revision, thời điểm,
  trạng thái dirty, phiên bản runner/cache, hash config và manifest là bắt buộc.
  Artifact cũ không có đầy đủ provenance; không sửa lại số liệu quá khứ.
- TP/FN: số incident detected/miss; FP/TN: số control có/không có alert sai.
  Scenario precision = TP/(TP+FP), recall = TP/(TP+FN), F1 = 2TP/(2TP+FP+FN).
  Alert precision dùng số alert khớp/tổng alert, có mẫu số khác. MTTD tính trên
  incident được phát hiện; miss có MTTD null. Nhiều alert trong cửa sổ khớp
  cùng incident đều được đánh dấu matched; alert trước, ngoài window hoặc sai
  source là false alert. Incident không tác động bản ghi bị từ chối khi prepare.
- RCA đang chọn alert khớp dựa vào ground truth: đây là phép đo có oracle,
  chưa phải RCA end-to-end độc lập. `algorithm_runtime_median_s` đo thời gian
  chạy; `mttdiag_median_s` là null khi chưa có thời điểm chẩn đoán theo mốc
  incident. Không đồng nhất thời gian xử lý với MTTDiag từ lúc incident.
- BLOCKED: missing authoritative Avg@5 definition. Cần công thức, mẫu số,
  xử lý control/miss, tie, duplicate và danh sách ngắn hơn 5; không suy đoán.
- Agent thật chỉ chạy khi có dữ liệu và quyền dùng LLM; API có thể phát sinh
  chi phí. Kết quả fake/heuristic không chứng minh agent thật đã chạy.
- Preflight kiểm tra manifest, symbol khai báo và checksum theo tùy chọn;
  `coverage_status=NOT_VERIFIED` ngay cả khi có file vì metadata ngày không
  chứng minh coverage từng cửa sổ. Chưa có capture/manifest trong checkout này.
- Chú ý: runner mặc định ghi `_index` trong thư mục gói ngày và cache trong
  `data/bench_cache`; trước khi smoke test phải dùng bản sao dữ liệu riêng và
  output cách ly, không chạy trên capture gốc.

- Kiểm tra ngày 30/11: 234 unit test, 12 skipped, 0 fail; 11 test
  validator PASS. Ruff 0.9.10 trên file Evaluation sửa đổi PASS; lint toàn
  repo còn ba lỗi E402 đã có trong hai file replay trên main. Cần chạy lại
  test sau mọi thay đổi và gắn SHA thực tế của commit vào log CI.


## Kiểm tra coverage theo scenario (chỉ đọc)

```bash
python -m evaluation.bench.preflight_s6 --json --verify-coverage --verify-sha256 --min-records 1 --max-missing-minutes 0
```

Thêm `--data /duong/dan/goi-ngay` khi cần. `--verify-coverage` quét
streaming mỗi file nguồn/ngày một lần, ghi tiến độ ra stderr, JSON ra stdout;
không tạo `_index`, cache hoặc file trong capture. Không bật cờ thì không
quét bản ghi. SHA-256 chỉ được kiểm khi thêm `--verify-sha256`.

Kết quả `coverage.scenarios` ghi ID, ngày, split, nguồn/symbol theo mapping
runner, cửa sổ, 45 phút history, khoảng tiêm, số bản ghi history/window/tiêm,
phân bố theo phút, danh sách phút trống và issues. Runner đọc theo ingest_time
trong `[history_start, window_end)`; trường `observation_last_bucket_start`
cho biết phút cuối được tạo observation. Bản ghi trùng được đếm nguyên văn,
không khẳng định số event logic duy nhất. Event_time không dùng để đo coverage.

Không có ngưỡng chính thức trong repo: mặc định **không chọn chính sách**,
và coverage là `NOT_VERIFIED` ngay cả khi file đọc được. `--min-records N`
yêu cầu tối thiểu N bản ghi cho từng nguồn/symbol trong history và window,
và N bản ghi trong khoảng tiêm của target. `--max-missing-minutes M` đặt số
phút trống tối đa cho từng cặp trong cả history và window; nếu chỉ chọn M,
tự dùng min-records=1. Đây là chính sách kỹ thuật do người chạy chọn, không
phải ngưỡng nghiệm thu nhóm. Thị trường thưa tự nhiên cũng có thể có phút
trống; số phút trống không tự xác định nguyên nhân mất dữ liệu.

`PASS`: đáp ứng toàn bộ ngưỡng được chọn và dữ liệu liên quan đọc được.
`FAIL`: đọc được dữ liệu và có bằng chứng vi phạm ngưỡng. `NOT_VERIFIED`:
thiếu file/manifest, dữ liệu hỏng hoặc timestamp không phù hợp, checksum
không khớp khi yêu cầu kiểm, cửa sổ qua ngày không được runner hỗ trợ, hoặc
chưa chọn chính sách. Tóm tắt gồm pass/fail/not_verified và số pass theo
split/incident/control; `at_least_100` là true/false hoặc null khi chưa đủ
bằng chứng. Đủ coverage không chứng minh injection, detection, RCA hay
benchmark end-to-end thành công. Manifest và minutes_covered toàn ngày không
thể thay thế kiểm tra theo symbol và window.

Khi bật coverage, mã thoát 0 nghĩa là mọi scenario đạt chính sách đã chọn,
1 là lỗi hợp đồng/checksum hoặc có scenario FAIL, 2 là thiếu thông tin hoặc
có scenario NOT_VERIFIED. Nếu không bật coverage, mã thoát trước đây được giữ
nguyên (0 có đầu vào, 2 thiếu/lỗi). Kiểm tra thật cần capture, manifest và
quyền đọc; trước khi khẳng định >=100 phải chọn chính sách phù hợp, kiểm
checksum, dữ liệu và ý nghĩa các khoảng trống với nhóm.

Kiểm thử offline ngày 30/11: 247 unit test, 12 skipped, 0 fail; sau đó
bổ sung test tổng hợp control/split và lỗi deflate; chạy lại 15 test coverage đều PASS.
Test fixture không chứng minh coverage capture thật. Lần preflight trên
checkout này: 132 NOT_VERIFIED do thiếu hai manifest; chưa xác định >=100.
