# Sprint 6 — checklist bàn giao cho Trung Nguyễn (EV)

Nguồn phân công: tài liệu *FinObs – Kế hoạch chia việc 9 sprint*, Sprint 6
(27/11–03/12/2026). Mục tiêu của Trung Nguyễn: ít nhất **100 kịch bản có nhãn
chạy tự động end-to-end** và khung Method trong `docs/report/`.

## Đã có trong main (chưa đồng nghĩa nghiệm thu)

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
5. **Trung Nguyễn:** đồng bộ số liệu thực tế sang `03_experiments.tex`,
   `04_results.tex`, `05_limitations.tex` và nêu rõ phạm vi chưa nghiệm thu.

## Tiêu chí đóng S6

- [ ] Ít nhất 100 scenario có nhãn **thực sự chạy** qua harness trên dữ liệu
      đạt kiểm tra coverage (không chỉ có file YAML).
- [ ] Tập eval tách khỏi tuning theo thời gian, cấu hình detector đã đóng băng.
- [ ] Có detection metrics và RCA metrics, định nghĩa mẫu số được ghi rõ.
- [ ] Kết quả có log, manifest, commit, cấu hình và khả năng chạy lại.
- [ ] Method và kết quả phản ánh đúng những gì đã đo; phần thiếu dữ liệu/LLM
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
- **PENDING — giao nộp:** thay đổi của Trung vẫn nằm trên workspace, chưa
  được review/commit/push/merge lên GitHub.
