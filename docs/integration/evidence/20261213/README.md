# Bằng chứng thực nghiệm tích hợp — 2026-12-13

Bản chọn lọc, đã làm sạch, từ `reports/integration/` (thư mục runtime, gitignore). Dùng để đối chiếu khi chạy lại;
số liệu tổng hợp nằm ở `../../final-status.md`.

Làm sạch: đường dẫn máy cá nhân → `<repo>`, `<repo-main>`, `<USERPROFILE>`; DSN đã che mật khẩu (`***`) ngay khi sinh.
**Không** đưa vào Git: log thô (≈185 MB, chỉ giữ số đếm chữ ký lỗi), `active_index.csv` (13,8 MB/profile — sinh lại
bằng `evaluation/bench/snapshot_index.py`, kiểm bằng `index_sha256` trong `evaluation/bench/snapshot_profiles.json`),
`inspect` container stack thật, dữ liệu thật, gói pilot.

| Thư mục | Nội dung | Lệnh sinh lại |
|---|---|---|
| `e2e-2/` | Lượt `--suite all` seed 31: 35 PASS · 1 FAIL (FT06/ALG-01) · 1 SIMULATED; golden ×2, faults, RCA, recovery, load, phân tích ALG-01 offline | `.\scripts\finobs.ps1 test-all -Seed 31` |
| `e2e-1/` | Lượt E2E đầu (phát hiện BUG-19) | `.\scripts\finobs.ps1 test-e2e` |
| `faults-3/` | Faults chấm lại sau sửa BUG-21 (`rescored-*`) | `.\scripts\finobs.ps1 test-faults` |
| `golden-1/` | Golden độc lập | `run_e2e.py --suite golden` |
| `catalog-ab/` | A/B tái hiện BUG-15 (CATALOG_CLIENTS 1 vs 4) + số đếm chữ ký lỗi | `.\scripts\finobs.ps1 catalog-stress` (A); B cần `IT_CATALOG_CLIENTS=4` — chỉ trên stack test |
| `ops/` | Grafana, Marquez, Airflow, API container 8/8 + RAM | `.\scripts\finobs.ps1 ops-check` |
| `regression/` | ruff + 322 unit test; Spark 7/7 + Airflow 44/44 | `test-unit`, `test-integration` |
| `real-data/` | Preflight snapshot (chỉ đọc), provenance 2 profile, kế hoạch pilot 1 giờ | `tools/e2e/real_data_preflight.py`, `snapshot_index.py`, `real_pilot.py plan` |
| `real-stack-preserve/` | Danh sách container/volume stack thật lúc dừng + cách khôi phục | — |
