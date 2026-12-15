# Hướng dẫn chạy end-to-end (stack test cách ly)

Mọi lệnh dưới đây chỉ chạm project Compose **`finobs-it`**: container `finobs-it-*`, volume `finobs-it_*`,
topic `synth.*`, cổng 1xxxx/2xxxx. Stack thật (`finobs`, chạy từ WSL `~/finobs`) không bị đổi.

## 0. Điều kiện

| Hạng mục | Yêu cầu | Lý do |
|---|---|---|
| Docker Desktop | đang chạy, Compose ≥ 2.24 (`!override`) | overlay dùng `!override` |
| RAM VM Docker | còn ≥ 5 GB trống | Kafka + MinIO + Iceberg + Trino + Spark (master, worker, 2 job) + PostgreSQL + Prometheus |
| Stack thật | **tắt** khi chạy E2E (VM 7,8 GB không đủ cho cả hai) | stack thật dùng ~5,2 GB |
| Đĩa | C: ≥ 10 GB, D: ≥ 3 GB | volume Docker nằm trên C: |
| Image | `finobs-spark:local`, `finobs-app:local`, `finobs-trino:local`, ... (đã build từ stack thật) | overlay không build lại, code mount chỉ đọc |

Tắt stack thật (không xóa gì), chạy trong WSL tại `~/finobs`:

```powershell
wsl -e bash -lc "cd ~/finobs && docker compose --env-file .env -f infra/docker-compose.yml --profile ops --profile timesync stop"
```

## 1. Chuẩn bị (một lần)

```powershell
.\scripts\finobs.ps1 setup
```

```powershell
.\scripts\finobs.ps1 preflight
```

`preflight` tạo `.env.it` từ `.env.it.example` nếu thiếu, rồi kiểm Python, gói, UTF-8, Docker, Compose,
RAM, image, cổng (kèm container đang giữ cổng), đĩa và cách ly (không trỏ `A:\finobs-data`, project phải là
`finobs-it`, không có token Telegram/LLM). Mọi FAIL phải sửa trước khi đi tiếp.

## 2. Dựng stack test

```powershell
.\scripts\finobs.ps1 up-test
```

Thêm `-Ops` để có Grafana (13000), Marquez (15000), Airflow (18080), API live (18090) — cần thêm ~2 GB RAM.
`up-test` chờ bằng **poll điều kiện** (`tools/e2e/stack.py health --wait 900`): container running/healthy,
init exit 0, Trino `/v1/info` hết `starting`, Iceberg `/v1/config`, Prometheus `/-/ready`, Alertmanager
`/-/healthy`, alert-sink, PostgreSQL đủ 3 bảng, log Spark có dòng khởi động query.

```powershell
.\scripts\finobs.ps1 health
```

## 3. Chạy kiểm thử

| Lệnh | Nội dung | Thời gian ước tính |
|---|---|---|
| `.\scripts\finobs.ps1 seed-test` | Gửi bộ golden (1 087 bản ghi) qua Kafka | 1 phút |
| `.\scripts\finobs.ps1 demo` | golden + smoke live (2 lỗi) + RCA | ~12 phút |
| `.\scripts\finobs.ps1 test-e2e` | golden (so đáp án Bronze/Silver/Gold) + faults live (11 lỗi + 1 cú sốc thị trường) + RCA + API live + agent (fake LLM) + Prometheus/Alertmanager | ~40 phút |
| `.\scripts\finobs.ps1 test-faults` | chỉ faults + RCA | ~35 phút |
| `.\scripts\finobs.ps1 test-recovery` | restart bronze-stream giữa luồng, collector, detector; dừng PostgreSQL 70 s; restart silver-gold | ~15 phút |
| `.\scripts\finobs.ps1 test-performance` | profile load (~10 phút dữ liệu, 60 trade/s cơ sở) | ~20 phút |
| `.\scripts\finobs.ps1 test-integration` | test Spark silver/gold + Airflow/reconcile trong container `--network none` | ~5 phút |
| `.\scripts\finobs.ps1 test-all` | e2e + recovery + performance + golden lần 2 (idempotent) — lượt E2E-2 | ~1,5–2 giờ |
| `.\scripts\finobs.ps1 ops-check` | Grafana, Marquez, Airflow, API container (cần `up-test -Ops`) | 1 phút |
| `.\scripts\finobs.ps1 catalog-stress` | 6 luồng × 25 commit đồng thời vào Iceberg REST; kỳ vọng 150/150, 0 `SQLITE_BUSY` (BUG-15) | 1–2 phút |
| `.\scripts\finobs.ps1 pilot-plan` | kế hoạch pilot dữ liệu thật 1 giờ — chỉ đọc index, không chuyển đổi | 10 giây |

Faults, recovery và `test-all` **tự chờ cách ly** (`wait_no_overlap`): nếu stack vừa chạy dữ liệu khác, lần
chạy mới chờ tới khi khoảng lịch sử 180 phút không còn chồng lên lần trước (tối đa 25 phút, ghi vào bước
"chờ cách ly lịch sử"). Đây là poll điều kiện, không phải sleep cố định.

Mỗi lần chạy ghi `reports/integration/<run-id>/`: `environment.json`, `preflight.json`,
`service-health.json`, `data-flow-summary.csv`, `test-results.json`, `fault-injection-results.csv`,
`performance.csv`, `rca-results.json`, `summary.md`, cùng tóm tắt từng lần phát (`golden.json`, `faults.json`...).
Chỉ ghi file của phần đã chạy. Exit code ≠ 0 nếu có bước FAIL/BLOCKED.

## 4. Cách đối soát số lượng

`run_e2e.py` đọc watermark Kafka trước/sau mỗi lần phát và chọn đúng bản ghi Bronze của lần đó bằng
`(kafka_topic, kafka_partition, kafka_offset)` trong khoảng — không phụ thuộc đồng hồ, không lẫn lần chạy
trước. Chuỗi đối soát: Generated → Kafka delivered (callback) → Published (watermark, tách DLQ) → Bronze
(Trino) → Silver/Gold (so với đáp án Decimal tính độc lập trong `synthetic.expected_layers`).

## 5. Dọn dẹp

Dừng, giữ nguyên container + volume (khuyên dùng giữa các ngày):

```powershell
.\scripts\finobs.ps1 stop-test
```

Gỡ hẳn stack test:

```powershell
.\scripts\finobs.ps1 down-test
```

`-Volumes` xóa thêm volume `finobs-it_*` (chỉ dữ liệu test). Không bao giờ dùng `docker system prune` hay
`docker compose down -v` không có `-p finobs-it`.

## 6. Chạy lại từ đầu (PowerShell, từ thư mục repo)

Mỗi khối là một lệnh. Dừng ở bước nào FAIL thì xem `reports\integration\<run-id>\summary.md` và
`troubleshooting.md`.

1. Kiểm môi trường (cổng, đĩa, cách ly, stack thật đang tắt):

```powershell
.\scripts\finobs.ps1 preflight
```

2. Kiểm nhanh không cần Docker (ruff + 322 unit test + contract + SLO, ~1 phút):

```powershell
.\scripts\finobs.ps1 test-unit
```

3. Test Spark + Airflow trong container (~2 phút):

```powershell
.\scripts\finobs.ps1 test-integration
```

4. Dựng stack test (~3–5 phút, chờ bằng health check):

```powershell
.\scripts\finobs.ps1 up-test
```

5. Kiểm catalog không còn lỗi đồng thời (BUG-15):

```powershell
.\scripts\finobs.ps1 catalog-stress
```

6. Golden nhanh (Expected 1 087 / DLQ 2 / Bronze 1 085 / Silver 1 039 / Gold 30 / Spread 10):

```powershell
.\.venv-it\Scripts\python.exe tools/e2e/run_e2e.py --suite golden
```

7. Lượt đầy đủ (chỉ khi cần, ~1,5–2 giờ):

```powershell
.\scripts\finobs.ps1 test-all -Seed 31
```

8. Dịch vụ ops (tùy chọn, thêm ~1–2 GB RAM):

```powershell
.\scripts\finobs.ps1 up-test -Ops
```

```powershell
.\scripts\finobs.ps1 ops-check
```

9. Dừng stack test, giữ dữ liệu:

```powershell
.\scripts\finobs.ps1 stop-test
```

Kết quả tham chiếu (2026-12-13): `test-all` seed 31 → 35 PASS, 1 FAIL (FT06 = ALG-01, giới hạn thuật toán),
1 SIMULATED (agent fake LLM). Exit code 1 do FT06 là **kỳ vọng hiện tại**, không phải hỏng môi trường.
