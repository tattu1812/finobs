# Kịch bản demo (≈ 15 phút)

Mục tiêu: cho thấy dữ liệu đi hết đường Kafka → Spark → Iceberg → metric → detector → RCA → API/cảnh báo
trên dữ liệu synthetic, không đụng sàn thật, Telegram hay LLM trả phí.

## Chuẩn bị (trước buổi demo)

1. Tắt stack thật (xem `end-to-end-guide.md` §0).
2. `.\scripts\finobs.ps1 up-test -Ops` rồi `.\scripts\finobs.ps1 health` → `ready: true`.

## Diễn tiến

| Phút | Việc | Lệnh / nơi xem | Điều cần chỉ ra |
|---|---|---|---|
| 0 | Cách ly | `.\scripts\finobs.ps1 preflight` | project `finobs-it`, không token Telegram/LLM, không trỏ dữ liệu thật |
| 1 | Bắt đầu demo | `.\scripts\finobs.ps1 demo` | golden → so Bronze/Silver/Gold với đáp án độc lập; smoke live chạy 6 phút |
| 3 | Dữ liệu vào Bronze | Trino: `SELECT source, count(*) FROM iceberg.bronze.trades_raw WHERE kafka_topic LIKE 'synth.%' GROUP BY 1` | đủ 4 nguồn, VNStock có ở Bronze |
| 5 | Gold | `SELECT * FROM iceberg.gold.cross_exchange_spread ORDER BY minute DESC LIMIT 5` | spread nhỏ giữa 3 sàn |
| 8 | Metric + alert | Grafana `http://localhost:13000` (dashboard FinObs) hoặc `SELECT detector, source, symbol, ts FROM alerts ORDER BY ts DESC` | alert `rule_threshold` cho FT07 |
| 10 | RCA + API | `http://localhost:18090/docs` → `GET /incidents`, `GET /incidents/{id}?k=3` | ứng viên số 1 kèm bằng chứng; `mode: live` |
| 12 | Cảnh báo | `http://localhost:19094/alerts` | Alertmanager → alert-sink cục bộ, không Telegram |
| 13 | Báo cáo | `reports/integration/<run-id>/summary.md` | PASS/FAIL từng bước, không số liệu bịa |

## Nói rõ khi demo

- Agent chạy bằng **fake LLM** (SIMULATED), không phải LLM thật.
- Hiệu năng đo trên Docker Desktop 4 CPU / 7,8 GB: không suy ra năng lực production.
- Dữ liệu synthetic: chứng minh đường ống và detector, không thay cho đánh giá trên capture thật.
