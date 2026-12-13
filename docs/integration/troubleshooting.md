# Xử lý sự cố

| Triệu chứng | Nguyên nhân thường gặp | Cách xử lý |
|---|---|---|
| `UnicodeEncodeError: 'charmap' codec` khi chạy Python | Console Windows cp1258 | Dùng `.\scripts\finobs.ps1` (đặt `PYTHONUTF8=1`) hoặc `$env:PYTHONUTF8="1"` |
| `.venv\Scripts\python.exe` báo không tìm thấy Python | `.venv` cũ tạo từ runtime Codex đã bị xóa | Dùng `.venv-it` (`.\scripts\finobs.ps1 setup`); không cần xóa `.venv` cũ |
| preflight FAIL "cổng ... đang dùng" | Stack thật hoặc dịch vụ khác giữ cổng | Đổi cổng trong `.env.it` (`IT_*_PORT`, `KAFKA_PORT`, ...) |
| preflight WARN "project finobs đang chạy" | Docker Desktop tự bật lại stack thật (`restart: unless-stopped`) | Tắt stack thật từ WSL (`docker compose ... stop`, không `-v`) trước khi E2E |
| `stack.py health` mãi chờ `bronze-stream` | Spark chưa nhận executor (thiếu RAM) hoặc chưa có topic `synth.*` | `.\scripts\finobs.ps1 logs -Service bronze-stream`; kiểm `kafka-init` exit 0; giảm tải: không dùng `-Ops` |
| Trino `"starting":true` lâu | JVM khởi động chậm khi VM thiếu RAM | Chờ; nếu > 5 phút: kiểm `docker stats` |
| Bronze không đủ số bản ghi | bronze-stream crash giữa chừng | Xem log; checkpoint đảm bảo chạy lại không mất/không trùng — `run_e2e.py` poll tới 7 phút |
| Silver ít hơn kỳ vọng golden | Đúng thiết kế nếu là bản trễ > 600 s, trùng khóa hoặc VNStock | So `expected` trong `golden.json` (đã trừ các ca này) |
| Không có alert nào khi chạy faults | collector chưa bắt kịp, hoặc detector-runner lỗi kết nối DB | Bước "collector bắt kịp cửa sổ" trong `test-results.json`; log `metrics-collector`, `detector-runner` |
| Alert-sink không nhận gì | Không có rule Prometheus nào firing (bình thường nếu pipeline khỏe) | Xem `http://localhost:19090/alerts`; rule `watchdog` luôn firing nếu có |
| API live trả 503 | Metric store không tới được | `health` → metrics-postgres; DSN dùng `METRICS_DB_PORT` trong `.env.it` |
| `compose run synthetic-producer` báo lỗi quyền ghi `/reports` | Bind mount Windows | Tạo trước `reports\integration` (stack.py up tự tạo) |
| `docker compose` báo không hiểu `!override` | Compose < 2.24 | Cập nhật Docker Desktop |
| Hết đĩa C: | Volume Docker + build cache (19 GB build cache tại thời điểm kiểm) | `docker builder prune` chỉ khi người dùng đồng ý; `down-test -Volumes` chỉ xóa volume test |
| bronze-stream / silver-gold restart liên tục, log `ServiceFailureException: 500`, `CommitStateUnknownException`; log iceberg-rest có `SQLITE_BUSY_SNAPSHOT` | BUG-15: catalog SQLite + pool nhiều kết nối | Đảm bảo `CATALOG_CLIENTS: "1"` cho iceberg-rest (đã có trong `infra/docker-compose.yml`); kiểm `docker exec finobs-it-iceberg-rest env`; chạy `catalog-stress` |
| silver-gold (stack thật) crash ngay khi khởi động: `FileNotFoundException`/`snapshot ... not found` | OBS-03: checkpoint trỏ snapshot bronze đã bị `expire_snapshots` | Không xóa checkpoint tự ý; rebuild silver/gold khoảng thiếu (`make reprocess`) rồi checkpoint mới — quyết định của nhóm |
| Gold đứng ở một phút cố định, Silver vẫn tăng; collector "bắt kịp cửa sổ" FAIL; C1 không bắn | BUG-19: đọc Silver bằng session khác (cache 30 s) | Đã sửa trong `silver_gold.py`; nếu tái diễn: kiểm `process_bronze_batch` dùng `batch.sparkSession` |
| Faults có hàng trăm alert "unmatched", độ trễ âm | BUG-20/21: ID tổng hợp/ghép alert sai cột thời gian | Đã sửa; alert được phân loại `pre_run`/`in_window`/`post_end` trong `faults-false-positives.json` |
| Lần chạy faults sau báo FP trong cửa sổ (C1, historical_bounds) | BUG-22: lịch sử 180 phút chồng lên lần trước | Harness tự chờ (`wait_no_overlap`, ≤ 25 phút); đừng ngắt bước chờ |
| FT06 không được phát hiện ở lần chạy thứ 2+ trên cùng stack | ALG-01: `historical_bounds` fit cả điểm đã alert | Giới hạn thuật toán, **không chỉnh ngưỡng**; stack mới (`down-test -Volumes`) cho kết quả sạch |
| Airflow `/health` lỗi `RemoteDisconnected` ngay sau `up-test -Ops` | webserver gunicorn chưa sẵn | Chờ ~30–60 s rồi `ops-check` lại |
| `catalog-stress` treo | Catalog đang lỗi (pool > 1) | Ctrl+C; xem log iceberg-rest; chạy `stack.py up` để tạo lại iceberg-rest với cấu hình chuẩn |

## Lệnh chẩn đoán nhanh

```powershell
.\scripts\finobs.ps1 health
```

```powershell
docker compose -p finobs-it --env-file .env.it -f infra/docker-compose.yml -f infra/docker-compose.it.yml ps -a
```

```powershell
docker exec finobs-it-trino trino --execute "SELECT kafka_topic, count(*) FROM iceberg.bronze.trades_raw GROUP BY 1"
```
