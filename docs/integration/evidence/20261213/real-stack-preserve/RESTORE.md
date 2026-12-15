# Khôi phục stack thật `finobs` (local, laptop)

Dừng lúc 2026-12-13 bằng `docker stop` (không xóa container/volume). 27 container, 12 volume `finobs_*`
(xem `containers.tsv`, `volumes.txt`, `inspect-redacted.json`). Checkpoint Spark ở volume `finobs_spark_checkpoints`,
dữ liệu raw ở `finobs_raw_data`, Kafka ở `finobs_kafka_data`, Iceberg ở `finobs_minio_data` + `finobs_iceberg_catalog_data`.

Khôi phục nguyên trạng (container cũ, cùng cấu hình) — chạy trong PowerShell:

    docker start $(docker ps -aq --filter "label=com.docker.compose.project=finobs" --filter "status=exited")

Hoặc theo compose gốc, trong WSL:

    wsl -e bash -lc "cd ~/finobs && docker compose --env-file .env -f infra/docker-compose.yml --profile ops --profile timesync up -d"

Lưu ý: `restart: unless-stopped` — vì đã `docker stop`, stack KHÔNG tự bật lại khi Docker Desktop khởi động.
Nguồn thu thật duy nhất là VM Azure `finobs-collector`; stack local chỉ là bản sao trên laptop.

## Cập nhật sau E2E (2026-12-13) — ĐỌC TRƯỚC KHI KHÔI PHỤC

1. `docker start` container cũ sẽ **lặp lại restart loop** (BUG-15): container cũ vẫn có iceberg-rest với pool
   nhiều kết nối. Phải đưa thay đổi `CATALOG_CLIENTS: "1"` (service `iceberg-rest`, `infra/docker-compose.yml` của
   worktree này) sang `~/finobs` rồi dùng lệnh `up -d` ở trên (compose tự tạo lại iceberg-rest, volume giữ nguyên).
   Kiểm: `docker exec finobs-iceberg-rest env | grep CATALOG_CLIENTS` → `1`.
2. silver-gold thật có thể vẫn crash vì OBS-03 (checkpoint trỏ snapshot bronze đã expire). Không xóa checkpoint tự ý;
   quyết định rebuild (`make reprocess`) + checkpoint mới trước khi bật silver-gold.
3. Nếu chỉ cần chạy thử nghiệm trên laptop, **không cần** bật lại stack thật: stack test `finobs-it` đủ cho pilot.
