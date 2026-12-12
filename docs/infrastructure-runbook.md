# Runbook Vận hành Hạ tầng FinObs (PL-C)

## 1. Nguyên tắc an toàn (BẮT BUỘC)
- **TUYỆT ĐỐI KHÔNG** chạy `docker compose down -v`, `docker volume rm`, `docker system prune`, hoặc `rm -rf` vào thư mục dữ liệu.
- **KHÔNG** chỉnh sửa hay tắt `producer` hoặc `bronze-stream` khi không có kế hoạch bảo trì vì VM đang thu 14 ngày liên tục.

## 2. Kiểm tra sức khoẻ nhanh
```bash
make ps
make bronze-check
make official-check
docker logs finobs-producer --tail 20
```

## 3. Xử lý các sự cố thường gặp

| Tình huống | Dấu hiệu / Cảnh báo | Cách xử lý |
|---|---|---|
| **Ổ chứa file raw sắp đầy (< 10%)** | `RawVolumeAlmostFull`, `RawVolumeFillingUp` (Sprint 6) | Kiểm tra `df -h`, dọn log Docker cũ hoặc giảm `RETENTION_DAYS` của `backup.sh`. Không xoá volume MinIO/Kafka. Trên Docker Desktop còn phải kiểm **ổ của host**, xem mục 5. |
| **RAM thấp** | `docker stats --no-stream` (không còn alert `HostLowMemory`: stack không có node_exporter nên rule đó chưa bao giờ bắn) | Xem lại khuyến nghị giới hạn RAM Spark/Trino trong mục 4. |
| **Lệch đồng hồ > 250 ms** | `ClockSkew` (high, 15 phút) | Docker Desktop: bật profile `timesync` (`make timesync`). Linux: kiểm `chronyc tracking`. Ngày đồng hồ lệch thì số đo độ trễ không dùng được (manifest gói ngày ghi `latency_trustworthy: false`). |
| **Không còn heartbeat** | Dịch vụ ngoài (healthchecks.io) báo mất ping `HEARTBEAT_URL` | Prometheus, Alertmanager hoặc cả máy đã chết: mở máy, `make ps`, xem mục 5. |
| **detector-runner ngừng** | `DetectorRunnerStalled` | `docker logs finobs-detector-runner --tail 50`; thường do metric store tạm mất. |
| **Container chết / restart** | `TargetDown`, `ProducerDown`, `SparkWorkerDown` | Xem `docker logs <container> --tail 100`. Nếu chỉ 1 service chết, chạy `docker compose --env-file .env -f infra/docker-compose.yml restart <service>`. |
| **Mất mạng tới sàn** | `SourceStale`, `ProducerSilentWindow` | Producer tự reconnect với exponential backoff. Kiểm tra `data/raw/_ops/*.ops.jsonl` và kết nối DNS/Internet trên VM. |
| **Sau khi reboot VM** | Các container có `restart: unless-stopped` tự lên | Chờ 1–2 phút rồi chạy `make ps` và `make bronze-check` để xác nhận dòng dữ liệu tiếp tục. |

## 4. Khuyến nghị tối ưu bộ nhớ (rủi ro cao — cần duyệt trước khi áp dụng)
- Hiện tại `spark-worker` đặt `2G` và `trino` chưa giới hạn `mem_limit` trong `docker-compose.yml`. Trên VM 8 GB không swap, khuyến nghị thêm `deploy.resources.limits.memory` cho `trino` (`1536m`) và `marquez-api` (`512m`) trong một đợt bảo trì riêng sau khi kết thúc 14 ngày thu.

## 5. Bài học đợt thu 25–28/11/2026 (Sprint 6)

Đợt thu đầu chỉ được ~30 giờ dữ liệu trên ~3 ngày. Nguyên nhân và cách đã sửa:

| Sự cố | Nguyên nhân | Đã sửa (Sprint 6) |
|---|---|---|
| Spark, Trino, Prometheus, Marquez không lên lại sau khi Docker Desktop khởi động lại (26/11 07:25 UTC), pipeline đứng 52 giờ | Bind mount **file đơn lẻ** từ distro WSL; Docker Desktop khởi động trước WSL nên mount lỗi `not a directory`, container thoát mã 127 và không được thử lại | Cấu hình được `COPY` vào image (`infra/{spark,trino,prometheus,alertmanager,marquez}/Dockerfile`); `tests/test_infra_robustness.py` chặn mount file đơn lẻ quay lại |
| Không ai biết pipeline đứng | Prometheus/Alertmanager chết cùng; alert `Watchdog` bị đưa vào receiver `null` | Dead man's switch: đặt `HEARTBEAT_URL` (healthchecks.io, chu kỳ 5', grace 10'); Watchdog ping mỗi 5 phút |
| Đồng hồ lệch ~2 s cả ngày 26/11 | Đồng hồ máy ảo Docker Desktop trôi | `ClockSkew` nâng lên high, `for: 15m`; bật `timesync` |
| Ổ C: đầy 0 MB (28/11) | `docker_data.vhdx` (38 GB) và `ext4.vhdx` của WSL (38 GB) nằm trên ổ C | Chuyển ổ ảnh Docker (Settings -> Resources -> Advanced -> Disk image location) sang ổ có >= 50 GB trống; alert `RawVolumeAlmostFull` (chỉ thấy đĩa máy ảo) |
| `airflow-postgres`, `alertmanager` không tự lên lại | Thiếu `restart: unless-stopped` | Đã thêm; test kiểm mọi service chạy lâu dài |

**Ổ host trên Docker Desktop.** Prometheus chỉ thấy đĩa máy ảo Docker (`docker_data.vhdx` giãn động), không thấy ổ C: của Windows. Kiểm hằng ngày trên host:

```powershell
Get-PSDrive C | Select-Object Used, Free
```

**Docker Desktop không khởi động: `initializing Secrets Engine ... engine.sock ... The file cannot be accessed by the system`** (gặp 29/11 sau khi tắt Docker đột ngột). **KHÔNG** bấm *Reset to factory defaults* (xoá mọi volume, mất dữ liệu). Cách sửa: bấm *Quit*, đổi tên thư mục chứa file socket cũ rồi mở lại Docker Desktop (Windows không cho xoá trực tiếp file socket AF_UNIX):

```powershell
Rename-Item "$env:LOCALAPPDATA\docker-secrets-engine" "docker-secrets-engine.stale"
```

**Dung lượng cần cho 14 ngày.** Ngày 25/11 (đủ nhất, 688 phút ≈ 11,5 giờ thu) ghi ~115 MB file raw nén cho 3 sàn crypto; ước ~240 MB/ngày file raw khi thu đủ 24 giờ, cộng Kafka (giữ 7 ngày), Iceberg (bronze + silver + gold) và Prometheus: cần dự trữ >= 30 GB trống cho cả đợt.
