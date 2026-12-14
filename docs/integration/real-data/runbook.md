# Chạy và kiểm lại pilot 1 giờ

Các bước dùng PowerShell trong worktree `feature/real-data-validation`. Mọi thời điểm dữ liệu dưới đây là UTC. Xem kết quả chạy đã lưu ở [final-status.md](final-status.md) trước. Trên stack đã có dữ liệu, dùng mục **Đọc lại**. Chỉ replay một lần vào cửa sổ rỗng. Không xóa output, checkpoint, volume hay reset offset để chạy lại.

## Chuẩn bị

Dùng Docker Desktop với context desktop-linux. Kiểm tra dung lượng ổ chứa VHDX, RAM và trạng thái từng project. Nếu broker cũ chứa dữ liệu trong lớp ghi của container như lần này, giữ nguyên container. Không chạy thao tác tạo lại Kafka hoặc thay đổi mount. Nếu hash cấu hình khác, dừng để đánh giá phương án di chuyển dữ liệu.

```powershell
git status --short --branch
git merge-base --is-ancestor finobs-e2e2-checkpoint HEAD
Get-PSDrive C,D,A
docker context show
docker ps -a --format '{{.Names}} {{.Status}}'
docker network ls
docker volume ls
.\scripts\finobs.ps1 setup
.\scripts\finobs.ps1 preflight
$py = ".\.venv-it\Scripts\python.exe"
$env:PYTHONUTF8 = "1"
$idx = "reports/snapshot-index/194418672198530857-laptop-dir-20261212"
$name = "20261205T1100Z-laptop-dir-20261212"
$pack = "data/pilot/$name"
$run = "reports/integration/pilot-$name"
$dc = @("compose","-p","finobs-it","--env-file",".env.it","-f","infra/docker-compose.yml","-f","infra/docker-compose.it.yml")
docker @dc config --quiet
docker @dc config --hash kafka
docker inspect finobs-it-kafka --format '{{index .Config.Labels "com.docker.compose.config-hash"}}'
```

Dùng lại hai tệp `active_index.csv`, `provenance.json` trong `$idx` từ bản tích hợp, kiểm SHA-256 theo [index-and-isolation.json](evidence/index-and-isolation.json). Không thay hash đăng ký. Kiểm tra các mount chỉ đọc trỏ đúng worktree, không mount ổ nguồn. Nếu cần tạo môi trường mới, chỉ tạo `.env.it` từ mẫu qua preflight và dùng venv riêng. Mỗi lệnh sau cần exit 0 trước khi sang bước tiếp.

```powershell
Get-FileHash "$idx/*"
& $py tools/e2e/real_data_preflight.py
.\scripts\finobs.ps1 up-test
.\scripts\finobs.ps1 health
.\scripts\finobs.ps1 pilot-plan
New-Item -ItemType Directory -Force data/pilot
& $py -m evaluation.bench.bronze_convert --archive A:\finobs-data\bronze_snapshot_final --index "$idx/active_index.csv" --provenance "$idx/provenance.json" --output $pack --start 2026-12-05T11:00:00Z --end 2026-12-05T12:00:00Z --binance-symbol BTCUSDT --coinbase-symbol BTC-USD
& $py tools/e2e/real_pilot.py verify --pack $pack
& $py tools/e2e/pilot_input.py --pack $pack --provenance "$idx/provenance.json"
& $py tools/e2e/real_audit.py baseline --pack $pack
```

Yêu cầu `ready=true`, đúng profile và 92 tệp, 504.754 dòng đã lọc, `contract_invalid=0`, `input.status=PASS`, `baseline.status=PASS`, 4 bảng rỗng trong cửa sổ mở rộng, 5 topic test mỗi topic 3 partition. Giữ nguyên snapshot và hash gói. Nếu lần chạy mới gặp output cũ, dùng worktree mới và catalog test rỗng đã được phê duyệt.

## Replay và kiểm tra

```powershell
& $py tools/e2e/real_pilot.py replay --pack $pack --confirm-real-data
& $py tools/e2e/real_pilot.py reconcile --pack $pack
& $py tools/e2e/real_audit.py check --pack $pack
& $py tools/e2e/pilot_storage.py --pack $pack
& $py -m evaluation.bench.pilot_historical --pack $pack
```

Replay kiểm lại hash, cửa sổ và watermark ngay trước khi gửi. `replay-start.json` khóa lần phát kể cả khi dừng giữa chừng. Nếu có dấu bắt đầu mà thiếu trạng thái cuối, không gửi lại. Kiểm tra callback, chênh offset, checkpoint và dữ liệu theo từng partition, tách phần chưa xác minh để quyết định sau. Nếu đã gửi đủ nhưng Spark còn xử lý, tiếp tục quan sát health, log và truy vấn đọc, không phát thêm. Ghi lỗi có nguyên nhân trước khi thử lại kiểm tra trên bản sao thư mục báo cáo riêng.

`pilot_storage.py` đọc trực tiếp Parquet qua MinIO bằng công cụ mc trong container và so checkpoint đã commit với watermark. Chạy sau khi batch Silver/Gold đã commit và trước workload mới. Lệnh hồi cứu không ghi vào Kafka hay PostgreSQL. Đọc riêng kết quả theo từng kịch bản, không dùng kết quả đó làm trạng thái live.

## Thử lại cùng batch trong catalog tạm

Khi cần lặp thử nghiệm, chỉ thực hiện lúc không có tải Spark khác và hai driver test đã xử lý hết. Đợt kiểm chứng tạm dừng hai driver bằng `docker stop finobs-it-silver-gold finobs-it-bronze-stream` sau khi lag bằng 0. Chạy lệnh sau ở gốc worktree. Nếu đã dừng driver, luôn khởi động lại kể cả khi phép thử lỗi và chờ health.

```powershell
$repo = (Get-Location).Path -replace "\\","/"
try {
    docker run --rm --network none --cpus=1.5 --memory=1664m --hostname localhost -v "${repo}:/repo:ro" -w /repo -e PYTHONDONTWRITEBYTECODE=1 finobs-spark:local sh -c 'PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip) python3 tools/e2e/pilot_retry.py data/pilot/20261205T1100Z-laptop-dir-20261212'
    if ($LASTEXITCODE -ne 0) { throw "Thử lại cùng batch thất bại" }
} finally {
    docker start finobs-it-bronze-stream finobs-it-silver-gold
    .\scripts\finobs.ps1 health -Wait 480
}
```

Lệnh đọc phút 11:06 của gói thật, giữ dữ liệu Spark trong container tạm rồi kiểm từng giá trị nghiệp vụ sau hai lần MERGE. Mong đợi dòng `PILOT_RESULT` có `differences=0` và 17.234 dòng Silver ở cả hai lần. Kiểm tra không phát lại Kafka, watermark không tăng, số dòng và snapshot trong catalog test không thay đổi. Thử nghiệm hồi cứu FT06 hiện trả mã 1 với hai ca FAIL, xem [chẩn đoán](observability-evaluation.md).

## Đọc lại

```powershell
Get-Content "$run/verify.json", "$run/reconcile.csv", "$run/audit.json", "$run/storage.json"
docker @dc --profile ops up --no-deps --no-build -d api
Invoke-RestMethod http://127.0.0.1:18090/health
& $py tools/e2e/dashboard_smoke.py --pilot "pilot-$name" --out "reports/integration/api-$(Get-Date -Format yyyyMMddHHmmss).json"
```

Lệnh bật API giả định lõi sẵn sàng và image API đã có. Hợp đồng cho Streamlit ở [dashboard-api-contract.md](../dashboard-api-contract.md). Khi không còn cần môi trường, dùng `.\scripts\finobs.ps1 stop-test` để giữ container và volume. Chạy hồi quy bằng `.\scripts\finobs.ps1 test-unit` và `.\scripts\finobs.ps1 test-integration` khi không có workload Spark khác. Kiểm tra `git diff --check`, chỉ đưa mã, tài liệu và chỉ số đã lọc vào Git.
