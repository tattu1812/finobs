# Chạy kho lịch sử bằng Spark Batch, Iceberg và Trino

Dành cho snapshot `194418672198530857` của profile `laptop-dir-20261212`. Dùng worktree `feature/real-data-validation`, Docker Desktop Linux, Python trong `.venv-it` có cả `requirements-history.txt` và `requirements-test.txt`, biến cục bộ trong `.env.it` cùng các image Spark và Trino của dự án. Không dùng cấu hình hay volume của production.

## Kết quả ngày 14/12/2026

[Đối soát và thông số lần chạy](evidence/spark-batch.json) đã đạt PASS cho cả 15 ngày UTC từ 23/11 đến 07/12. Cả ba ngày đầu chỉ có dữ liệu trễ.

| Bảng | Bản ghi | Tệp dữ liệu | Commit |
|---|---:|---:|---:|
| Bronze | 123.535.902 | 127 | 15 |
| Silver | 123.244.647 | 108 | 12 |
| OHLCV 1 phút | 244.122 | 12 | 12 |
| Spread | 100.784 | 12 | 12 |

- 199.763 dòng trễ và 91.492 dòng trùng được loại. Silver giữ 12.233 dòng có cờ snapshot. Mọi giá trị decimal của từng nến đều khớp. Sai số spread lớn nhất là 2,85 × 10⁻¹⁴ điểm cơ bản khi làm tròn lên.
- Lần chạy đầu gom 52.634 tệp active bằng PyArrow từ 12 giờ 19, chồng thời gian với Spark đọc trực tiếp Parquet Bronze để tính Silver và Gold trong 31 phút 39 giây, khoảng 65.060 dòng đầu vào mỗi giây. Sau đó Spark ghi riêng bản sao Bronze vào cùng catalog trong 5 phút 49 giây. Trino đối soát mất 139 giây. Kết thúc kiểm tra dữ liệu khoảng 13 giờ 04 giờ Việt Nam. Mốc 14 phút của DuckDB thuộc lần chạy khác. Không suy ra thời gian phát lại Kafka từ các số này.
- Docker đo 33 mẫu trong lúc tính Silver và Gold. Mức cao nhất quan sát được của container Spark là 3,617 GiB và CPU 392,76% trên bốn CPU logic. Kích thước tệp VHDX lúc kết thúc pha này là 50.698.649.600 byte, gồm cả tài nguyên Docker ngoài batch. Không tạo checkpoint streaming mới.
- Ổ C xuống dưới ngưỡng 4 GiB nên bước gom tệp tạm dừng. Đã chuyển vùng đệm sang D, xác minh SHA-256 và chạy tiếp. Khi Spark dừng, đã kiểm tra SHA-256 cả 406 tệp của bản sao MinIO trước khi chuyển mount sang ổ D. Volume MinIO cũ chỉ có Silver và Gold tại thời điểm sao chép. **Không dùng volume cũ với catalog đã bổ sung Bronze.** Không xóa volume cũ.
- Chạy lại Bronze rồi chạy Silver và Gold đọc từ Iceberg giữ nguyên cả bốn snapshot ID và thống kê ngày. Đã giải phóng 651 tệp Parquet trung gian sau kiểm chứng, vẫn giữ manifest, nguồn, DuckDB, Iceberg. Khi chỉ kiểm tra chạy lại trên catalog đầy đủ, bỏ qua bước gom tệp. Nếu cần tái tạo staging trên máy này, dùng `--reserve-gib 3` khi đủ chỗ.
- 18 kiểm thử Python và 8 kiểm thử Spark qua. Cửa sổ BTC 11–12 UTC ngày 05/12/2026 có 112 nến và 507.870 giao dịch, thiếu 8 phút trên Binance. Kiểm thử Streamlit thấy ba biểu đồ thị trường và hai biểu đồ chất lượng. Đã so khớp API nến và 60 dòng thống kê của giờ demo ở cả hai cổng. Kiểm thử giả lập lỗi kết nối Trino trả dữ liệu DuckDB khớp API dự phòng. Còn cảnh báo tương thích NumPy của biểu đồ và cảnh báo thư viện kiểm thử.

Để chạy giao diện đã tích hợp thêm Kraken và VNStock, dùng [hướng dẫn bốn nguồn](four-markets.md). Các bước dưới đây dành cho chế độ phân tích ban đầu.

## Mở lại bản đã chạy trên laptop

Trong PowerShell tại gốc worktree, dùng cả hai tệp Compose dưới đây. Lệnh `start` dùng lại đúng container và mount đang có.

```powershell
$py = ".\.venv-it\Scripts\python.exe"
$env:FINOBS_BATCH_STORAGE = "D:\ki1\Big Data\finobs-it-batch-warehouse-194418672198530857"
$env:FINOBS_BATCH_STAGE = "D:\ki1\Big Data\finobs-it-batch-cache-194418672198530857"
$dc = @("compose","-p","finobs-it-batch","--env-file",".env.it","-f","infra/docker-compose.batch.yml","-f","infra/docker-compose.batch-storage.yml")
docker @dc start minio iceberg-rest trino
Invoke-RestMethod http://127.0.0.1:18083/v1/info
```

Đợi Trino trả `starting=false`. Nếu các cổng dashboard chưa chạy, đặt `$ui` bằng thư mục checkout Streamlit có `.venv-streamlit` và `streamlit_app`. Sau đó chạy lệnh sau.

```powershell
.\scripts\run-history.ps1 -DashboardRoot $ui -Batch -ApiPort 18092 -Port 8502
```

- Truy cập [thị trường qua Trino](http://127.0.0.1:8502/market_data). Kiểm tra trường `backend` của [nến](http://127.0.0.1:18092/ohlcv?symbol_std=BTC%2FUSD&limit=1) và [thống kê](http://127.0.0.1:18092/layers/stats). Hai API này dùng Trino. Khi truy vấn trả 503, trang kết quả chuyển sang DuckDB và ghi `backend=duckdb`. Kiểm tra snapshot hiện hành và SHA-256 DuckDB lúc khởi động API. Sau thay đổi catalog hoặc dữ liệu, chạy đối soát lại và khởi động lại API.
- Các metric lịch sử, cảnh báo và trust tiếp tục dùng kho [DuckDB](full-history.md). Dashboard dự phòng độc lập ở [8501](http://127.0.0.1:8501/market_data), API ở 18091. Dùng cùng script với `-DashboardRoot $ui` và bỏ ba tham số còn lại để mở lại bản dự phòng.
- Các dịch vụ chỉ dành cho thử nghiệm cục bộ. Không dùng các số đo lịch sử để kết luận trạng thái hiện tại của luồng trực tiếp. Không phát lại Kafka trong lần chạy batch này.

## Tái lập hoặc chạy tiếp

Dùng đúng biến ở trên. Cần giữ nguyên chỉ mục, thư mục dữ liệu, mã nguồn, catalog và thông tin truy cập của lần chạy. Khi khởi tạo trên máy mới, cần có snapshot đã kiểm chứng, kho DuckDB đối chiếu và các thư mục riêng trên đĩa đủ chỗ. Dùng thư mục MinIO trống chỉ khi tạo mới toàn bộ môi trường. Không trỏ catalog đã có sang thư mục trống.

```powershell
& $py -m tools.e2e.batch_stage
if ($LASTEXITCODE) { throw "Stage failed" }
docker @dc up -d --no-build --pull never iceberg-rest
if ($LASTEXITCODE) { throw "Catalog unavailable" }
docker @dc run --rm --no-deps -e FINOBS_BRONZE_ONLY=1 history
if ($LASTEXITCODE) { throw "Bronze failed" }
docker @dc run --rm --no-deps history
if ($LASTEXITCODE) { throw "Silver/Gold failed" }
docker @dc up -d --no-deps --no-build --pull never trino
```

Khi Trino sẵn sàng, chạy `& $py -m tools.e2e.batch_check`. Chỉ sử dụng báo cáo có trạng thái PASS và snapshot ID khớp. Báo cáo máy nằm ở `reports/integration/bulk/batch-check.json`. Một tiến trình ghi tại một thời điểm. Dừng các dịch vụ thử nghiệm bằng `docker @dc stop` khi cần, vẫn giữ cả catalog SQLite và thư mục MinIO đi kèm.

- PyArrow đọc đúng danh sách tệp active, kiểm tra SHA-256 của chỉ mục và metadata đã đăng ký, kiểm tra kích thước và số dòng từng tệp, giữ đủ 12 cột. Các tệp tạm theo ngày có SHA-256 riêng. Phải giữ các tệp `ready.json` để kiểm tra commit. Nếu thay đổi phiên bản PyArrow tạo ra byte khác, không ghi đè bộ đã xác thực.
- Spark 3.5.3 chạy `local[3]` trên một máy, dữ liệu trên MinIO, catalog Iceberg REST riêng, truy vấn bằng Trino. Spark tái sử dụng `parse_bronze`, `clean`, `ohlcv` và `spread` của dự án. Dùng UTC, loại trễ trên 600 giây, giữ snapshot Coinbase hợp lệ. Phạm vi khử trùng là từng ngày. Kho tham chiếu đã kiểm tra trùng ID xuyên giờ cho snapshot này.
- Mỗi commit Iceberg có ngày và mã băm manifest trong thuộc tính `finobs.day` và `finobs.input`. Chạy tiếp bỏ qua bảng đã commit cùng mã băm, từ chối commit xung đột. Bảng trống do tất cả dòng bị trễ không cần snapshot đầu ra. Không chạy hai bản ghi song song, không xóa lịch sử snapshot trong quá trình kiểm tra.
- Đối soát theo nguồn, mã và phút UTC. So sánh số Bronze và số trễ, tổng số Silver, cờ snapshot, số chiều mua, tổng ID, Kafka offset, giá và lượng. So sánh từng nến, VWAP, quote volume và ID đầu cuối bằng decimal chính xác. Spread dùng ngưỡng tuyệt đối 10⁻⁹ điểm cơ bản. Không khẳng định đã so từng byte payload hoặc mỗi dòng Silver.
