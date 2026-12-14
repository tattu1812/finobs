# Môi trường pilot FinObs

Đợt kiểm tra ngày 13–14/12/2026 theo giờ Việt Nam. Thời điểm đo trong JSON dùng UTC. [Kết quả môi trường](evidence/environment.json) và [cấu hình cách ly](evidence/index-and-isolation.json) chỉ lưu các trường cần đối chiếu.

## Điểm xuất phát

- Git xác nhận tag `finobs-e2e2-checkpoint` và HEAD của nhánh mới `feature/real-data-validation` cùng là `9d31a53843029628b8e2d79ae416050a33541dfe`. Không sửa main hay checkout tích hợp. Worktree do Codex quản lý trên C, truy cập bằng junction `D:\ki1\Big Data\finobs-real-data`. Dung lượng của gói và file tạm tính vào C.
- Đã tạo mới `.venv-it` bằng `scripts/finobs.ps1 setup` với Python 3.12.10, tạo `.env.it` từ mẫu qua preflight. Chỉ sao chép index và provenance của profile thư mục. `data/`, `.env.it`, venv, index, log, Parquet và báo cáo runtime đều được bỏ qua khi đưa lên Git.
- [Bằng chứng cũ](../evidence/20261213/README.md) ghi 322 test đã chạy, trong đó 4 skip. E2E-1 có một lỗi ở collector. E2E-2 có 35 PASS, 1 FAIL ở FT06, 1 SIMULATED. Golden hai lần và recovery đạt. A/B catalog có 150/150 commit với một kết nối trước và sau lần thử bốn kết nối bị treo. Không chạy lại toàn bộ synthetic.

## Kiểm kê trước tải

| Hạng mục | Quan sát |
|---|---|
| Windows | Intel Core Ultra 7 155H, 16 nhân, 22 luồng. Tổng RAM khả dụng cho hệ điều hành 15,70 GiB, trống 1,05 GiB khi kiểm lần đầu |
| Ổ đĩa | Ban đầu C 11,21 GiB, D 11,70 GiB, A 44,38 GiB trống. Khi tiếp tục ngày 14/12 lần lượt khoảng 17,90 / 11,68 / 44,38 GiB. Không dọn đĩa |
| Docker Desktop | Context desktop-linux, client và engine 29.9.2, Compose 5.6.1. WSL2 4 CPU, RAM 7,76 GiB, swap 8 GiB. Lần đầu WSL báo available 7.116 MiB |
| Tài nguyên có sẵn | 62 container đều dừng lúc đầu, 52 volume, 9 mạng. VHDX dữ liệu ban đầu 46.465.548.288 byte. Docker báo 14,64 GB image, 7,809 GB volume và 19,24 GB build cache |
| Kiểm tra | Preflight ban đầu và khi tiếp tục đều 26 OK, 0 WARN, 0 FAIL. 14 cổng test lúc đầu trống. Health xác nhận 14 dịch vụ lõi và 3 tác vụ init, Trino sẵn sàng, PostgreSQL đủ 3 bảng |

## Cách ly vận hành

Project thật `finobs` có mạng `finobs_finobs-network`, volume `finobs_*` và topic `raw.*`. Project thử nghiệm dùng `finobs-it_finobs-network`, `finobs-it_*` và `synth.*`. Kafka 19092, Trino 18081, Iceberg 18181, MinIO 29000/29001, PostgreSQL 15435, Spark UI 18082, Prometheus 19090, Alertmanager 19093, sink 19094, API 18090. Producer sàn bị khóa bằng profile, receiver cục bộ, không gửi Telegram, không dùng LLM. Cổng API chỉ bind loopback. Một số cổng hạ tầng gồm Kafka bind mọi interface, chỉ dùng trên máy và mạng tin cậy.

Đã kiểm Compose sau khi resolve và kiểm mount của container. Spark dùng `platform` và `config` của worktree mới, API đọc worktree tại `/app`, tất cả các bind của lõi chỉ đọc. Không mount A vào stack. SQLite catalog thử nghiệm dùng `CATALOG_CLIENTS=1`. File Compose trong WSL của stack thật chưa có khóa này. Không thay đổi hoặc khởi động stack thật.

Sau khi phiên bị gián đoạn, Docker Desktop đã tắt. Khi mở lại, một số dịch vụ Ops của test tự chạy. Đã dừng chúng, kiểm tra ID broker không đổi, khởi động lõi và sau đó chỉ bổ sung API bằng `--no-deps`. Không reset offset, database, catalog hoặc thay volume. Kiểm tra trực tiếp thấy partition Kafka ở `/tmp/kafka-logs` trong container, ngoài mount `/var/lib/kafka/data`. Xem [rủi ro lưu trữ](known-issues.md) trước bất kỳ thao tác tạo lại broker nào.
