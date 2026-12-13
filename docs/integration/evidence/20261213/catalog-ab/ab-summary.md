# A/B tái hiện BUG-15 (restart loop) trên stack test — 2026-12-13

Công cụ: `tools/e2e/catalog_stress.py --threads 6 --commits 25` (6 luồng, mỗi luồng commit vào bảng riêng qua
Trino → Iceberg REST, không xung đột Iceberg giữa luồng). Chỉ `finobs-it-iceberg-rest` được dựng lại để đổi
`CATALOG_CLIENTS` (biến test `IT_CATALOG_CLIENTS`); bronze-stream và silver-gold chạy bình thường bên cạnh.

| Lần | CATALOG_CLIENTS | Commit thành công | SQLITE_BUSY (log iceberg-rest) | HTTP 500 | Silver-gold |
|---|---|---|---|---|---|
| A | 1 (bản sửa) | 150/150, 24,8 s | 0 | 0 | 0 restart |
| B | 4 (pool nhiều kết nối như trước khi sửa) | treo > 600 s (hết giờ, phải dừng) | 185 `SQLITE_BUSY_SNAPSHOT` (307 dòng `SQLITE_BUSY` tổng) | 189 | **11 lần crash → hết `on-failure:10` → exited**: 10 lần `ServiceFailureException: 500` tại `refresh_symbol_map → overwritePartitions` (cùng chữ ký với log stack thật), 1 lần `Connection refused` do chính thao tác dựng lại iceberg-rest |
| A2 | 1 (khôi phục) | 150/150, 87 s | 0 | 0 | 0 restart, running |

Kết luận: nguyên nhân restart loop được xác nhận bằng thực nghiệm có đối chứng; bản sửa `CATALOG_CLIENTS=1`
loại bỏ lỗi mà không tắt restart policy, không thêm sleep. Log: `logs/iceberg-rest-clients4.log`,
`logs/silver-gold-clients4.log`; số liệu: `A-clients1.json`, `A2-clients1-after-restore.json`.
