# Đếm chữ ký lỗi trong log (log gốc không đưa vào Git)

## Stack thật trước khi sửa (reports/integration/20261213-preserve-real-stack/logs)
- finobs-bronze-stream.log: SQLITE_BUSY_SNAPSHOT=0, 'ServiceFailureException'=356, 'CommitStateUnknown'=356, 'Traceback'=356
- finobs-silver-gold.log: SQLITE_BUSY_SNAPSHOT=0, 'ServiceFailureException'=538, 'CommitStateUnknown'=538, 'Traceback'=539
- finobs-iceberg-rest.log: SQLITE_BUSY_SNAPSHOT=3647, 'ServiceFailureException'=0, 'CommitStateUnknown'=0, 'Traceback'=0

## Phase B (CATALOG_CLIENTS=4, reports/integration/20261213-catalog-ab/logs)
- iceberg-rest-clients4.log: SQLITE_BUSY_SNAPSHOT=305, SQLITE_BUSY=307, 'ServiceFailureException'=0, 'CommitFailed'=84, 'Traceback'=0
- silver-gold-clients4.log: SQLITE_BUSY_SNAPSHOT=0, SQLITE_BUSY=0, 'ServiceFailureException'=10, 'CommitFailed'=0, 'Traceback'=11

Ghi chú: số đếm ở đây là **toàn bộ file log** (gồm cả phần trước/sau 10 phút đo trong `ab-summary.md`), nên lớn hơn số trong cửa sổ 10 phút (185 BUSY_SNAPSHOT / 189 HTTP 500 / 40 CommitFailed).
