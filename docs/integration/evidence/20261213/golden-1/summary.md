# Integration run 20261213-golden-1

Thời điểm: 2026-12-13T14:03:36.064Z

| Trạng thái | Số bước |
|---|---|
| PASS | 9 |

| Bước | Kết quả | Ghi chú |
|---|---|---|
| preflight | PASS |  |
| stack test sẵn sàng | PASS |  |
| golden: producer -> Kafka | PASS | sinh 1087, giao 1087, DLQ 2 |
| golden: Kafka -> Bronze (đủ, không trùng offset) | PASS |  |
| golden: Bronze schema/payload/metadata | PASS |  |
| golden: Bronze -> Silver (khử trùng, bỏ trễ, chỉ crypto) | PASS |  |
| golden: Silver đúng quy tắc | PASS |  |
| golden: Gold OHLCV/VWAP khớp đáp án độc lập | PASS |  |
| golden: Gold cross-exchange spread | PASS |  |
