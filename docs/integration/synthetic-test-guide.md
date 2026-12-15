# Dữ liệu synthetic và tiêm lỗi

Công cụ: `tools/e2e/synthetic.py`. Sinh trade **hợp lệ contract** cho Binance, Coinbase, Kraken, VNStock,
tất định theo seed, rồi tiêm lỗi bằng `evaluation/injector/injector_v2.inject_fault_window` (taxonomy và
ground truth giống benchmark).

## Mô hình sinh

- Giá: GBM chung cho mỗi tài sản (BTC 60 000, ETH 3 000, SOL 150, XRP 0,6 USD), cộng chênh lệch cố định từng
  sàn vài bps → các sàn đi cùng nhau (điều kiện để C1 phân biệt sự cố dữ liệu với biến động thị trường).
- Số trade: Poisson, tốc độ tương đối binance 1,0 / coinbase 0,6 / kraken 0,3 / vnstock 0,2 × `eps`.
- Độ trễ ingest theo nguồn; VNStock chỉ sinh trong phiên HOSE (9:00–11:30, 13:00–14:45 giờ VN, thứ 2–6).
- Payload đúng định dạng từng sàn (binance `e/E/s/t/p/q/T/m/M`, coinbase `product_id/trade_id/price/size/time/side`,
  kraken `symbol/side/price/qty/ord_type/trade_id/timestamp`, vnstock `id/symbol/truncTime/matchPrice/matchVol/matchType`).
  Dạng VNStock là xấp xỉ VCI, chỉ cần qua contract và tới Bronze.
- Seed là chuỗi `seed:nguồn:mã:...` → đổi một nguồn không làm đổi dữ liệu nguồn khác.

## Profile

| Profile | Lịch sử (gửi dồn) | Live (theo đồng hồ) | eps | Tài sản | Lỗi |
|---|---|---|---|---|---|
| `golden` | — mốc cố định 2026-01-06 02:30Z, 5 phút | — | 1 | BTC, ETH + 2 mã VN | 3 trùng, 2 trễ 700 s, 2 đảo thứ tự 40 s, 2 sai schema, 1 đúng mốc phút |
| `smoke` | 4 phút | 2 phút | 2 | BTC, ETH | FT07 binance ETHUSDT |
| `normal` | 12 phút | 3 phút | 4 | 4 | không (đo báo giả) |
| `faults` | 15 phút | 9 phút | 4 | 4 | 11 lỗi FT01–FT10, FT12 + cú sốc SOL −4 % mọi sàn |
| `load` | 10 phút | 0 | 60 | 4 | không |

Đáp án golden (tính độc lập bằng Decimal, không dùng Spark): sinh 1 087, DLQ 2, Bronze 1 085 (VNStock 41),
Silver 1 039 (bỏ 2 trễ, 3 trùng, VNStock không vào silver), Gold OHLCV 30 dòng, spread 10 dòng.

## Lỗi trong profile `faults` (mỗi lỗi một cặp nguồn/mã riêng)

| Scenario | Lỗi | Nguồn / mã | Phút so với t0 | Detector kỳ vọng |
|---|---|---|---|---|
| faults-01-FT07 | schema drift | binance ETHUSDT | −6 → −5 | rule (contract_violation) |
| faults-02-FT12 | null spike | kraken XRP/USD | −4 → −3 | rule |
| faults-03-FT08 | type/precision | coinbase SOL-USD | −2 → −1 | rule |
| faults-04-FT02 | mất volume 95 % | binance XRPUSDT | 0 → 3 | zscore, rule |
| faults-05-FT03 | trùng sự kiện 60 % | coinbase ETH-USD | 1 → 3 | rule (trade_id_duplicate) |
| faults-06-FT05 | trễ/đảo thứ tự | kraken ETH/USD | 1 → 4 | historical_bounds, rule |
| faults-07-FT06 | lệch đồng hồ | binance SOLUSDT | 2 → 5 | historical_bounds |
| faults-08-FT10 | lệch giá chéo sàn | coinbase BTC-USD | 3 → 8 | cross_source_c1 |
| faults-09-FT01 | feed đứng | kraken SOL/USD | 3 → 9 | rule |
| faults-10-FT04 | phát lại lịch sử | coinbase XRP-USD | 4 → 6 | rule (trade_id) |
| faults-11-FT09 | giá bất thường | binance ETHUSDT | 5 → 7 | cross_source_c1 |
| faults-MKT-SOL | cú sốc thị trường (đối chứng) | mọi sàn SOL | 6 | **không** có alert C1 |

Lỗi có `phase=history_burst` được gửi dồn lúc bắt đầu: metric của chúng vẫn được collector tính lại (cửa sổ
25 phút), nhưng **độ trễ phát hiện chỉ đo cho lỗi `live`**.

Các ca C1 được phủ: mọi nguồn bình thường (normal), một nguồn sai giá (FT10, FT09), thiếu nguồn (FT01 làm
kraken SOL im), chỉ 2 nguồn (cặp có ít sàn trong phút thưa), biến động thị trường (MKT), nguồn chậm (FT01),
lệch đồng hồ (FT06).

## Chạy tay

```powershell
.venv-it\Scripts\python tools\e2e\synthetic.py --profile faults --seed 7 --t0 2026-12-14T03:00:00Z --dry-run --summary-out reports\integration\manual\faults.json
```

Gửi thật phải đi qua container trong mạng test (Kafka nội bộ `kafka:29092`):

```powershell
docker compose -p finobs-it --env-file .env.it -f infra/docker-compose.yml -f infra/docker-compose.it.yml --profile synthetic run --rm -T synthetic-producer --profile smoke --kafka kafka:29092 --namespace synth --raw-out /data/raw --pace live
```

`--namespace` không thể là `raw`, `bronze`, ... (bị `validate_namespace` từ chối).
