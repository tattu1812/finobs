# Hợp đồng giao tiếp giữa các thành phần (Phase 2)

Mỗi mục ghi: định dạng, ai ghi, ai đọc, cách kiểm và trạng thái nhất quán đã xác minh.
"Đã kiểm" = có unit test hoặc lệnh chạy cụ thể trong lần tích hợp này.

## 1. Envelope sự kiện thô (producer → Kafka / file raw)

- Schema: `platform/contracts/raw_event.schema.json` + schema riêng từng nguồn (`binance`, `coinbase`, `kraken`).
  VNStock dùng envelope chung + kiểm khóa payload (`PAYLOAD_KEYS` trong `validate.py`).
- Trường bắt buộc: `schema_version, event_id, source, symbol_native, symbol_canonical, event_type, event_time,
  ingest_time, sequence, transport, payload`.
- `event_id = <source>:<symbol_native>:<sequence>`; thời gian ISO-8601 UTC mili giây, hậu tố `Z`.
- `transport` có `additionalProperties: false`.
- Ghi: producer thật, `tools/e2e/synthetic.py`, `infra/replay/replayer.py`. Đọc: bronze-stream, collector,
  silver (qua `payload` JSON).
- Đã kiểm: 83/83 fixture hợp lệ; 8/8 fixture lỗi bị bắt; mọi bản ghi synthetic profile `normal` hợp lệ;
  profile `faults` chỉ có đúng 3 cặp bị tiêm lỗi schema (FT07/FT08/FT12) vi phạm (`tests/test_integration_tooling.py`).
- **Lệch đã phát hiện:** replayer `--num-symbols` thêm `transport.is_synthetic` → vi phạm `additionalProperties`
  → vào DLQ nếu gửi qua Kafka. Synthetic generator mới KHÔNG dùng trường này. Không sửa schema (đóng băng).

## 2. Topic Kafka

| Môi trường | Topic dữ liệu | DLQ | Ai tạo |
|---|---|---|---|
| Thật (`finobs`) | `raw.<nguồn>.trade` | `raw.dlq` | `kafka-init` gốc |
| Test (`finobs-it`) | `synth.<nguồn>.trade` (3 partition) | `synth.dlq` | `kafka-init` override |

- Key = `symbol_native`; value = envelope JSON; DLQ có header `finobs.errors` (JSON danh sách lỗi).
- `KafkaSink` từ chối namespace `raw`/`bronze`/... (`validate_namespace`) và mọi topic ngoài namespace.
- Bronze-stream test đọc `KAFKA_TOPIC_PATTERN='synth\.[a-z]+\.trade'` (không khớp `synth.dlq`).

## 3. Bảng Iceberg

| Bảng | Khóa / ngữ nghĩa | Ghi | Đọc |
|---|---|---|---|
| `bronze.trades_raw` (12 cột) | append-only; duy nhất theo `(kafka_topic, kafka_partition, kafka_offset)` | bronze-stream | silver-gold, Trino, export ngày |
| `silver.trades` | MERGE theo `(source, symbol, trade_id, event_ts)`; bỏ trễ > 600 s; chỉ crypto | silver-gold | gold, table_metrics, agent |
| `gold.ohlcv_1m` | 1 dòng/(source, symbol_std, minute); tính lại phút bị ảnh hưởng | silver-gold | table_metrics (C1), API |
| `gold.cross_exchange_spread` | 1 dòng/(symbol_std, minute) khi ≥ 2 sàn | silver-gold | table_metrics |

Trino trả TIMESTAMP có múi giờ dạng `2026-12-14 02:50:00.000000 UTC`: bộ đọc phải bỏ ` UTC` **trước**
khi đổi `T` (lỗi BUG-10 trong `bug-fix-report.md`).

## 4. Metric store (PostgreSQL)

- `metric_observations(metric_name, dimensions JSONB, observed_at, window_start, window_end, value, status,
  sample_count)`, duy nhất `(metric_name, dimensions, observed_at)`, ghi bằng upsert → tính lại cùng phút
  không tạo bản trùng. `status='ok'` ⇔ `value IS NOT NULL`.
- Danh mục metric: `observability/metric_catalog.yaml`. Đã bổ sung 3 metric mà `config/detectors.yaml` dùng:
  `trade_id_duplicate_count_1m`, `trade_id_out_of_order_count_1m`, `trade_id_gap_missing_1m`
  (dimensions `{source, symbol_canonical}`, theo phút ĐẾN, cùng hàm `features._trade_id_flags` của bench).
- `alerts(alert_id UNIQUE, detector, metric, source, symbol, asset, ts, detected_at, severity, score, observed,
  baseline, evidence JSONB, status, incident_id)`. `ts` = thời điểm bất thường; `detected_at` = lúc runner ghi.

## 5. Lineage

- Tên job OpenLineage thật: `producer`, `bronze_trades`, `silver_trades`, `gold_ohlcv`; dataset
  `finobs:raw.<nguồn>.trade` → `finobs:bronze.trades_raw` → `finobs:silver.trades` → `finobs:gold.*`.
- `observability/rca/live_rca.py` có bản tĩnh `STATIC_JOBS` khớp tên thật, dùng khi Marquez không chạy
  (`lineage_source = static | static_fallback | marquez`).
- **Lệch:** `agent/tools/fake_world.py` dùng `ingest_*`, `silver_dedup` và chỉ có Binance/Coinbase. Chỉ ảnh
  hưởng chế độ offline của agent; không sửa để không đổi kết quả benchmark agent cũ.

## 6. API (FastAPI)

| Endpoint | Snapshot (mặc định) | Live (`FINOBS_API_MODE=live`) |
|---|---|---|
| `GET /health` | `{"status":"ok","mode":"synthetic_replay"}` | `mode=live`, `backend` = ping metric store; 503 nếu DB không tới được |
| `GET /incidents` | từ snapshot | từ `LiveRca` trên bảng alerts trong `FINOBS_API_LOOKBACK_MINUTES` (mặc định 180), cache 15 s |
| `GET /incidents/{id}?k=` | 1 ≤ k ≤ 50 (422 nếu sai), 404 nếu không có | như snapshot |
| `GET /sources/trust` | snapshot | từ `evidence.source_trust_score` của alert C1 |
| `GET /slo` | `observability/slo/slos.yaml` | như snapshot |

Live không bao giờ trả dữ liệu cũ khi backend lỗi: trả 503.

## 7. Cảnh báo

- Thật: Alertmanager entrypoint sinh receiver Telegram từ `TELEGRAM_*`.
- Test: `infra/configs/alertmanager/it/alertmanager.it.yml` → webhook `http://alert-sink:8080/alertmanager`
  (`tools/e2e/alert_sink.py`, ghi JSONL trong volume `finobs-it_alert_sink_data`), `TELEGRAM_*` và
  `HEARTBEAT_URL` bị ép rỗng trong overlay; test `ComposeOverlayTest` khóa điều này.

## 8. Ground truth tiêm lỗi

Mỗi lỗi: `scenario_id, fault_type, kind (data_incident|market_event), source, symbol, symbol_canonical,
affected_asset, start_ts, end_ts, seed, intensity, affected_records, actual_affected_records,
expected_detectors, phase (history_burst|live)`. Sinh bởi `evaluation/injector/injector_v2.inject_fault_window`
(không đổi taxonomy, không đổi ground truth benchmark cũ).
