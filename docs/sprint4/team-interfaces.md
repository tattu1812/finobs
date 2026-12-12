# Hợp đồng Giao tiếp giữa các Vai — Sprint 4 (`docs/sprint4/team-interfaces.md`)

Tài liệu này là hợp đồng giao tiếp chính thức cho Sprint 4 giữa **5 vai**: DE, OB, PL, AI, EV.

---

## 1. DE (Data Engineer)

- **Nguồn chi tiết**: [`docs/sprint4/data-engineering-handoff.md`](data-engineering-handoff.md)
- **Metric Store (`metric_observations`)**:
  - Gap Detection (Binance & Coinbase): `trade_id_gap_count`, `trade_id_gap_missing_total`, `trade_id_duplicate_count`, `trade_id_out_of_order_count` — nhãn `source`, `symbol`.
  - Reconciliation D+1 (Binance): `reconciliation_match_ratio`, `reconciliation_missing_trades`, `reconciliation_extra_trades`, `reconciliation_value_mismatch` — nhãn `source="binance"`, `symbol`, `date="YYYY-MM-DD"`.
- **Data Contract YAML**:
  - [`config/contracts/gap_detection.contract.yaml`](../../config/contracts/gap_detection.contract.yaml)
  - [`config/contracts/reconciliation.contract.yaml`](../../config/contracts/reconciliation.contract.yaml)
- **Báo cáo đầu ra**: `reports/reconcile/YYYY-MM-DD.{md,json}`.

---

## 2. OB (Observability Engineer)

- **Sketch Profiling (`observability/collectors/sketch_profiler.py`)**:
  - Metric: `price_sketch_p50_{1m,5m}`, `price_sketch_p95_{1m,5m}`, `size_sketch_p95_{1m,5m}`, `trade_id_hll_distinct_{1m,5m}` — nhãn `source`, `symbol_canonical`.
  - Contract YAML: [`config/contracts/sketch_profiling.contract.yaml`](../../config/contracts/sketch_profiling.contract.yaml).
- **SLO Engine (`observability/slo/slo_engine.py`, `slos.yaml`)**:
  - Metric: `slo_target`, `slo_sli_current`, `slo_error_budget_remaining`, `slo_burn_rate` — nhãn `slo`, `pillar`, `source`, `symbol`.
  - Prometheus Alert Rules sinh tự động tại: [`infra/configs/prometheus/rules/slo-burn-rate-alerts.yml`](../../infra/configs/prometheus/rules/slo-burn-rate-alerts.yml).
  - Nhãn cảnh báo bắt buộc gửi sang PL & AI: `severity`, `pillar`, `slo`, `source`, `symbol`, `service`.

---

## 3. PL (Platform Engineer)

- **Alertmanager & Telegram**:
  - Service `alertmanager` (`prom/alertmanager:v0.28.1`, cổng `9093`), tự fallback về receiver `"null"` nếu thiếu `TELEGRAM_BOT_TOKEN` hoặc `TELEGRAM_CHAT_ID`.
  - Infra Alert Rules: [`infra/configs/prometheus/rules/infra-alerts.yml`](../../infra/configs/prometheus/rules/infra-alerts.yml) (`Watchdog`, `TargetDown`, `HostLowMemory`, `HostDiskAlmostFull`, `KafkaConsumerLagGrowing`, `BronzeWriteLatencyHigh`, `ProducerSilentWindow`, `BackupStale`).
- **Định dạng Payload Cảnh báo chuyển sang AI**:
  ```json
  {
    "alert_id": "A001",
    "alertname": "SLOBurnRate_trade_id_completeness_fast_page",
    "severity": "high",
    "source": "binance",
    "symbol": "BTC-USDT",
    "pillar": "completeness",
    "asset": "finobs:raw.binance.trade",
    "detected_at": "2026-11-26T03:05:00Z",
    "summary": "..."
  }
  ```
- **Sao lưu & Runbook**: [`infra/scripts/backup.sh`](../../infra/scripts/backup.sh), [`infra/scripts/restore.sh`](../../infra/scripts/restore.sh), [`docs/infrastructure-runbook.md`](../infrastructure-runbook.md).

---

## 4. AI (AI/RCA Engineer)

- **Đầu vào**: Danh sách cảnh báo chuẩn theo mục PL/OB ở trên (`observability/rca/incident_grouper.py`).
- **Đầu ra Incident JSON (`priority_ranker.export_ranked_json`)**:
  ```json
  [
    {
      "incident_id": "INC-1A2B3C4D",
      "alert_ids": ["A001", "A002"],
      "started_at": "2026-11-26T03:05:00Z",
      "ended_at": "2026-11-26T03:07:00Z",
      "affected_assets": ["finobs:raw.binance.trade", "finobs:bronze.trades_raw"],
      "sources": ["binance"],
      "symbols": ["ETH-USDT"],
      "severity": "high",
      "status": "open",
      "grouping_reasons": ["lineage_connected:...", "same_source:binance", "within_window:600s"],
      "impacted_nodes": [{"node_id": "...", "kind": "dataset", "name": "gold.ohlcv_1m", "tier": "gold", "distance": 4}],
      "priority_score": 138.0
    }
  ]
  ```
- **Tích hợp EV**: EV đọc `alerts` hoặc `incidents[].started_at` / `affected_assets` để chấm điểm MTTD và độ chính xác gộp.

---

## 5. EV (Evaluation & Documentation)

- **Injector v2 (`evaluation/injector/injector_v2.py`)**: Hỗ trợ 8 loại lỗi (`FT01`, `FT02`, `FT03`, `FT05`, `FT06`, `FT07`, `FT09`, `FT12`), mặc định `dry_run=True`, topic tiêm thử có tiền tố `test.`.
- **MTTD Harness (`evaluation/bench/mttd_harness.py`)**: Xuất kết quả benchmark ra `reports/bench/mttd_summary.{json,csv,md}`.
- **Phân tách kịch bản**: Nhóm chỉnh tham số (*tuning*) tách khỏi nhóm đánh giá (*eval*) theo `evaluation/scenarios/benchmark_split.yaml`.

---

# Hợp đồng Giao tiếp — Sprint 5

## PL (Sprint 5) — Công cụ phát lại (`infra/replay/replayer.py`)

- **Namespace & Topic cách ly**: mặc định `namespace="replay"` (`dry_run=True`), topic đích `replay.<source>.trade`. Từ chối chạy (`ReplayNamespaceError`) nếu trùng `raw`, `bronze`, `silver`, `gold`, `live`, `prod`, `finobs`.
- **Schema sự kiện đầu ra**: tuân theo `platform/contracts/raw_event.schema.json` (`1.0.0`); mã tổng hợp khi scale `10 → 100 → 500` đặt tên `SYNTH001USDT` / `SYNTH001-USDT` và gắn `transport.is_synthetic = true`.
- **Cách EV/OB gọi**: `python infra/replay/replayer.py --in <dir_or_csv> --speed max --namespace replay --seed 42 --out <path.jsonl>` hoặc `make replay`.
- **Metric báo cáo JSON**: `emitted_events`, `total_events`, `elapsed_seconds`, `throughput_eps`, `avg_detect_latency_ms`, `p95_detect_latency_ms`, `cpu_seconds`, `peak_ram_mb`, `progress_pct`, `synthetic_symbols`, `paused`.

---

## DE (Sprint 5) — Dashboard Stream Completeness & Backfill C2

- **Dashboard Grafana**: `dashboards/finobs-stream-completeness.json` (`uid: finobs-stream-completeness`), tự động provision vào thư mục `FinObs`. Dùng biến `$source`, `$symbol` và recording rule `finobs:*` trên `trade_id_gap_count`, `trade_id_gap_missing_total`, `reconciliation_match_ratio`, `reconciliation_missing_trades`, `ingest_delay_p95_ms`.
- **Backfill C2 (`observability/reconcile/backfill.py`)**: xuất `reports/reconcile/YYYY-MM-DD.{md,json}` và `coverage_summary.{md,json}`.
- **Trạng thái ngày đối soát**: `OK`, `MISSING_IN_STREAM`, `EXTRA_IN_STREAM`, `VALUE_MISMATCH`, `INCOMPLETE_DAY` (ngày thu dở dang), `OFFICIAL_NOT_AVAILABLE` (chưa có file chính thức).
- **Đo M3 (`observability/reconcile/measure_m3.py`)**: trả về `m3_gap_detect_latency_seconds` (< 60 s) và `m3_report_rate` (= 1.0).

---

## OB (Sprint 5) — Detector Interface & Baseline Detectors

- **Interface chung (`observability/detectors/base.py`)**: `BaseDetector.detect(observations) -> list[DetectorAlert]`.
  - `DetectorAlert`: `{detector, source, symbol, ts, detected_at, asset, score, severity, evidence, metric, labels}` — tương thích trực tiếp với `evaluation/bench/mttd_harness.py`.
- **Hai baseline**:
  - `ZScoreSingleSourceDetector` (`observability/detectors/zscore_single.py`): rolling z-score đơn nguồn (hỗ trợ `robust_mad`, warm-up `min_samples`, chống ô nhiễm cửa sổ, xử lý `std == 0` và `None`).
  - `HistoricalBoundsDetector` (`observability/detectors/historical_bounds.py`): dùng `KLLSketch` học phân vị `[lower_quantile, upper_quantile]` có nới biên `margin_factor`, tách biệt `fit()` và `detect()`.
- **Cấu hình**: [`config/detectors.yaml`](../../config/detectors.yaml).
- **CLI**: `python observability/detectors/run_baseline.py --input <obs.json> --detector both`.

---

## AI (Sprint 5) — Agent Chẩn đoán RCA v1 (ReAct + 5 Read-Only Tools)

- **5 Tool chỉ-đọc (`agent/tools/readonly_tools.py`)**: `read_metrics`, `read_lineage`, `query_table`, `read_incident`, `read_config`.
  - `query_table`: chỉ cho phép 1 câu lệnh `SELECT` trên allowlist bảng, `LIMIT <= 100`.
  - `read_config`: chỉ đọc trong `config/` và contract/catalog YAML, chặn `.env` và path traversal.
- **Đầu ra chẩn đoán (`agent/react_agent.py`)**:
  ```json
  {
    "incident_id": "INC-S002",
    "prompt_version": "v1.0.0",
    "status": "completed",
    "hypotheses": [
      {
        "rank": 1,
        "root_cause": "...",
        "suspected_asset": "finobs:raw.binance.trade",
        "confidence": 0.9,
        "evidence": [{"call_id": "call_001", "tool": "read_incident", "excerpt": "..."}],
        "suggested_remediation_text": "..."
      }
    ]
  }
  ```
- **Biến môi trường LLM (`.env.example`)**: `FINOBS_LLM_API_KEY`, `FINOBS_LLM_BASE_URL`, `FINOBS_LLM_MODEL`.

---

## EV (Sprint 5) — Baseline Suite, M2–M6 Targets & FinObs-Bench Expansion

- **Baseline Runner (`evaluation/bench/run_sprint5_baseline.py`)**: kết hợp `injector_v2`, detector baseline (giao diện `DetectorAlert` của OB, tự fallback sang stub nếu OB chưa merge) và `mttd_harness.py`. Xuất `reports/bench/sprint5_baseline.{json,csv,md}` với nhãn `is_preliminary: true`.
- **Phân tách kịch bản (`evaluation/bench/benchmark_split.yaml`)**: 11 kịch bản `tuning` và 11 kịch bản `eval` (tổng 22 kịch bản phủ 8 loại lỗi `FT01`–`FT12` + đối chứng).
- **Ngày biến động (`evaluation/volatile_days.yaml`)**: danh sách ngày mô phỏng/lịch sử và tiêu chí chọn ngày kiểm thử cảnh báo giả.
- **Mục tiêu M2–M6 sơ bộ**: [`docs/sprint5/targets-m2-m6.md`](../sprint5/targets-m2-m6.md), quy trình thí nghiệm [`docs/sprint5/experiment-protocol.md`](../sprint5/experiment-protocol.md), slide demo [`docs/sprint5/demo-slides-outline.md`](../sprint5/demo-slides-outline.md).

# Hợp đồng Giao tiếp — Sprint 6

## PL (Sprint 6) — Độ bền hạ tầng
- **Không bind mount file đơn lẻ từ host** (sự cố 26/11): cấu hình Spark, Trino, Prometheus, Alertmanager, Marquez nằm trong image (`infra/<service>/Dockerfile`). Sửa rule Prometheus rồi `make up` (có `--build`). CI chặn bằng `tests/test_infra_robustness.py`.
- **Dead man's switch**: `HEARTBEAT_URL` (`.env`) -> Alertmanager gửi alert `Watchdog` mỗi 5 phút (receiver `heartbeat`, `url_file`, không lộ URL trong config).
- **Metric mới của producer**: `finobs_producer_raw_volume_free_bytes`, `finobs_producer_raw_volume_size_bytes`; alert `RawVolumeAlmostFull`, `RawVolumeFillingUp`; `ClockSkew` nâng lên high (`for: 15m`). Bỏ `HostLowMemory`/`HostDiskAlmostFull` (dựa trên node_exporter không có trong stack).
- **Thử mở rộng**: `infra/replay/scalability.py` (`make scalability`), chỉ chạy trên máy không thu.

## DE (Sprint 6) — Gói ngày dữ liệu thật
- `platform/batch/export_day.py` (`make export-day DATE=...`): `data/real/<ngày>/<nguồn>.jsonl.gz` (raw_event đúng như producer nhận: **giữ thứ tự đến và bản trùng tự nhiên**; `--dedupe` để bỏ) + `manifest.json` (`records`, `duplicates`, `duplicates_removed`, `minutes_covered`, `gaps` > 5 phút, `truncated_files`, `is_partial_day`, `clock.latency_trustworthy`, `sha256`). Kiểm lại: `--verify`.
- File gzip cụt (producer bị tắt cứng) được đọc tới lần flush cuối, ghi trong `truncated_files`.

## OB (Sprint 6) — Detector C1, luật ngưỡng, detector-runner
- `observability/detectors/cross_source.py` (`cross_source_c1`): so mức giá và lợi suất phút của mỗi sàn với **trung vị mọi sàn** cho cùng tài sản (`base_asset`: BTCUSDT / BTC-USD / BTC/USD -> BTC). Evidence có `attribution`: `cross_sectional_median` (>= 3 sàn) hoặc `ambiguous_2_sources`.
- `observability/detectors/rules.py` (`rule_threshold`): luật `metric op threshold` trên metric cấu trúc (vi phạm contract, trùng/hở/đảo trade ID, feed im).
- `observability/detectors/features.py`: bản ghi raw (theo thứ tự đến) -> metric phút, `ts` = **cuối phút**.
- `observability/detectors/suite.py`: `run_suite(observations, config, history=...)` — một cấu hình (`config/detectors.yaml`) cho cả service lẫn bench. `zscore_single` có thêm `metrics` và `directions` (`trade_count_1m: down`).
- **Bảng `alerts`** (`observability/store/005_alerts.sql`): `alert_id` (băm detector|metric|source|symbol|ts, idempotent), `detector, metric, source, symbol, asset, ts, detected_at, severity, score, observed, baseline, evidence (jsonb), status, incident_id`.
- **Service `detector-runner`** (`observability/detectors/runner.py`, compose): mỗi 60 s đọc 180 phút metric store, cửa sổ phát hiện 10 phút; metric `finobs_detector_last_run_timestamp_seconds` (alert `DetectorRunnerStalled`).
- Collector thêm `close_price_1m` `{source, symbol_std}` từ `gold.ohlcv_1m` (đầu vào C1).

## AI (Sprint 6) — Bộ tool hợp nhất, LLM thật
- `ReadOnlyToolkit` là bộ tool duy nhất của agent; `Toolbox` chỉ là backend. Dựng: `ReadOnlyToolkit()` (giả), `.live(dsn, marquez_url, trino_url)` (thật: `list_alerts` đọc bảng `alerts`, `query_table` qua Trino/PostgreSQL), `.from_world(world, jobs=..., violation_store=...)` (kịch bản bench).
- Giao thức tool call chuẩn OpenAI: message `assistant` có `tool_calls[].id` đứng trước các message `tool` có `tool_call_id`. `call_NNN` là id nội bộ để trích bằng chứng.
- Kết quả `diagnose()` thêm `llm_model`, `llm_calls[]` (`prompt_tokens`, `completion_tokens`, `latency_s`), `cost_usd` (cần `FINOBS_LLM_PRICE_IN_PER_MTOK`, `FINOBS_LLM_PRICE_OUT_PER_MTOK`). Prompt `agent/prompts/react_v1_1.md` (`v1.1.0`).

## EV (Sprint 6) — FinObs-Bench trên dữ liệu thật
- `evaluation/bench/generate_scenarios.py` -> `evaluation/scenarios/generated/` (132 kịch bản: 110 sự cố, 11 loại lỗi; 22 đối chứng) + `evaluation/bench/benchmark_split_s6.yaml` (tách **theo thời gian**, eval 44 %). Schema v2 thêm `kraken` vào enum nguồn (thay đổi bổ sung, kịch bản cũ vẫn hợp lệ).
- Injector thêm `FT04_history_replay`, `FT08_type_precision`, `FT10_cross_source_mismatch` và `inject_fault_window` (tiêm theo khoảng thời gian).
- Runner `evaluation/bench/run_sprint6_eval.py` -> `reports/sprint6/bench_<split>.{json,csv}`; tuning `tune_detectors.py` (chỉ tập tuning, đóng băng `config/detectors.yaml`); RCA `run_rca_eval.py` -> `reports/sprint6/rca_<split>.json`.
- `run_sprint5_baseline.py` bỏ fallback stub (stub cũ đọc `fault_type` của kịch bản).
- `mttd_harness.evaluate_mttd(..., strict_after_start=True)` (Sprint 6 dùng): cảnh báo có `detected_at` đúng bằng `start_ts` là báo sớm, vì metric gắn `ts` = cuối phút nên phút đó chỉ chứa dữ liệu trước lỗi.
- Định nghĩa trade ID trong `features.py`: hở tính trên tập ID đã sắp; "đến muộn" = tới sau > 2 s so với lần đầu có ID lớn hơn (Coinbase gửi theo lô, mới nhất trước).
