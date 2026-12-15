"""detector-runner: chạy bộ detector liên tục trên metric store (OB-2, Sprint 6).

Mỗi chu kỳ (mặc định 60 s):
  1. đọc ``metric_observations`` (status = ok) của các metric detector cần, trong ``lookback`` phút;
  2. phần cũ hơn ``window`` phút là lịch sử (warm-up / fit), phần mới là cửa sổ phát hiện;
  3. chạy ``observability.detectors.suite.run_suite`` với ``config/detectors.yaml``;
  4. ghi cảnh báo vào bảng ``alerts`` (idempotent theo ``alert_id``).

CHỈ ĐỌC metric store và CHỈ GHI bảng ``alerts``: không chạm producer, Kafka, Iceberg (an toàn
cho đợt thu 14 ngày). Có endpoint Prometheus (``--metrics-port``) để alert ``DetectorRunnerStalled``.

    FINOBS_METRIC_DSN=postgresql://... python observability/detectors/runner.py --every 60
    python observability/detectors/runner.py --once      # chạy một lần rồi thoát
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from observability.detectors.suite import load_config, run_suite  # noqa: E402

# metric store -> tên metric detector dùng
METRICS = {
    "trade_count_1m": "trade_count_1m",
    "ingest_delay_p95_ms": "ingest_delay_p95_ms",
    "contract_violation_count_1m": "contract_violation_count_1m",
    "last_live_trade_age_seconds": "last_live_trade_age_seconds",
    "close_price_1m": "close_price",
    # Sprint 9 (tích hợp): metric chuỗi trade ID do metrics-collector tính (cùng định nghĩa bench),
    # đầu vào của các luật trade_id_* trong config/detectors.yaml.
    "trade_id_duplicate_count_1m": "trade_id_duplicate_count_1m",
    "trade_id_out_of_order_count_1m": "trade_id_out_of_order_count_1m",
    "trade_id_gap_missing_1m": "trade_id_gap_missing_1m",
}
SYMBOL_KEYS = ("symbol_canonical", "symbol_std", "symbol_native", "symbol")


def _iso(dt: datetime) -> str:
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def alert_id(alert: dict[str, Any]) -> str:
    key = "|".join(str(alert.get(k, "")) for k in ("detector", "metric", "source", "symbol", "ts"))
    return "AL-" + hashlib.sha1(key.encode("utf-8")).hexdigest()[:16]


def row_to_observation(metric_name: str, dimensions: dict, ts: datetime, value) -> dict[str, Any] | None:
    metric = METRICS.get(metric_name)
    if metric is None or value is None:
        return None
    source = dimensions.get("source")
    if not source:
        return None
    symbol = next((dimensions[k] for k in SYMBOL_KEYS if dimensions.get(k)), "all")
    return {"ts": _iso(ts), "source": source, "symbol": symbol, "metric": metric,
            "value": float(value), "asset": f"finobs:raw.{source}.trade"}


def _baseline(evidence: dict) -> float | None:
    for key in ("center", "baseline_bps", "reference_price", "others_median_return_bps", "upper_bound"):
        if isinstance(evidence.get(key), (int, float)):
            return float(evidence[key])
    for sub in ("level", "return"):
        if isinstance(evidence.get(sub), dict):
            found = _baseline(evidence[sub])
            if found is not None:
                return found
    return None


def _observed(alert: dict) -> float | None:
    ev = alert.get("evidence") or {}
    for key in ("value", "price"):
        if isinstance(ev.get(key), (int, float)):
            return float(ev[key])
    for sub in ("level", "return"):
        if isinstance(ev.get(sub), dict):
            for key in ("price", "return_bps"):
                if isinstance(ev[sub].get(key), (int, float)):
                    return float(ev[sub][key])
    return None


class MetricSource(Protocol):
    def fetch(self, metrics: list[str], start: datetime, end: datetime) -> list[dict[str, Any]]: ...


class AlertSink(Protocol):
    def write(self, alerts: list[dict[str, Any]]) -> int: ...


class PostgresMetricSource:
    def __init__(self, dsn: str | None = None, connect=None):
        if connect is None:
            import psycopg

            def connect():
                return psycopg.connect(dsn, connect_timeout=5)
        self._connect = connect

    def fetch(self, metrics: list[str], start: datetime, end: datetime) -> list[dict[str, Any]]:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute("""
                SELECT metric_name, dimensions, COALESCE(window_end, observed_at), value
                FROM metric_observations
                WHERE metric_name = ANY(%s) AND status = 'ok'
                  AND observed_at >= %s AND observed_at < %s
                ORDER BY observed_at""", (metrics, start, end))
            rows = cur.fetchall()
        out = []
        for name, dims, ts, value in rows:
            dims = dims if isinstance(dims, dict) else json.loads(dims)
            obs = row_to_observation(name, dims, ts, value)
            if obs:
                out.append(obs)
        return out


class PostgresAlertSink:
    def __init__(self, dsn: str | None = None, connect=None):
        if connect is None:
            import psycopg

            def connect():
                return psycopg.connect(dsn, connect_timeout=5)
        self._connect = connect

    def write(self, alerts: list[dict[str, Any]]) -> int:
        if not alerts:
            return 0
        inserted = 0
        with self._connect() as conn, conn.cursor() as cur:
            for a in alerts:
                cur.execute("""
                    INSERT INTO alerts (alert_id, detector, metric, source, symbol, asset, ts, detected_at,
                                        severity, score, observed, baseline, evidence)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                    ON CONFLICT ON CONSTRAINT unique_alert_id DO NOTHING""", (
                    a["alert_id"], a["detector"], a["metric"], a["source"], a["symbol"], a["asset"],
                    a["ts"], a["detected_at"], a["severity"], a["score"], _observed(a),
                    _baseline(a.get("evidence") or {}), json.dumps(a.get("evidence") or {}, ensure_ascii=False),
                ))
                inserted += cur.rowcount or 0
            conn.commit()
        return inserted


def run_once(source: MetricSource, sink: AlertSink, config: dict[str, Any], now: datetime, *,
             lookback_minutes: int = 180, window_minutes: int = 10) -> dict[str, Any]:
    start = now - timedelta(minutes=lookback_minutes)
    window_start = _iso(now - timedelta(minutes=window_minutes))
    observations = source.fetch(sorted(METRICS), start, now)
    history = [o for o in observations if o["ts"] < window_start]
    window = [o for o in observations if o["ts"] >= window_start]
    diagnostics: list[dict[str, Any]] = []
    alerts = run_suite(window, config, history=history, diagnostics=diagnostics) if window else []
    for a in alerts:
        a["alert_id"] = alert_id(a)
    written = sink.write(alerts)
    return {
        "observations": len(observations),
        "window": len(window),
        "alerts": len(alerts),
        "inserted": written,
        "diagnostics": diagnostics,
    }


def log_summary(stats: dict[str, Any]) -> dict[str, Any]:
    """Dòng log mỗi chu kỳ: chỉ số đếm, KHÔNG in cả danh sách diagnostics.

    diagnostics phủ toàn bộ 180 phút lookback cho mọi tài sản (~128 KB mỗi tài sản mỗi chu kỳ,
    ~1,3 GB log/ngày với 7 tài sản). Chi tiết đã có ở metric Prometheus finobs_c1_*."""
    out = {k: v for k, v in stats.items() if k != "diagnostics"}
    diagnostics = stats.get("diagnostics") or []
    latest: dict[str, str] = {}
    for d in diagnostics:
        latest[str(d.get("asset_std", "unknown"))] = str(d.get("classification", "unknown"))
    out["diagnostics"] = len(diagnostics)
    out["c1_latest"] = dict(sorted(latest.items()))
    return out


def _publish_c1_diagnostics(stats: dict[str, Any], gauges: dict[str, Any]) -> None:
    """Publish the latest C1 diagnostics without creating high-cardinality labels."""
    latest_by_asset: dict[str, dict[str, Any]] = {}
    for diagnostic in stats.get("diagnostics", []):
        asset = str(diagnostic.get("asset_std", "unknown"))
        latest_by_asset[asset] = diagnostic

    for asset, diagnostic in latest_by_asset.items():
        for classification in (
            "normal", "market_event", "data_incident", "ambiguous", "insufficient_data", "unknown"
        ):
            gauges["classification"].labels(classification=classification, asset=asset).set(0)
        gauges["classification"].labels(
            classification=str(diagnostic.get("classification", "unknown")), asset=asset
        ).set(1)
        for source, detail in (diagnostic.get("sources") or {}).items():
            labels = {"source": str(source), "asset": asset}
            gauges["trust"].labels(**labels).set(float(detail.get("trust_score") or 0.0))
            gauges["robust_z"].labels(**labels).set(float(detail.get("robust_z") or 0.0))
            gauges["change_probability"].labels(**labels).set(float(detail.get("change_probability") or 0.0))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--every", type=float, default=60.0)
    ap.add_argument("--lookback-minutes", type=int, default=180)
    ap.add_argument("--window-minutes", type=int, default=10)
    ap.add_argument("--config", default=str(ROOT / "config" / "detectors.yaml"))
    ap.add_argument("--metrics-port", type=int, default=0)
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args(argv)

    dsn = os.environ.get("FINOBS_METRIC_DSN")
    if not dsn:
        print("cần FINOBS_METRIC_DSN", file=sys.stderr)
        return 2
    from observability.store.apply import apply

    apply(dsn)  # bảng alerts có cả trên metric store tạo từ sprint trước
    source, sink = PostgresMetricSource(dsn), PostgresAlertSink(dsn)

    last_run = alerts_total = None
    c1_gauges: dict[str, Any] = {}
    if args.metrics_port:
        from prometheus_client import Counter, Gauge, start_http_server

        start_http_server(args.metrics_port)
        last_run = Gauge("finobs_detector_last_run_timestamp_seconds", "Lần chạy detector thành công gần nhất")
        alerts_total = Counter("finobs_detector_alerts_inserted_total", "Cảnh báo mới ghi vào bảng alerts")
        c1_gauges = {
            "trust": Gauge("finobs_c1_source_trust_score", "Điểm tin cậy C1 theo source và asset", ["source", "asset"]),
            "robust_z": Gauge("finobs_c1_residual_robust_z", "Robust z của residual C1", ["source", "asset"]),
            "change_probability": Gauge(
                "finobs_c1_change_probability", "Xác suất change point BOCPD của C1", ["source", "asset"]
            ),
            "classification": Gauge(
                "finobs_c1_classification", "Phân loại C1 hiện tại", ["classification", "asset"]
            ),
        }

    while True:
        config = load_config(Path(args.config))
        try:
            stats = run_once(source, sink, config, datetime.now(timezone.utc),
                             lookback_minutes=args.lookback_minutes, window_minutes=args.window_minutes)
            print(f"[detector] {json.dumps(log_summary(stats))}", flush=True)
            if last_run is not None:
                last_run.set_to_current_time()
                alerts_total.inc(stats["inserted"])
                _publish_c1_diagnostics(stats, c1_gauges)
        except Exception as exc:  # noqa: BLE001 — DB tạm mất: ghi log, chu kỳ sau thử lại
            print(f"[detector] lỗi: {exc}", file=sys.stderr, flush=True)
            if args.once:
                return 1
        if args.once:
            return 0
        time.sleep(args.every)


if __name__ == "__main__":
    raise SystemExit(main())
