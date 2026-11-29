"""
Backend thật cho get_contract_violations và get_job_runs (Sprint 3, AI-5).

  ViolationStore  đọc metric store: contract_violation_count_1m / _rate_1m (số đã kiểm, số vi phạm)
                  + bảng contract_violation_samples (lỗi cụ thể, mã, event_id) do collector ghi.
  MarquezRuns     đọc API runs của Marquez. Mọi job đều phát OpenLineage (producer, job Spark,
                  DAG Airflow) nên một nguồn này phủ cả job streaming lẫn batch.

Giới hạn: by_error và by_symbol đếm trên MẪU (collector giữ tối đa 20 mẫu mỗi nguồn mỗi phút),
còn checked / invalid là số đầy đủ từ metric.
"""

from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timezone
from urllib.parse import quote

NAMESPACE = "finobs"


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    value = value.astimezone(timezone.utc)
    return value.strftime("%Y-%m-%dT%H:%M:%S.") + f"{value.microsecond // 1000:03d}Z"


def _parse(text: str | None) -> datetime | None:
    if not text:
        return None
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


class ViolationStore:
    def __init__(self, dsn: str | None = None, connect=None):
        if connect is None:
            import psycopg

            def connect():
                return psycopg.connect(dsn, connect_timeout=5)

        self._connect = connect

    def violations(self, source: str, start: datetime, end: datetime, sample_limit: int) -> dict:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute("""
                    SELECT metric_name, window_start, value, sample_count
                    FROM metric_observations
                    WHERE metric_name IN ('contract_violation_count_1m', 'contract_violation_rate_1m')
                      AND dimensions @> %s::jsonb AND status = 'ok'
                      AND window_start >= %s AND window_start < %s""",
                               (json.dumps({"source": source}), start, end))
                metric_rows = cursor.fetchall()
                cursor.execute("""
                    SELECT event_id, checked_at, errors, symbol_native
                    FROM contract_violation_samples
                    WHERE source = %s AND ingest_minute >= %s AND ingest_minute < %s
                    ORDER BY ingest_minute, id""", (source, start, end))
                samples = cursor.fetchall()

        checked = sum(int(n or 0) for name, _, _, n in metric_rows if name == "contract_violation_rate_1m")
        invalid = sum(int(v or 0) for name, _, v, _ in metric_rows if name == "contract_violation_count_1m")
        bad_minutes = [ts for name, ts, v, _ in metric_rows if name == "contract_violation_count_1m" and v]
        by_error, by_symbol = Counter(), Counter()
        for _, _, errors, symbol in samples:
            errors = errors if isinstance(errors, list) else json.loads(errors)
            by_error.update(errors)
            by_symbol[symbol or "?"] += 1
        return {
            "source": source, "start": _iso(start), "end": _iso(end),
            "checked": checked, "invalid": invalid,
            "invalid_rate": round(invalid / checked, 6) if checked else None,
            "first_violation_at": _iso(min(bad_minutes)) if bad_minutes else None,
            "by_error": [{"error": e, "count": c} for e, c in by_error.most_common()],
            "by_symbol": dict(by_symbol),
            "samples": [
                {"event_id": event_id or "?", "checked_at": _iso(checked_at),
                 "errors": errors if isinstance(errors, list) else json.loads(errors)}
                for event_id, checked_at, errors, _ in samples[:sample_limit]
            ],
        }


class MarquezRuns:
    STATES = {"NEW": "RUNNING", "RUNNING": "RUNNING", "COMPLETED": "COMPLETED",
              "FAILED": "FAILED", "ABORTED": "ABORTED"}

    def __init__(self, transport):
        """transport: agent.tools.marquez.HttpTransport (có get(path, params))."""
        self.transport = transport

    def job_runs(self, job: str, start: datetime, end: datetime, limit: int) -> dict:
        payload = self.transport.get(f"/api/v1/namespaces/{NAMESPACE}/jobs/{quote(job, safe='')}/runs",
                                     {"limit": 200})
        runs = []
        for run in payload.get("runs", []):
            started = _parse(run.get("startedAt") or run.get("createdAt"))
            if started is None or not (start <= started < end):
                continue
            error = ((run.get("facets") or {}).get("errorMessage") or {}).get("message")
            runs.append({
                "run_id": run["id"],
                "state": self.STATES.get(run.get("state", ""), "RUNNING"),
                "started_at": _iso(started),
                "ended_at": _iso(_parse(run.get("endedAt"))),
                "error_message": error,
                "output_rows": None,
            })
        runs.sort(key=lambda r: r["started_at"], reverse=True)
        failures = [r["started_at"] for r in runs if r["state"] == "FAILED"]
        return {
            "job": f"{NAMESPACE}:{job}",
            "total_in_window": len(runs),
            "state_counts": dict(Counter(r["state"] for r in runs)),
            "first_failure_at": min(failures, default=None),
            "runs": runs[:limit],
        }


def alert_to_tool_format(alert: dict) -> dict:
    """Cảnh báo detector (DetectorAlert.as_dict hoặc dòng bảng alerts) -> định dạng tool list_alerts."""
    evidence = alert.get("evidence") or {}
    observed = alert.get("observed")
    baseline = alert.get("baseline")
    if observed is None:
        observed = evidence.get("value", alert.get("score", 0.0))
    if baseline is None:
        baseline = evidence.get("center", evidence.get("baseline_bps", 0.0))
    detected = alert["detected_at"]
    detected = _iso(detected) if isinstance(detected, datetime) else str(detected)
    group = {"source": str(alert.get("source", "")), "symbol": str(alert.get("symbol", ""))}
    message = f"{alert.get('detector')}: {alert.get('metric')} bất thường ở {group['source']} {group['symbol']}"
    if isinstance(evidence.get("rule"), str):
        message += f" (luật {evidence['rule']})"
    if evidence.get("attribution"):
        message += f" (so chéo các sàn: {evidence['attribution']})"
    return {
        "alert_id": str(alert.get("alert_id") or f"{alert.get('detector')}-{detected}"),
        "metric": str(alert.get("metric", "")), "group": group, "asset": str(alert.get("asset", "")),
        "detected_at": detected, "severity": str(alert.get("severity", "medium")),
        "observed": float(observed if isinstance(observed, (int, float)) else 0.0),
        "baseline": float(baseline if isinstance(baseline, (int, float)) else 0.0),
        "status": str(alert.get("status", "open")), "message": message,
    }


class AlertStore:
    """list_alerts thật: đọc bảng alerts (observability/store/005_alerts.sql) do detector-runner ghi."""

    def __init__(self, dsn: str | None = None, connect=None):
        if connect is None:
            import psycopg

            def connect():
                return psycopg.connect(dsn, connect_timeout=5)

        self._connect = connect

    def alerts(self, start: datetime, end: datetime, severities: list[str], asset: str | None = None,
               limit: int = 200) -> list[dict]:
        sql = """
            SELECT alert_id, detector, metric, source, symbol, asset, detected_at, severity, observed,
                   baseline, evidence, status
            FROM alerts
            WHERE detected_at >= %s AND detected_at < %s AND severity = ANY(%s)"""
        params: list = [start, end, list(severities)]
        if asset:
            sql += " AND asset = %s"
            params.append(asset)
        sql += " ORDER BY detected_at LIMIT %s"
        params.append(limit)
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(sql, params)
                cols = [d[0] for d in cursor.description]
                rows = [dict(zip(cols, r)) for r in cursor.fetchall()]
        for row in rows:
            if isinstance(row.get("evidence"), str):
                row["evidence"] = json.loads(row["evidence"])
        return [alert_to_tool_format(r) for r in rows]
