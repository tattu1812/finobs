"""RCA tất định trên backend LIVE (không cần LLM): alerts -> incident -> lineage -> xếp hạng -> evidence.

    from observability.rca.live_rca import LiveRca
    rca = LiveRca(dsn, marquez_url=None)            # None = topology tĩnh (đúng tên job/dataset thật)
    incidents = rca.incidents(start, end)            # list[dict] kèm candidates top-k

Nguồn dữ liệu (chỉ ĐỌC):
  - bảng ``alerts`` của metric store (do detector-runner ghi)
  - ``metric_observations`` quanh mốc sự cố (đầu vào BARO/RCD của ``observability.rca.methods.diagnose``)
  - lineage: Marquez nếu có ``marquez_url`` và gọi được; lỗi/không có thì dùng topology tĩnh
    ``STATIC_JOBS`` (cùng tên job/dataset mà producer, bronze_trades, silver_trades, gold_ohlcv phát
    OpenLineage, docs/conventions/lineage-naming.md) và ghi rõ ``lineage_source``.

Gộp sự cố dùng ``observability.rca.incident_grouper.group_alerts`` (cửa sổ trong
config/incident_grouping.yaml). Xếp hạng: heuristic theo lineage + BARO/RCD + hybrid (``diagnose``).
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from observability.rca.heuristic import dataset_edges
from observability.rca.incident_grouper import group_alerts, load_grouping_config
from observability.rca.methods import diagnose

ROOT = Path(__file__).resolve().parents[2]
NAMESPACE = "finobs"
SOURCES = ("binance", "coinbase", "kraken", "vnstock")
# Topology thật (platform/ingest/produce.py, platform/streaming/*.py phát đúng các tên này).
STATIC_JOBS: dict[str, tuple[list[str], list[str]]] = {
    "producer": ([], [f"raw.{s}.trade" for s in SOURCES] + ["raw.dlq"]),
    "bronze_trades": ([f"raw.{s}.trade" for s in SOURCES], ["bronze.trades_raw"]),
    "silver_trades": (["bronze.trades_raw"], ["silver.trades"]),
    "gold_ohlcv": (["silver.trades"], ["gold.ohlcv_1m", "gold.cross_exchange_spread"]),
}
OBS_METRICS = ["trade_count_1m", "ingest_delay_p95_ms", "contract_violation_count_1m",
               "last_live_trade_age_seconds", "close_price_1m", "trade_id_duplicate_count_1m",
               "trade_id_out_of_order_count_1m", "trade_id_gap_missing_1m"]


def iso_ms(dt: datetime) -> str:
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def parse_ts(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(timezone.utc)


def static_lineage_edges(jobs: dict | None = None) -> set[tuple[str, str]]:
    """Cạnh dataset 'finobs:a' -> 'finobs:b' từ topology job."""
    raw_edges = set()
    for job, (inputs, outputs) in (jobs or STATIC_JOBS).items():
        for ds in inputs:
            raw_edges.add((f"dataset:{NAMESPACE}:{ds}", f"job:{NAMESPACE}:{job}"))
        for ds in outputs:
            raw_edges.add((f"job:{NAMESPACE}:{job}", f"dataset:{NAMESPACE}:{ds}"))
    return dataset_edges(raw_edges)


def lineage_graph_for_grouper(edges: set[tuple[str, str]]) -> dict:
    """Đồ thị dạng impact_bfs (nodes/edges 'dataset:...') để group_alerts xét liên thông lineage."""
    nodes = sorted({n for e in edges for n in e})
    return {"nodes": [{"id": f"dataset:{n}", "kind": "dataset"} for n in nodes],
            "edges": [{"from": f"dataset:{a}", "to": f"dataset:{b}"} for a, b in sorted(edges)]}


class LiveRca:
    def __init__(self, dsn: str | None = None, *, marquez_url: str | None = None, connect=None,
                 grouping_config: Path | None = None, top_k: int = 5):
        if connect is None:
            import psycopg

            def connect():
                return psycopg.connect(dsn, connect_timeout=5)
        self._connect = connect
        self.marquez_url = marquez_url
        cfg = load_grouping_config(grouping_config or ROOT / "config" / "incident_grouping.yaml")
        self.window_seconds = int(cfg.get("grouping", {}).get("window_seconds", 600))
        self.top_k = top_k

    # ------------------------------------------------------------ đọc backend
    def alerts(self, start: datetime, end: datetime) -> list[dict]:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute("""
                SELECT alert_id, detector, metric, source, symbol, asset, ts, detected_at, severity, score,
                       observed, baseline, evidence, status
                FROM alerts WHERE ts >= %s AND ts < %s ORDER BY ts, alert_id""", (start, end))
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        for row in rows:
            if isinstance(row.get("evidence"), str):
                row["evidence"] = json.loads(row["evidence"])
            # Gộp và xếp hạng theo thời điểm BẤT THƯỜNG (ts của metric) thay vì lúc runner ghi
            # (detected_at): runner quét lại cửa sổ 10 phút nên detected_at có thể dồn cục.
            row["anomaly_ts"] = iso_ms(parse_ts(row["ts"]))
            row["detected_at"] = iso_ms(parse_ts(row["detected_at"]))
        return rows

    def observations(self, start: datetime, end: datetime) -> list[dict]:
        from observability.detectors.runner import PostgresMetricSource

        source = PostgresMetricSource(connect=self._connect)
        return source.fetch(OBS_METRICS, start, end)

    def lineage(self) -> tuple[set[tuple[str, str]], str, str | None]:
        """(cạnh dataset, nguồn lineage, lỗi nếu Marquez không dùng được)."""
        if not self.marquez_url:
            return static_lineage_edges(), "static", None
        try:
            from agent.tools.marquez import HttpTransport, MarquezClient

            client = MarquezClient(HttpTransport(self.marquez_url, timeout=5.0))
            raw_edges: set[tuple[str, str]] = set()
            for ds in ("bronze.trades_raw",):
                graph = client.lineage(f"{NAMESPACE}:{ds}", depth=20)
                raw_edges |= set(graph.edges)
            edges = dataset_edges(raw_edges)
            if not edges:
                return static_lineage_edges(), "static_fallback", "Marquez không trả cạnh nào"
            return edges, "marquez", None
        except Exception as exc:  # noqa: BLE001 — Marquez tắt/chậm: vẫn chẩn đoán được bằng topology tĩnh
            return static_lineage_edges(), "static_fallback", repr(exc)[:200]

    # ------------------------------------------------------------ chẩn đoán
    def diagnose_incident(self, incident: dict, edges: set[tuple[str, str]],
                          observations: list[dict]) -> dict[str, list[dict]]:
        alerts = incident["alerts"]
        pivot = min(a["anomaly_ts"] for a in alerts)
        anomalies: dict[str, str] = {}
        for a in alerts:
            anomalies[a["asset"]] = min(anomalies.get(a["asset"], a["anomaly_ts"]), a["anomaly_ts"])
        # Nút có alert nhưng không có trong lineage vẫn phải là ứng viên (không làm rơi bằng chứng):
        # nối vào bronze như một nguồn vào (giống api/replay.py).
        known = {n for e in edges for n in e}
        extra = {(a, f"{NAMESPACE}:bronze.trades_raw") for a in anomalies if a not in known}
        ranks = diagnose(observations, pivot, edges | extra, anomalies)
        return {name: rows[: self.top_k] for name, rows in ranks.items()}

    def incidents(self, start: datetime, end: datetime, *, alerts: list[dict] | None = None) -> dict:
        alerts = self.alerts(start, end) if alerts is None else alerts
        edges, lineage_source, lineage_error = self.lineage()
        graph = lineage_graph_for_grouper(edges)
        grouped_input = [dict(a, detected_at=a["anomaly_ts"]) for a in alerts]
        groups = group_alerts(grouped_input, lineage_graph=None, window_seconds=self.window_seconds)
        out = []
        obs_cache: list[dict] | None = None
        for inc in groups:
            d = inc.as_dict()
            first = parse_ts(d["started_at"])
            if obs_cache is None:
                obs_cache = self.observations(start - timedelta(minutes=60), end + timedelta(minutes=5))
            obs = [o for o in obs_cache if parse_ts(o["ts"]) <= parse_ts(d["ended_at"]) + timedelta(minutes=5)]
            ranks = self.diagnose_incident(d, edges, obs)
            heuristic = ranks.get("heuristic") or []
            out.append({
                "incident_id": d["incident_id"], "started_at": d["started_at"], "ended_at": d["ended_at"],
                "severity": d["severity"], "sources": d["sources"], "symbols": d["symbols"],
                "affected_assets": d["affected_assets"], "grouping_reasons": d["grouping_reasons"],
                "alert_ids": d["alert_ids"], "detectors": sorted({a["detector"] for a in d["alerts"]}),
                "alerts": [{k: a.get(k) for k in ("alert_id", "detector", "metric", "source", "symbol", "asset",
                                                  "anomaly_ts", "detected_at", "severity", "score", "observed",
                                                  "baseline")} for a in d["alerts"]],
                "first_alert_evidence": d["alerts"][0].get("evidence") or {},
                "candidates": ranks.get("hybrid") or heuristic,
                "candidates_by_method": ranks,
                "lineage_source": lineage_source,
                "impacted_downstream": sorted(_downstream(edges, d["affected_assets"])),
                "diagnosed_at": iso_ms(datetime.now(timezone.utc)),
                "first_seen_minute": iso_ms(first),
            })
        return {"window": {"start": iso_ms(start), "end": iso_ms(end)}, "alerts": len(alerts),
                "incidents": out, "lineage_source": lineage_source, "lineage_error": lineage_error,
                "lineage_edges": sorted([list(e) for e in edges]), "grouper_graph_nodes": len(graph["nodes"])}


def _downstream(edges: set[tuple[str, str]], assets: list[str]) -> set[str]:
    children: dict[str, set[str]] = {}
    for a, b in edges:
        children.setdefault(a, set()).add(b)
    seen, stack = set(), list(assets)
    while stack:
        for nxt in children.get(stack.pop(), ()):
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return seen
