"""Pure data transformations used by the pages (no Streamlit; unit-tested).

Rules: keep ``None`` distinct from 0, never invent a value, keep provenance columns.
"""
from __future__ import annotations

import re
from decimal import Decimal
from functools import lru_cache
from statistics import median
from typing import Any, Iterable

import pandas as pd
import yaml

from streamlit_app.config import REPO_ROOT
from streamlit_app.utils.timefmt import parse_ts, to_tz

# Data-quality dimensions shown in the UI -> metric names of observability/metric_catalog.yaml.
DIMENSIONS: dict[str, dict[str, Any]] = {
    "Freshness": {"metrics": ["last_live_trade_age_seconds", "trading_freshness_seconds"],
                  "help": "Seconds since the newest live trade per source/symbol (catalog pillar: freshness)."},
    "Latency": {"metrics": ["ingest_delay_p95_ms"],
                "help": "p95 of ingest_time − event_time within each minute."},
    "Volume": {"metrics": ["trade_count_1m"], "help": "Distinct live trades received per minute."},
    "Completeness / trade gap": {"metrics": ["trade_id_gap_missing_1m"],
                                 "help": "Trade IDs missing from the sequence, per arrival minute."},
    "Duplicates": {"metrics": ["trade_id_duplicate_count_1m"], "help": "Repeated trade IDs per minute."},
    "Ordering": {"metrics": ["trade_id_out_of_order_count_1m"], "help": "Trade IDs arriving out of order."},
    "Validity (contract)": {"metrics": ["contract_violation_count_1m", "contract_violation_rate_1m"],
                            "help": "Raw records failing the data contract (JSON Schema) per minute."},
    "Cross-source consistency": {"metrics": ["cross_source_spread_bps", "close_price_1m", "return_1m_bps"],
                                 "help": "Close-price spread across exchanges and per-source returns (C1 input)."},
    "Distribution": {"metrics": ["trade_size_p95_5m"], "help": "p95 trade size over 5 minutes (Silver)."},
    "Lineage freshness": {"metrics": ["table_freshness_seconds"],
                          "help": "Age of the newest Iceberg snapshot per table (Bronze/Silver/Gold)."},
}

SOURCE_DIMENSIONS = ("source",)
SYMBOL_DIMENSIONS = ("symbol_canonical", "symbol_std", "symbol")
CANDIDATE_EVIDENCE = re.compile(r"^(?P<method>[a-z_]+) rank=(?P<rank>\d+)$")
RCA_METHODS = ("heuristic", "baro", "rcd")


# ------------------------------------------------------------------ config (read-only repo files)
@lru_cache(maxsize=1)
def detector_config() -> dict:
    return yaml.safe_load((REPO_ROOT / "config/detectors.yaml").read_text(encoding="utf-8"))


@lru_cache(maxsize=1)
def slo_config() -> list[dict]:
    return yaml.safe_load((REPO_ROOT / "observability/slo/slos.yaml").read_text(encoding="utf-8"))["slos"]


@lru_cache(maxsize=1)
def metric_catalog() -> dict[str, dict]:
    doc = yaml.safe_load((REPO_ROOT / "observability/metric_catalog.yaml").read_text(encoding="utf-8"))
    return {row["name"]: row for row in doc.get("metrics", []) if "name" in row}


def rule_thresholds() -> dict[str, dict]:
    """metric -> {op, threshold, severity} from the frozen rule set (config/detectors.yaml)."""
    return {r["metric"]: {"op": r["op"], "threshold": float(r["threshold"]), "severity": r.get("severity")}
            for r in detector_config().get("rules", [])}


def detectors_for_metric(metric: str) -> list[str]:
    cfg = detector_config()
    out = []
    if metric in rule_thresholds():
        out.append("rule_threshold")
    if metric in (cfg.get("zscore_single") or {}).get("metrics", []):
        out.append("zscore_single")
    if metric in (cfg.get("historical_bounds") or {}).get("metrics", []):
        out.append("historical_bounds")
    if metric in ("close_price_1m", "return_1m_bps"):
        out.append("cross_source_c1")
    return out


# ------------------------------------------------------------------ helpers
def to_float(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return float(value) if value.is_finite() else None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def dim_value(dimensions: dict, keys: Iterable[str]) -> str | None:
    for key in keys:
        value = dimensions.get(key)
        if value not in (None, ""):
            return str(value)
    return None


def split_detectors(detector: str) -> list[str]:
    return [d.strip() for d in (detector or "").split(",") if d.strip()]


def parse_candidate_evidence(evidence: Iterable[str]) -> dict[str, int]:
    """``['baro rank=1', 'heuristic rank=2']`` -> ``{'baro': 1, 'heuristic': 2}``; other strings ignored."""
    out = {}
    for item in evidence:
        match = CANDIDATE_EVIDENCE.match(str(item).strip())
        if match:
            out[match["method"]] = int(match["rank"])
    return out


def node_label(node: str) -> str:
    """``finobs:raw.binance.trade`` -> ``raw.binance.trade``."""
    return node.split(":", 1)[1] if node.startswith("finobs:") else node


# ------------------------------------------------------------------ frames
def incidents_frame(summaries: list, details: dict[str, Any] | None = None, tz: str = "UTC") -> pd.DataFrame:
    rows = []
    for s in summaries:
        detail = (details or {}).get(s.id)
        ev = getattr(detail, "alert_evidence", None) or {}
        first = ev.get("first_alert") if isinstance(ev.get("first_alert"), dict) else {}
        top = detail.candidates[0] if detail is not None and detail.candidates else None
        rows.append({
            "id": s.id,
            "detected_at": to_tz(s.detected_at, tz),
            "detectors": ", ".join(split_detectors(s.detector)),
            "alerts": ev.get("alert_count"),
            "first_source": first.get("source"),
            "first_symbol": first.get("symbol"),
            "first_metric": first.get("metric"),
            "first_severity": first.get("severity"),
            "top_candidate": node_label(top.candidate_node) if top else None,
            "top_score": top.score if top else None,
        })
    frame = pd.DataFrame(rows, columns=["id", "detected_at", "detectors", "alerts", "first_source", "first_symbol",
                                        "first_metric", "first_severity", "top_candidate", "top_score"])
    return frame.sort_values("detected_at", ascending=False, ignore_index=True) if not frame.empty else frame


def alerts_frame(alerts: list, tz: str = "UTC") -> pd.DataFrame:
    rows = [{"ts": to_tz(a.ts, tz), "severity": a.severity, "detector": a.detector, "metric": a.metric,
             "source": a.source, "symbol": a.symbol, "observed": a.observed, "baseline": a.baseline,
             "score": a.score, "status": a.status, "asset": a.asset, "alert_id": a.alert_id} for a in alerts]
    cols = ["ts", "severity", "detector", "metric", "source", "symbol", "observed", "baseline", "score", "status",
            "asset", "alert_id"]
    return pd.DataFrame(rows, columns=cols)


def metrics_frame(items: list, tz: str = "UTC") -> pd.DataFrame:
    rows = []
    for o in items:
        dims = o.dimensions or {}
        rows.append({"observed_at": to_tz(o.observed_at, tz), "metric": o.metric_name,
                     "source": dim_value(dims, SOURCE_DIMENSIONS), "symbol": dim_value(dims, SYMBOL_DIMENSIONS),
                     "asset": dims.get("asset"), "value": to_float(o.value), "status": o.status, "unit": o.unit,
                     "pillar": o.pillar, "sample_count": o.sample_count})
    cols = ["observed_at", "metric", "source", "symbol", "asset", "value", "status", "unit", "pillar",
            "sample_count"]
    return pd.DataFrame(rows, columns=cols)


def series_key(row: pd.Series) -> str:
    parts = [p for p in (row.get("source"), row.get("symbol"), row.get("asset")) if isinstance(p, str) and p]
    return " · ".join(parts) or "all"


def latest_per_series(frame: pd.DataFrame) -> pd.DataFrame:
    """Newest observation of each (metric, source, symbol, asset) series."""
    if frame.empty:
        return frame
    keyed = frame.assign(series=frame.apply(series_key, axis=1))
    return (keyed.sort_values("observed_at").groupby(["metric", "series"], dropna=False).tail(1)
            .sort_values(["metric", "series"], ignore_index=True))


def status_breakdown(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame(columns=["metric", "status", "count"])
    return frame.groupby(["metric", "status"]).size().reset_index(name="count")


def ohlcv_frame(items: list, tz: str = "UTC") -> pd.DataFrame:
    rows = [{"minute": to_tz(b.minute, tz), "source": b.source, "symbol_std": b.symbol_std,
             "symbol_canonical": b.symbol_canonical, "open": to_float(b.open), "high": to_float(b.high),
             "low": to_float(b.low), "close": to_float(b.close), "volume": to_float(b.volume),
             "trade_count": b.trade_count} for b in items]
    cols = ["minute", "source", "symbol_std", "symbol_canonical", "open", "high", "low", "close", "volume",
            "trade_count"]
    frame = pd.DataFrame(rows, columns=cols)
    return frame.sort_values(["minute", "source"], ignore_index=True) if not frame.empty else frame


def divergence_bps(frame: pd.DataFrame) -> pd.DataFrame:
    """Per minute and symbol_std: each source's close vs the median close of sources present that minute.

    Raw quote currencies are compared as stored (Binance USDT vs Coinbase USD): no USDT→USD conversion,
    exactly like ``cross_source_spread_bps``. Minutes with fewer than two sources are skipped.
    """
    out = []
    if frame.empty:
        return pd.DataFrame(columns=["minute", "symbol_std", "source", "close", "median_close", "divergence_bps",
                                     "sources"])
    for (minute, sym), group in frame.groupby(["minute", "symbol_std"]):
        closes = {r.source: r.close for r in group.itertuples() if r.close is not None and r.close == r.close}
        if len(closes) < 2:
            continue
        mid = median(closes.values())
        if not mid:
            continue
        for source, close in closes.items():
            out.append({"minute": minute, "symbol_std": sym, "source": source, "close": close,
                        "median_close": mid, "divergence_bps": (close - mid) / mid * 10_000,
                        "sources": len(closes)})
    return pd.DataFrame(out, columns=["minute", "symbol_std", "source", "close", "median_close", "divergence_bps",
                                      "sources"])


def missing_minutes(frame: pd.DataFrame, start, end) -> pd.DataFrame:
    """Minutes inside ``[start, end)`` without a bar, per (source, symbol_std), merged into ranges."""
    cols = ["source", "symbol_std", "gap_start", "gap_end", "minutes"]
    if frame.empty:
        return pd.DataFrame(columns=cols)
    out = []
    for (source, sym), group in frame.groupby(["source", "symbol_std"]):
        # Keep the frame's own timezone so gaps line up with the plotted minutes.
        present = set(pd.DatetimeIndex(group["minute"]))
        first, last = min(present), max(present)
        # Only look between the first and last bar seen: before/after may simply be outside the data.
        expected = pd.date_range(first, last, freq="1min")
        gap_start, prev = None, None
        for ts in expected:
            if ts not in present:
                gap_start = gap_start or ts
                prev = ts
            elif gap_start is not None:
                out.append({"source": source, "symbol_std": sym, "gap_start": gap_start, "gap_end": prev,
                            "minutes": int((prev - gap_start).total_seconds() // 60) + 1})
                gap_start = None
    return pd.DataFrame(out, columns=cols)


def layer_pivot(items: list) -> pd.DataFrame:
    rows = [{"layer": x.layer, "source": x.source, "symbol_canonical": x.symbol_canonical, "row_count": x.row_count}
            for x in items]
    frame = pd.DataFrame(rows, columns=["layer", "source", "symbol_canonical", "row_count"])
    if frame.empty:
        return frame
    pivot = frame.pivot_table(index=["source", "symbol_canonical"], columns="layer", values="row_count",
                              aggfunc="sum").reset_index()
    for layer in ("bronze", "silver", "gold"):
        if layer not in pivot.columns:
            pivot[layer] = pd.NA
    pivot["bronze_minus_silver"] = pivot["bronze"] - pivot["silver"]
    return pivot[["source", "symbol_canonical", "bronze", "silver", "gold", "bronze_minus_silver"]]


def gauges_frame(items: list, tz: str = "UTC") -> pd.DataFrame:
    rows = [{"metric": g.metric, "job": g.job, "instance": g.instance, "query": g.query, "stat": g.stat,
             "value": g.value, "ts": to_tz(g.ts, tz)} for g in items]
    return pd.DataFrame(rows, columns=["metric", "job", "instance", "query", "stat", "value", "ts"])


def scrape_targets(items: list) -> list[dict]:
    """Prometheus ``up`` per job/instance: 1 = scrape ok, 0 = failed, None = not finite."""
    return [{"job": g.job, "instance": g.instance, "up": None if g.value is None else g.value >= 1}
            for g in items if g.metric == "up"]


def candidates_frame(candidates: list) -> pd.DataFrame:
    rows = []
    for c in candidates:
        ranks = parse_candidate_evidence(c.evidence)
        rows.append({"rank": c.rank, "candidate": node_label(c.candidate_node), "node": c.candidate_node,
                     "score": c.score, **{f"{m}_rank": ranks.get(m) for m in RCA_METHODS},
                     "methods_agreeing": len(ranks), "evidence": "; ".join(c.evidence)})
    cols = ["rank", "candidate", "node", "score", *[f"{m}_rank" for m in RCA_METHODS], "methods_agreeing",
            "evidence"]
    return pd.DataFrame(rows, columns=cols)


def window_bounds(items: Iterable[str]) -> tuple[Any, Any]:
    stamps = [parse_ts(x) for x in items]
    stamps = [s for s in stamps if s is not None]
    return (min(stamps), max(stamps)) if stamps else (None, None)
