"""Read-only local API for the verified Bronze archive. Optional verified Iceberg queries."""
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import json
import os
from typing import Generic, Literal, TypeVar

import duckdb
from fastapi import Depends, FastAPI, HTTPException, Request

from api.dashboard import (
    CATALOG, Alert, Candle, Layer, Metric, Page, Pagination, Source, Symbol, Window,
    historical, pilots, scenarios,
)
from api.main import Slo, Trust
from api.demo_ai import router as ai_router
from api.market_demo import router as market_router
from tools.e2e.bulk_history import ROOT
from tools.e2e.history_publish import DB
import yaml

T = TypeVar("T")


class HistoryPage(Page[T], Generic[T]):
    mode: Literal["historical"]
    backend: Literal["duckdb", "trino"]


def batch_available(app):
    from tools.e2e.batch_check import REPORT, URL, TrinoClient, file_hash, snapshots

    if os.getenv("TRINO_URL") != URL or not REPORT.is_file():
        return False
    report = json.loads(REPORT.read_bytes())
    if (report.get("status") != "PASS" or report.get("snapshot_id") != app.state.summary["snapshot_id"]
            or report.get("totals") != app.state.summary["totals"] or report.get("duckdb_sha256") != file_hash(DB)):
        return False
    try:
        return snapshots(TrinoClient(URL, timeout=70)) == report["snapshots"]
    except (OSError, RuntimeError):
        return False


def lake(request, handler, *args):
    if request.app.state.batch:
        try:
            page = handler(*args)
            return {**page, "mode": "historical"}
        except HTTPException as exc:
            if exc.status_code != 503:
                raise
    return None


@asynccontextmanager
async def lifespan(app):
    with duckdb.connect(str(DB), read_only=True, config={"threads": 2, "memory_limit": "192MB"}) as db:
        app.state.db = db
        app.state.summary = json.loads(db.sql("SELECT report FROM summary").fetchone()[0])
        app.state.batch = os.getenv("FINOBS_HISTORY_BACKEND") == "trino" and batch_available(app)
        yield


app = FastAPI(title="FinObs · Historical Parquet", lifespan=lifespan)
app.include_router(market_router)
app.include_router(ai_router)
for path, handler in (("/historical", historical), ("/pilots", pilots), ("/historical/scenarios", scenarios)):
    app.add_api_route(path, handler, methods=["GET"])


@app.get("/health")
def health(request: Request):
    if request.app.state.batch:
        return {"status": "ok", "mode": "historical", "backend": "Trino · Iceberg + DuckDB",
                "primary": ["/ohlcv", "/layers/stats"], "fallback": "duckdb"}
    return {"status": "ok", "mode": "historical", "backend": "DuckDB · Bronze " + request.app.state.summary["snapshot_id"]}


@app.get("/history/summary")
def summary(request: Request):
    if request.app.state.batch:
        return {**request.app.state.summary, "backend": "trino", "reference": "duckdb"}
    return request.app.state.summary


@app.get("/slo")
def slo() -> list[Slo]:
    return yaml.safe_load((ROOT / "observability/slo/slos.yaml").read_text(encoding="utf-8"))["slos"]


@app.get("/incidents")
@app.get("/pipeline/health")
def unavailable():
    raise HTTPException(503, "Live monitoring unavailable on historical archive")


@app.get("/incidents/{incident_id}")
def unavailable_incident(incident_id: str):
    return unavailable()


def bounds(window: Window = Depends()):
    if window.start is None:
        window.start = datetime(2026, 12, 5, 11, tzinfo=timezone.utc)
        window.end = window.start + timedelta(hours=1)
    if window.end - window.start > timedelta(days=1):
        raise HTTPException(422, "Maximum window is 24 hours")
    if window.start.second or window.start.microsecond or window.end.second or window.end.microsecond:
        raise HTTPException(422, "Archive requires UTC minute boundaries")
    return window


def query(request, page, sql, params, model):
    with request.app.state.db.cursor() as db:
        db.execute("SET TimeZone='UTC'")
        result = db.execute(sql + " LIMIT ? OFFSET ?", [*params, page.limit + 1, page.offset])
        fields = [r[0] for r in result.description]
        rows = [model(**dict(zip(fields, row))) for row in result.fetchall()]
    return dict(mode="historical", backend="duckdb", items=rows[:page.limit], limit=page.limit,
                offset=page.offset, next_offset=page.offset + page.limit if len(rows) > page.limit else None)


def where(w, **filters):
    clause = "minute >= ? AND minute < ?"
    params = [w.start, w.end]
    for column, value in filters.items():
        if value is not None:
            clause += f" AND {column} = ?"
            params.append(value)
    return clause, params


@app.get("/ohlcv")
def candles(request: Request, w: Window = Depends(bounds), page: Pagination = Depends(),
            source: Source = None, symbol_std: Symbol = None) -> HistoryPage[Candle]:
    from api.dashboard import ohlcv

    result = lake(request, ohlcv, w, page, source, symbol_std)
    if result is not None:
        return result
    clause, params = where(w, source=source, symbol_std=symbol_std)
    return query(request, page, f"""SELECT minute,source,symbol_std,symbol_canonical,open,high,low,close,
                 volume,trade_count FROM bars WHERE {clause}
                 ORDER BY minute DESC,source,symbol_std,symbol_canonical""", params, Candle)


@app.get("/layers/stats")
def layers(request: Request, w: Window = Depends(bounds), page: Pagination = Depends(),
           source: Source = None, symbol_canonical: Symbol = None) -> HistoryPage[Layer]:
    from api.dashboard import layers as lake_layers

    result = lake(request, lake_layers, w, page, source, symbol_canonical)
    if result is not None:
        return result
    clause, params = where(w, source=source, symbol_canonical=symbol_canonical)
    return query(request, page, f"""
        WITH totals AS (
          SELECT source,symbol_canonical,sum(bronze) AS bronze,sum(silver) AS silver,countif(silver>0) AS gold
          FROM counts WHERE {clause} GROUP BY ALL)
        SELECT unnest(['bronze','silver','gold']) AS layer,source,symbol_canonical,
               unnest([bronze,silver,gold]) AS row_count FROM totals
        ORDER BY layer,source,symbol_canonical
    """, params, Layer)


# The first three series measure accepted non-snapshot Silver, by original ingest minute.
SERIES = {
    "last_live_trade_age_seconds": ("receipt", "age"),
    "ingest_delay_p95_ms": ("receipt", "p95"),
    "trade_count_1m": ("receipt", "n"),
    "close_price_1m": ("bars", "close"),
    "cross_source_spread_bps": ("spread", "spread_bps"),
}


@app.get("/metrics")
def metrics(request: Request, w: Window = Depends(bounds), page: Pagination = Depends(),
            source: Source = None, symbol: Symbol = None, metric: str | None = None,
            pillar: str | None = None) -> HistoryPage[Metric]:
    parts, args = [], []
    for name, (table, col) in SERIES.items():
        if (metric and metric != name) or (pillar and CATALOG[name]["pillar"] != pillar):
            continue
        if table == "spread" and source:
            continue
        ts = "observed_at" if table == "receipt" else "minute + INTERVAL 1 MINUTE"
        sym = "symbol_canonical" if table == "receipt" else "symbol_std"
        src = "NULL" if table == "spread" else "source"
        samples = "n" if table == "receipt" else "NULL"
        filters = ""
        args.extend([w.start, w.end])
        if source:
            filters += " AND source=?"
            args.append(source)
        if symbol:
            filters += f" AND {sym}=?"
            args.append(symbol)
        parts.append(f"""SELECT '{name}' AS metric_name, {ts} AS ts, {src} AS src, {sym} AS sym,
                         {col}::VARCHAR AS val, {samples} AS samples
                         FROM {table} WHERE {ts}>=? AND {ts}<? {filters}""")
    rows = []
    if parts:
        sql = " UNION ALL ".join(parts) + " ORDER BY ts DESC,metric_name,src,sym LIMIT ? OFFSET ?"
        with request.app.state.db.cursor() as db:
            db.execute("SET TimeZone='UTC'")
            records = db.execute(sql, [*args, page.limit + 1, page.offset]).fetchall()
        for name, ts, src, sym, value, n in records:
            receipt = SERIES[name][0] == "receipt"
            dims = {"symbol_canonical": sym, "scope": "silver_non_snapshot"} if receipt else {"symbol_std": sym}
            if src:
                dims["source"] = src
            rows.append(Metric(metric_name=name, dimensions=dims, observed_at=ts,
                               window_start=ts - timedelta(minutes=1), window_end=ts, value=value,
                               status="ok" if value is not None else "no_data", sample_count=n,
                               unit=CATALOG[name]["unit"], pillar=CATALOG[name]["pillar"]))
    return dict(mode="historical", backend="duckdb", items=rows[:page.limit], limit=page.limit, offset=page.offset,
                next_offset=page.offset + page.limit if len(rows) > page.limit else None)


def signal_days(request, start, end):
    day = start.date()
    while day <= (end - timedelta(microseconds=1)).date():
        path = DB.parent / "signals" / (day.isoformat() + ".json")
        if not path.is_file():
            raise HTTPException(503, "No historical evaluation for this UTC day")
        report = json.loads(path.read_bytes())
        if report["published_at"] != request.app.state.summary["published_at"]:
            raise HTTPException(503, "Detector report and archive differ")
        yield from report["alerts"]
        day += timedelta(days=1)


@app.get("/alerts")
def alerts(request: Request, w: Window = Depends(bounds), page: Pagination = Depends(),
           source: Source = None, symbol: Symbol = None, detector: str | None = None,
           severity: str | None = None, status: str | None = None) -> HistoryPage[Alert]:
    filters = dict(source=source, symbol=symbol, detector=detector, severity=severity, status=status)
    result = [a for a in signal_days(request, w.start, w.end)
              if w.start <= datetime.fromisoformat(a["ts"]) < w.end
              and all(v is None or a[k] == v for k, v in filters.items())]
    result.sort(key=lambda row: (row["ts"], row["alert_id"]), reverse=True)
    return dict(mode="historical", backend="duckdb", items=result[page.offset:page.offset+page.limit],
                limit=page.limit, offset=page.offset,
                next_offset=page.offset+page.limit if len(result) > page.offset+page.limit else None)


@app.get("/sources/trust")
def trust(request: Request) -> list[Trust]:
    # Same semantics as the live API, anchored at the last scored C1 alert per source.
    latest = {}
    for path in sorted((DB.parent / "signals").glob("????-??-??.json"), reverse=True):
        report = json.loads(path.read_bytes())
        if report["published_at"] != request.app.state.summary["published_at"]:
            raise HTTPException(503, "Detector report and archive differ")
        for a in reversed(report["alerts"]):
            if a["detector"] == "cross_source_c1" and a["source_trust_score"] is not None:
                latest.setdefault(a["source"], Trust(source=a["source"], ts=a["ts"], trust_score=a["source_trust_score"]))
        if len(latest) == 2:
            break
    return list(latest.values())
