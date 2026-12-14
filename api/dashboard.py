"""Read-only dashboard. Live observations, lake queries and saved runs stay distinct."""
import json
import math
import os
import urllib.parse
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Generic, Literal, TypeVar

import yaml
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import AwareDatetime, BaseModel, FiniteFloat

from observability.collectors.trino_client import TrinoClient

ROOT = Path(__file__).resolve().parents[1]
CATALOG = {m["name"]: m for m in yaml.safe_load(
    (ROOT / "observability/metric_catalog.yaml").read_text(encoding="utf-8"))["metrics"]}
router = APIRouter(tags=["dashboard"])
T = TypeVar("T")
# Các bộ lọc Trino đi vào câu SQL không có tham số. Chỉ nhận mã ASCII theo hợp đồng.
Source = Annotated[str | None, Query(pattern=r"^[a-z][a-z0-9_]{0,31}$")]
Symbol = Annotated[str | None, Query(pattern=r"^[A-Za-z0-9_./-]{1,48}$")]


class Page(BaseModel, Generic[T]):
    mode: Literal["live", "historical"]
    backend: Literal["metric_store", "trino", "prometheus", "report"]
    offset: int
    limit: int
    next_offset: int | None
    items: list[T]


class Pagination:
    def __init__(self, offset: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=500)):
        self.offset, self.limit = offset, limit

    def page(self, backend, rows, *, paged=False):
        if not paged:
            rows = rows[self.offset:self.offset + self.limit + 1]
        return dict(mode="historical" if backend == "report" else "live", backend=backend,
                    offset=self.offset, limit=self.limit, items=rows[:self.limit],
                    next_offset=self.offset + self.limit if len(rows) > self.limit else None)


class Window:
    def __init__(self, start: AwareDatetime | None = None, end: AwareDatetime | None = None):
        if (start is None) != (end is None) or (start and start >= end):
            raise HTTPException(422, "Supply both start and end with start < end")
        self.start = start.astimezone(timezone.utc) if start else None
        self.end = end.astimezone(timezone.utc) if end else None


def live_window(request: Request, window: Window = Depends()) -> Window:
    if request.app.state.live is None:
        raise HTTPException(503, "Live mode required")
    if window.start is None:
        window.end = datetime.now(timezone.utc)
        window.start = window.end - timedelta(hours=1)
    if window.end - window.start > timedelta(days=1):
        raise HTTPException(422, "Maximum live window is 24 hours")
    return window


@contextmanager
def backend(name):
    try:
        yield
    except Exception as exc:  # noqa: BLE001 — không lộ DSN, SQL, đường dẫn hay log.
        raise HTTPException(503, f"{name} unavailable") from exc


class Metric(BaseModel):
    metric_name: str
    dimensions: dict[str, str]
    observed_at: AwareDatetime
    window_start: AwareDatetime | None
    window_end: AwareDatetime | None
    value: Decimal | None
    status: str
    sample_count: int | None
    unit: str | None
    pillar: str | None


class Alert(BaseModel):
    alert_id: str
    detector: str
    metric: str
    source: str
    symbol: str
    asset: str
    ts: AwareDatetime
    detected_at: AwareDatetime
    severity: str
    status: str
    score: FiniteFloat
    observed: FiniteFloat | None
    baseline: FiniteFloat | None


def _store(request, sql, window, filters, page):
    params = [window.start, window.end]
    for key, value in filters:
        if value is not None:
            sql += f" AND {key} = ANY(%s::text[])" if isinstance(value, list) else f" AND {key} = %s"
            params.append(value)
    sql += " ORDER BY 1 DESC, id DESC LIMIT %s OFFSET %s"
    with request.app.state.live.rca._connect() as conn, conn.cursor() as cur:
        conn.read_only = True
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        cur.execute(sql, (*params, page.limit + 1, page.offset))
        keys = [d[0] for d in cur.description]
        return [dict(zip(keys, row)) for row in cur.fetchall()]


@router.get("/metrics")
def metrics(request: Request, window: Window = Depends(live_window), page: Pagination = Depends(),
            metric: str | None = None, source: Source = None, symbol: Symbol = None,
            pillar: str | None = None) -> Page[Metric]:
    sql = """SELECT observed_at, metric_name, dimensions, window_start, window_end, value, status, sample_count
             FROM metric_observations WHERE observed_at >= %s AND observed_at < %s"""
    code = "coalesce(dimensions->>'symbol_canonical', dimensions->>'symbol_std', dimensions->>'symbol')"
    filters = [("metric_name", metric), ("dimensions->>'source'", source), (code, symbol)]
    if pillar is not None:
        # PostgreSQL array chứa tên trong catalog, không nội suy đầu vào người dùng.
        filters.append(("metric_name", [name for name, m in CATALOG.items() if m["pillar"] == pillar]))
    with backend("Metric store"):
        rows = _store(request, sql, window, filters, page)
        for row in rows:
            m = CATALOG.get(row["metric_name"], {})
            row.update(unit=m.get("unit"), pillar=m.get("pillar"))
        return page.page("metric_store", [Metric(**row) for row in rows], paged=True)


@router.get("/alerts")
def alerts(request: Request, window: Window = Depends(live_window), page: Pagination = Depends(),
           detector: str | None = None, source: Source = None, symbol: Symbol = None,
           severity: Literal["low", "medium", "high", "critical"] | None = None,
           status: Literal["open", "resolved"] | None = None) -> Page[Alert]:
    sql = """SELECT ts, alert_id, detector, metric, source, symbol, asset, detected_at, severity, status,
                    score, observed, baseline FROM alerts WHERE ts >= %s AND ts < %s"""
    filters = dict(detector=detector, source=source, symbol=symbol, severity=severity, status=status)
    with backend("Metric store"):
        rows = _store(request, sql, window, filters.items(), page)
        return page.page("metric_store", [Alert(**row) for row in rows], paged=True)


class Candle(BaseModel):
    minute: AwareDatetime
    source: str
    symbol_std: str
    symbol_canonical: str
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    trade_count: int


class Layer(BaseModel):
    layer: Literal["bronze", "silver", "gold"]
    source: str
    symbol_canonical: str
    row_count: int


def _where(window, column, source, symbol, symbol_column):
    start, end = (value.strftime("%Y-%m-%d %H:%M:%S.%f") for value in (window.start, window.end))
    sql = f"{column} >= TIMESTAMP '{start} UTC' AND {column} < TIMESTAMP '{end} UTC'"
    if source:
        sql += f" AND source = '{source}'"
    if symbol:
        sql += f" AND {symbol_column} = '{symbol}'"
    return sql


def _lake(sql, model, page):
    with backend("Trino"):
        client = TrinoClient(os.environ["TRINO_URL"], timeout=20)
        rows = client.query(f"{sql} OFFSET {page.offset} ROWS LIMIT {page.limit + 1}")
        return page.page("trino", [model(**row) for row in rows], paged=True)


@router.get("/ohlcv")
def ohlcv(window: Window = Depends(live_window), page: Pagination = Depends(),
          source: Source = None, symbol_std: Symbol = None) -> Page[Candle]:
    where = _where(window, "minute", source, symbol_std, "symbol_std")
    # Ép kiểu phía Trino để client JSON không làm tròn DECIMAL(38,18) thành float.
    values = ", ".join(f"CAST({key} AS varchar) AS {key}" for key in ("open", "high", "low", "close", "volume"))
    sql = f"""SELECT to_iso8601(at_timezone(minute, 'UTC')) AS minute, source, symbol_std, symbol_canonical,
                    {values}, trade_count FROM iceberg.gold.ohlcv_1m
              WHERE {where} ORDER BY minute DESC, source, symbol_std"""
    return _lake(sql, Candle, page)


@router.get("/layers/stats")
def layers(window: Window = Depends(live_window), page: Pagination = Depends(),
           source: Source = None, symbol_canonical: Symbol = None) -> Page[Layer]:
    tables = (("bronze", "trades_raw", "event_ts"), ("silver", "trades", "event_ts"), ("gold", "ohlcv_1m", "minute"))
    parts = []
    for layer, table, column in tables:
        where = _where(window, column, source, symbol_canonical, "symbol_canonical")
        parts.append(f"""SELECT '{layer}' AS layer, source, symbol_canonical, count(*) AS row_count
                         FROM iceberg.{layer}.{table} WHERE {where} GROUP BY source, symbol_canonical""")
    return _lake(" UNION ALL ".join(parts) + " ORDER BY layer, source, symbol_canonical", Layer, page)


class Gauge(BaseModel):
    metric: str
    job: str
    instance: str
    query: str | None
    stat: str | None
    ts: AwareDatetime
    value: FiniteFloat | None


@router.get("/pipeline/health")
def pipeline(request: Request, page: Pagination = Depends(), at: AwareDatetime | None = None) -> Page[Gauge]:
    if request.app.state.live is None:
        raise HTTPException(503, "Live mode required")
    names = ("up", "finobs_stream_offsets_behind_latest", "finobs_stream_batch_duration_ms",
             "finobs_stream_last_progress_timestamp_seconds", "finobs_detector_last_run_timestamp_seconds",
             "finobs_gold_last_minute_timestamp_seconds", "finobs_stream_processed_rows_per_second")
    params = {"query": '{__name__=~"' + "|".join(names) + '"}'}
    if at:
        params["time"] = at.isoformat()
    with backend("Prometheus"):
        base = os.environ["PROMETHEUS_URL"].rstrip("/")
        with urllib.request.urlopen(f"{base}/api/v1/query?{urllib.parse.urlencode(params)}", timeout=5) as resp:
            result = json.load(resp)
        if result["status"] != "success":
            raise ValueError("query failed")
        rows = []
        for series in result["data"]["result"]:
            labels, (ts, value) = series["metric"], series["value"]
            number = float(value)
            rows.append(Gauge(metric=labels["__name__"], job=labels["job"], instance=labels["instance"],
                              query=labels.get("query"), stat=labels.get("stat"),
                              ts=datetime.fromtimestamp(ts, timezone.utc), value=number if math.isfinite(number) else None))
        rows.sort(key=lambda r: (r.metric, r.job, r.instance, r.query or "", r.stat or ""))
        return page.page("prometheus", rows)


class Check(BaseModel):
    layer: str
    expected: int
    actual: int | None
    result: Literal["PASS", "FAIL"]


class Run(BaseModel):
    pilot: str
    dataset_profile: str
    snapshot_id: str


class Pilot(Run):
    event_time_range: tuple[AwareDatetime, AwareDatetime]
    records: int
    by_symbol: dict[str, int]
    contract_invalid: int
    duplicate_event_ids: int
    reconciliation: Literal["PASS", "FAIL", "NOT RUN"]
    rows: list[Check]
    audit: str
    kafka_lag: int | None
    has_historical: bool


class Historical(Run):
    scenario: str
    source: str
    symbol: str
    metric: str
    ts: AwareDatetime
    value: FiniteFloat | None
    alerts: int


class HistoricalIncident(BaseModel):
    start: AwareDatetime
    end: AwareDatetime
    alerts: int
    reasons: list[str]
    top: dict[str, list[str]]


class Scenario(Run):
    scenario: str
    injection_window: tuple[AwareDatetime, AwareDatetime]
    warmup_end: AwareDatetime
    changed_records: int
    expected: tuple[str, str]
    alerts: int
    new_alerts: int
    matches: int
    first_match: AwareDatetime | None
    ambiguous: int
    incidents: list[HistoricalIncident]
    result: Literal["PASS", "FAIL"]


def _runs(pilot):
    root = Path(os.getenv("FINOBS_API_REPORTS_DIR", ROOT / "reports/integration")).resolve()
    # Chỉ so tên, không dùng chuỗi đầu vào làm đường dẫn. Bỏ qua thư mục chỉ có plan.
    for path in sorted(root.glob("pilot-*/verify.json"), reverse=True):
        if pilot and path.parent.name != pilot:
            continue
        info = _report(path)
        run = Run(pilot=path.parent.name, dataset_profile=info["dataset_profile"], snapshot_id=str(info["snapshot_id"]))
        yield path.parent, run, info


def _report(path):
    if path.is_symlink() or path.parent.is_symlink():
        raise ValueError("Unexpected link")
    return json.loads(path.read_text(encoding="utf-8"))


def _historical_reports(pilot):
    for folder, run, _ in _runs(pilot):
        path = folder / "historical.json"
        if not path.is_file():
            continue
        report = _report(path)
        if report["dataset_profile"] != run.dataset_profile or str(report["snapshot_id"]) != run.snapshot_id:
            raise ValueError("Pilot mismatch")
        yield run, report


@router.get("/pilots")
def pilots(window: Window = Depends(), page: Pagination = Depends(), pilot: str | None = None) -> Page[Pilot]:
    with backend("Pilot report"):
        items = []
        for folder, run, info in _runs(pilot):
            checks = folder / "reconcile.json"
            audit = folder / "audit.json"
            result = _report(checks) if checks.exists() else {"status": "NOT RUN", "rows": []}
            detail = _report(audit) if audit.exists() else {"status": "NOT RUN"}
            item = Pilot(**run.model_dump(), event_time_range=info["event_time_range"], records=info["records"],
                         by_symbol=info["by_symbol"], contract_invalid=info["contract_invalid"],
                         duplicate_event_ids=info["duplicate_event_ids"], reconciliation=result["status"],
                         rows=result["rows"], audit=detail["status"], kafka_lag=detail.get("kafka", {}).get("lag"),
                         has_historical=(folder / "historical.json").is_file())
            lo, hi = item.event_time_range
            if window.start is None or (lo < window.end and hi >= window.start):
                items.append(item)
        return page.page("report", items)


@router.get("/historical")
def historical(window: Window = Depends(), page: Pagination = Depends(), pilot: str | None = None,
               source: Source = None, symbol: Symbol = None, scenario: str | None = None,
               metric: str | None = None) -> Page[Historical]:
    filters = dict(source=source, symbol=symbol, scenario=scenario, metric=metric)
    with backend("Historical report"):
        items = []
        for run, report in _historical_reports(pilot):
            for row in report["rows"]:
                if any(v is not None and row[k] != v for k, v in filters.items()):
                    continue
                item = Historical(**run.model_dump(), **row)
                if window.start is None or window.start <= item.ts < window.end:
                    items.append(item)
        items.sort(key=lambda r: (r.ts, r.pilot, r.scenario, r.source, r.symbol, r.metric))
        return page.page("report", items)


@router.get("/historical/scenarios")
def scenarios(window: Window = Depends(), page: Pagination = Depends(), pilot: str | None = None,
              scenario: str | None = None) -> Page[Scenario]:
    with backend("Historical report"):
        items = []
        for run, report in _historical_reports(pilot):
            for label, data in sorted(report["scenarios"].items()):
                if scenario and label != scenario:
                    continue
                item = Scenario(**run.model_dump(), scenario=label, injection_window=report["injection_window"],
                                warmup_end=report["warmup_end"], **data)
                lo, hi = item.injection_window
                if window.start is None or (lo < window.end and hi > window.start):
                    items.append(item)
        return page.page("report", items)
