"""Minute bars from historical Gold and the independent Kraken/VCI capture."""
import hashlib
import json
import logging
import time
from datetime import datetime, timezone
from decimal import Decimal
from http.client import HTTPException as TransportError
from threading import Lock
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel

from api.dashboard import ROOT, Window, backend
from observability.collectors.trino_client import TrinoClient
from tools.e2e.batch_check import URL

router = APIRouter(prefix="/demo", tags=["historical markets"])
SOURCES = json.loads((ROOT / "config/symbols.json").read_bytes())
PARQUET = ROOT / "data/extra-20261214-1330/verified/trades.parquet"
PARQUET_HASH = "0fe679fbeeec699506a3c75cdf2eabcd453f9d8be4faf6fad73568d360f390d7"
CAPTURE = "iceberg.supplemental.trades_20261214_1330 FOR VERSION AS OF 3624804241104038026"
OVERVIEW_LOCK = Lock()
Market = Literal["binance", "coinbase", "kraken", "vnstock"]


class Response(BaseModel):
    mode: Literal["historical"] = "historical"
    backend: Literal["duckdb", "trino"]


class Instrument(BaseModel):
    source: Market
    symbol: str
    symbol_canonical: str
    quote: str
    first_minute: str
    last_minute: str
    close: str
    sparkline: list[str]
    candle_count: int
    trade_count: int
    snapshot_count: int | None


class Overview(Response):
    items: list[Instrument]


class Bar(BaseModel):
    minute: str
    open: str
    high: str
    low: str
    close: str
    volume: str
    trade_count: int
    snapshot_count: int | None


class Candles(Response):
    source: Market
    symbol: str
    quote: str
    items: list[Bar]


def _base(trino, source, symbol):
    """Both backends keep each native symbol separate and order ties by numeric trade ID."""
    parts = []
    if not source or source in ("binance", "coinbase"):
        name = "iceberg.gold.ohlcv_1m" if trino else "bars"
        parts.append(f"""
            SELECT source, CASE WHEN source='binance' THEN replace(symbol_canonical,'-','')
                                ELSE symbol_canonical END AS symbol,
                   symbol_canonical, minute, "open", high, low, "close", volume, trade_count,
                   CAST(NULL AS bigint) AS snapshot_count
            FROM {name}""")
    if not source or source in ("kraken", "vnstock"):
        if trino:
            trades = f"""
                SELECT source,symbol,symbol_canonical,event_ts,
                    CAST(json_extract_scalar(payload,'$.sequence') AS bigint) AS trade_id,
                    CAST(coalesce(json_extract_scalar(payload,'$.payload.price'),
                                  json_extract_scalar(payload,'$.payload.matchPrice')) AS decimal(38,18)) AS price,
                    CAST(coalesce(json_extract_scalar(payload,'$.payload.qty'),
                                  json_extract_scalar(payload,'$.payload.matchVol')) AS decimal(38,18)) AS qty,
                    CAST(json_extract_scalar(payload,'$.transport.is_snapshot') AS boolean) AS is_snapshot
                FROM {CAPTURE}"""
        else:
            trades = """SELECT *, CAST(split_part(event_id,':',3) AS bigint) AS trade_id FROM read_parquet(?)"""
        parts.append(f"""
            SELECT source,symbol,symbol_canonical,date_trunc('minute',event_ts) AS minute,
                   min_by(price, ROW(event_ts,trade_id)) AS "open", max(price) AS high, min(price) AS low,
                   max_by(price, ROW(event_ts,trade_id)) AS "close", sum(qty) AS volume,
                   count(*) AS trade_count, count_if(is_snapshot) AS snapshot_count
            FROM ({trades}) AS ticks GROUP BY 1,2,3,4""")
    sql = " UNION ALL ".join(parts)
    if source:
        # Both values passed the endpoint's source and ASCII symbol allowlists.
        sql = f"SELECT * FROM ({sql}) AS instruments WHERE source='{source}' AND symbol='{symbol}'"
    return sql


def _sql(trino, source, symbol, window, limit):
    def stamp(column):
        return f"to_iso8601(at_timezone({column}, 'UTC'))" if trino else column

    base = _base(trino, source, symbol)
    if not source:
        reverse = "reverse" if trino else "list_reverse"
        return f"""
            SELECT source,symbol,symbol_canonical,{stamp('min(minute)')} AS first_minute,
                   {stamp('max(minute)')} AS last_minute,
                   CAST(max_by("close", minute) AS varchar) AS "close",count(*) AS candle_count,
                   sum(trade_count) AS trade_count,sum(snapshot_count) AS snapshot_count,
                   {reverse}(max_by(CAST("close" AS varchar),minute,20)) AS sparkline
            FROM ({base}) AS bars GROUP BY 1,2,3 ORDER BY 1,2"""
    where = ""
    if window.start:
        start, end = (value.isoformat() for value in (window.start, window.end))
        def literal(value):
            return f"from_iso8601_timestamp('{value}')" if trino else f"TIMESTAMPTZ '{value}'"
        where = f"WHERE minute >= {literal(start)} AND minute < {literal(end)}"
    fields = ", ".join(f'CAST("{c}" AS varchar) AS "{c}"' for c in ("open", "high", "low", "close", "volume"))
    return f"""
        SELECT {stamp('minute')} AS minute,{fields},trade_count,snapshot_count FROM (
            SELECT * FROM ({base}) AS bars {where} ORDER BY minute DESC LIMIT {limit}
        ) AS recent ORDER BY minute"""


def _query(state, source=None, symbol=None, window=None, limit=None):
    if state.batch:
        try:
            rows = TrinoClient(URL, timeout=20).query(_sql(True, source, symbol, window, limit))
            return "trino", rows
        except (RuntimeError, OSError, TransportError, ValueError):
            logging.getLogger(__name__).warning("Trino unavailable for historical market query")
    with backend("Historical data"), state.db.cursor() as db:
        params = []
        if source not in ("binance", "coinbase"):
            if hashlib.sha256(PARQUET.read_bytes()).hexdigest() != PARQUET_HASH:
                raise ValueError("Capture checksum mismatch")
            params.append(str(PARQUET))
        db.execute("SET TimeZone='UTC'")
        result = db.execute(_sql(False, source, symbol, window, limit), params)
        fields = [r[0] for r in result.description]
        return "duckdb", [dict(zip(fields, row)) for row in result.fetchall()]


def _utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value.astimezone(timezone.utc).isoformat()


def _decimal(value):
    plain = format(Decimal(value), "f")
    return plain.rstrip("0").rstrip(".") if "." in plain else plain


@router.get("/overview")
def overview(request: Request) -> Overview:
    state = request.app.state
    with OVERVIEW_LOCK:
        until, cached = getattr(state, "market_overview", (0, None))
        if time.monotonic() < until:
            return cached
        engine, rows = _query(state)
        for r in rows:
            r.update(first_minute=_utc(r["first_minute"]), last_minute=_utc(r["last_minute"]),
                     quote=r["symbol_canonical"].split("-")[-1], close=_decimal(r["close"]),
                     sparkline=[_decimal(x) for x in r["sparkline"]])
        response = Overview(backend=engine, items=rows)
        state.market_overview = time.monotonic() + (10 if state.batch and engine == "duckdb" else 120), response
        return response


@router.get("/candles")
def candles(request: Request, source: Market, symbol: str = Query(pattern=r"^[A-Z0-9/-]{1,48}$"),
            limit: int = Query(120, ge=1, le=1500), window: Window = Depends()) -> Candles:
    if symbol not in SOURCES[source]:
        raise HTTPException(422, "Unknown symbol for this source")
    engine, rows = _query(request.app.state, source, symbol, window, limit)
    for row in rows:
        row["minute"] = _utc(row["minute"])
        for column in ("open", "high", "low", "close", "volume"):
            row[column] = _decimal(row[column])
    quote = {"binance": "USDT", "vnstock": "VND"}.get(source, "USD")
    return Candles(backend=engine, source=source, symbol=symbol, quote=quote, items=rows)
