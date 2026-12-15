"""Loopback-only HTTP bridge to the rolling market producer, independent of the archive."""
from datetime import datetime, timezone
import os
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Request, Response
from pydantic import AwareDatetime, BaseModel, Field

from api.market_demo import Bar, Market, SOURCES

router = APIRouter(prefix="/demo", tags=["live markets"])
LIVE_DIR = Path(os.getenv("FINOBS_LIVE_DIR", "D:/ki1/Big Data/finobs-experiments/live"))
ORIGINS = {f"http://{host}:{port}" for host in ("127.0.0.1", "localhost") for port in (8501, 8502)}
State = Literal["live", "stale", "snapshot", "closed", "connecting", "disconnected", "stopped"]
MARKETS = ("binance", "coinbase", "kraken", "vnstock")


class Feed(BaseModel):
    status: State
    last_event_at: AwareDatetime | None
    last_received_at: AwareDatetime | None
    live_count: int = Field(ge=0)
    snapshot_count: int = Field(ge=0)


class FeedStatus(Feed):
    invalid_count: int
    duplicate_count: int
    reconnects: int


class Ticker(Feed):
    source: Market
    symbol: str
    symbol_canonical: str
    quote: str
    close: str | None
    trade_count: int
    candles: list[Bar] = Field(max_length=60)


class Publication(BaseModel):
    version: Literal[1]
    running: bool
    started_at: AwareDatetime
    updated_at: AwareDatetime
    expires_at: AwareDatetime
    sources: dict[Market, FeedStatus]
    items: list[Ticker]


class LiveResult(BaseModel):
    mode: Literal["live"] = "live"
    state: Literal["running", "expired", "stopped", "unavailable"]
    observed_at: AwareDatetime
    publication: Publication | None = None


def current_market(path: Path, now: datetime) -> LiveResult:
    try:
        if path.stat().st_size > 2_000_000:
            raise ValueError("Unexpected producer payload")
        pub = Publication.model_validate_json(path.read_bytes())
        expected = {(s, sym) for s in MARKETS for sym in SOURCES[s]}
        if (set(pub.sources) != set(MARKETS) or len(pub.items) != len(expected)
                or {(r.source, r.symbol) for r in pub.items} != expected):
            raise ValueError("Unexpected symbols")
    except (OSError, ValueError):
        return LiveResult(state="unavailable", observed_at=now)
    age = (now - pub.updated_at).total_seconds()
    if not pub.running or now >= pub.expires_at:
        state = "stopped"
    elif not -5 <= age <= 15:
        state = "expired"
    else:
        state = "running"
    if state != "running":
        pub.running = False
        for row in [*pub.sources.values(), *pub.items]:
            row.status = "stopped"
    return LiveResult(state=state, observed_at=now, publication=pub)


@router.get("/live")
def live(request: Request, response: Response) -> LiveResult:
    # Only the two dashboard origins may read this public market feed in a browser.
    origin = request.headers.get("origin")
    if origin in ORIGINS:
        response.headers["Access-Control-Allow-Origin"] = origin
    response.headers["Cache-Control"] = "no-store"
    response.headers["Vary"] = "Origin"
    return current_market(LIVE_DIR / "market.json", datetime.now(timezone.utc))
