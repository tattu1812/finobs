"""Offline SNAPSHOT mode: the repository's own FastAPI app, run in-process in snapshot mode.

No Docker, no network port: ``api.main.app`` is started with ``FINOBS_API_MODE=snapshot`` behind a
Starlette TestClient, so the dashboard exercises the exact same endpoints, schemas, 404/422 handling
and deterministic replay (``api/replay.py``) as ``uvicorn api.main:app``.
"""
from __future__ import annotations

import os
import threading
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal

from streamlit_app.models import api as m
from streamlit_app.services.api_client import FinObsApiClient
from streamlit_app.services.api_provider import ApiProvider, DirectFetcher, Fetcher
from streamlit_app.services.data_provider import DataLabel, Result, TimeWindow
from streamlit_app.utils.timefmt import parse_ts

_ENV_LOCK = threading.Lock()
FIXTURE_ORIGIN = "api/replay.py fixture_trades() aggregated to 1-minute bars by the dashboard"


def make_snapshot_client(timeout_s: float = 8.0, snapshot_file: str | None = None) -> FinObsApiClient:
    """Start ``api.main.app`` in snapshot mode in this process and return a client bound to it."""
    from fastapi.testclient import TestClient

    with _ENV_LOCK:
        saved = {key: os.environ.get(key) for key in ("FINOBS_API_MODE", "FINOBS_API_SNAPSHOT")}
        os.environ["FINOBS_API_MODE"] = "snapshot"
        if snapshot_file:
            os.environ["FINOBS_API_SNAPSHOT"] = snapshot_file
        else:
            os.environ.pop("FINOBS_API_SNAPSHOT", None)
        try:
            from api.main import app

            test_client = TestClient(app, raise_server_exceptions=False)
            test_client.__enter__()  # runs the lifespan: builds the replay snapshot once
        finally:
            for key, value in saved.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
    return FinObsApiClient("http://testserver", http_client=test_client, timeout_s=timeout_s, retries=0)


def synthetic_ohlcv() -> list[m.Ohlcv]:
    """1-minute bars of the deterministic replay trades behind incident ``demo-001``.

    One trade per source per minute in the fixture, so open = high = low = close and the fixture has
    no trade size: ``volume`` stays ``None`` instead of an invented number.
    """
    from api.replay import fixture_trades

    bars: dict[tuple[str, str], list[tuple[str, Decimal, str]]] = defaultdict(list)
    for trade in fixture_trades():
        minute = parse_ts(trade["event_time"]).replace(second=0, microsecond=0)
        key = (trade["source"], minute.strftime("%Y-%m-%dT%H:%M:%SZ"))
        bars[key].append((trade["event_time"], Decimal(str(trade["payload"]["price"])), trade["symbol_canonical"]))
    rows = []
    for (source, minute), trades in sorted(bars.items(), key=lambda kv: (kv[0][1], kv[0][0])):
        trades.sort()
        prices = [p for _, p, _ in trades]
        rows.append(m.Ohlcv(minute=minute, source=source, symbol_std="BTC/USD", symbol_canonical=trades[0][2],
                            open=prices[0], high=max(prices), low=min(prices), close=prices[-1], volume=None,
                            trade_count=len(trades)))
    return rows


class SnapshotProvider(ApiProvider):
    def __init__(self, fetcher: Fetcher | None = None, *, client: FinObsApiClient | None = None, **kwargs):
        client = client or make_snapshot_client()
        super().__init__("snapshot:in-process", "Snapshot (offline demo)",
                         "FastAPI app of this repository in snapshot mode (deterministic synthetic replay), "
                         "run in-process. Works without Docker or network.",
                         fetcher or DirectFetcher(client), base_url="in-process api.main:app",
                         paged_endpoints=False, **kwargs)

    def capabilities(self):
        caps = super().capabilities()
        caps["ohlcv"] = None  # served from the same replay fixture, labelled SYNTHETIC
        return caps

    def default_window(self) -> TimeWindow:
        return TimeWindow(datetime(2026, 11, 25, 15, 0, tzinfo=timezone.utc),
                          datetime(2026, 11, 25, 16, 25, tzinfo=timezone.utc))

    def ohlcv(self, window: TimeWindow, *, source=None, symbol_std=None) -> Result:
        rows = [r for r in synthetic_ohlcv()
                if window.start <= parse_ts(r.minute) < window.end
                and (source is None or r.source == source) and (symbol_std is None or r.symbol_std == symbol_std)]
        rows.sort(key=lambda r: r.minute, reverse=True)  # same order as the live endpoint
        return Result(data=rows, label=DataLabel.SYNTHETIC, origin=FIXTURE_ORIGIN, mode="synthetic_replay",
                      backend="fixture",
                      note="Deterministic fixture: one trade per source per minute; no trade size (volume n/a).")
