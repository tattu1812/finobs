"""Dashboard tests run with pytest from the repository root: ``pytest tests/streamlit_app``."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from streamlit_app.services.api_client import FinObsApiClient  # noqa: E402


class Recorder:
    """httpx MockTransport handler that records requests and replays scripted responses."""

    def __init__(self, routes):
        self.routes = routes
        self.calls: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        handler = self.routes.get(request.url.path)
        if handler is None:
            return httpx.Response(404, json={"detail": "Not Found"})
        result = handler(request) if callable(handler) else handler
        if isinstance(result, Exception):
            raise result
        if isinstance(result, httpx.Response):
            return result
        return httpx.Response(200, content=json.dumps(result).encode(), headers={"content-type": "application/json"})


def make_client(routes, retries: int = 1, timeout_s: float = 2.0) -> tuple[FinObsApiClient, Recorder]:
    recorder = Recorder(routes)
    http = httpx.Client(transport=httpx.MockTransport(recorder))
    return FinObsApiClient("http://api.test", http_client=http, retries=retries, timeout_s=timeout_s,
                           sleep=lambda _s: None), recorder


@pytest.fixture
def client_factory():
    return make_client


def page(items, mode="live", backend="metric_store", offset=0, next_offset=None, limit=500):
    return {"mode": mode, "backend": backend, "offset": offset, "limit": limit, "next_offset": next_offset,
            "items": items}
