"""FinObsApiClient: parsing, HTTP errors, timeout, bounded retry, paging."""
from __future__ import annotations

from datetime import datetime, timezone

import httpx
import pytest
from conftest import make_client, page

from streamlit_app.models import api as m
from streamlit_app.services.api_client import ErrorKind, FinObsApiClient, normalize_params

HEALTH = {"status": "ok", "mode": "live", "backend": "metric_store ok, 3 alerts"}
ALERT = {"alert_id": "AL-1", "detector": "rule_threshold", "metric": "trade_id_gap_missing_1m", "source": "binance",
         "symbol": "BTC-USDT", "asset": "finobs:raw.binance.trade", "ts": "2026-12-13T15:00:00Z",
         "detected_at": "2026-12-13T15:00:00Z", "severity": "medium", "status": "open", "score": 3.0,
         "observed": 3.0, "baseline": None}


def test_health_parses():
    client, rec = make_client({"/health": HEALTH})
    health, resp = FinObsApiClient.parse(client.get("/health"), m.Health)
    assert resp.ok and health.mode == "live" and health.backend.startswith("metric_store")
    assert rec.calls[0].method == "GET"


@pytest.mark.parametrize("status,kind", [(404, ErrorKind.NOT_FOUND), (422, ErrorKind.VALIDATION),
                                         (500, ErrorKind.SERVER), (503, ErrorKind.SERVICE),
                                         (405, ErrorKind.NOT_ALLOWED), (418, ErrorKind.CLIENT)])
def test_http_errors_are_typed(status, kind):
    client, _ = make_client({"/x": httpx.Response(status, json={"detail": "boom"})}, retries=0)
    resp = client.get("/x")
    assert not resp.ok and resp.error.kind == kind and resp.status == status and resp.data is None


def test_422_list_detail_is_readable():
    detail = [{"loc": ["query", "k"], "msg": "Input should be greater than or equal to 1", "type": "x"}]
    client, _ = make_client({"/incidents/a": httpx.Response(422, json={"detail": detail})})
    resp = client.get("/incidents/a", {"k": 0})
    assert resp.error.kind == ErrorKind.VALIDATION
    assert resp.error.message == "k: Input should be greater than or equal to 1"


def test_timeout_and_unavailable_are_retried_but_bounded():
    client, rec = make_client({"/health": lambda r: httpx.ReadTimeout("slow", request=r)}, retries=2)
    resp = client.get("/health")
    assert resp.error.kind == ErrorKind.TIMEOUT and resp.attempts == 3 and len(rec.calls) == 3

    client, rec = make_client({"/health": lambda r: httpx.ConnectError("refused", request=r)}, retries=1)
    resp = client.get("/health")
    assert resp.error.kind == ErrorKind.UNAVAILABLE and len(rec.calls) == 2


def test_503_retried_then_success():
    answers = [httpx.Response(503, json={"detail": "Trino unavailable"}), HEALTH]
    client, rec = make_client({"/health": lambda r: answers.pop(0)}, retries=1)
    resp = client.get("/health")
    assert resp.ok and resp.attempts == 2 and len(rec.calls) == 2


@pytest.mark.parametrize("status", [404, 422, 500])
def test_no_retry_on_non_transient(status):
    client, rec = make_client({"/x": httpx.Response(status, json={"detail": "no"})}, retries=3)
    client.get("/x")
    assert len(rec.calls) == 1


def test_bad_json_and_schema_drift():
    client, _ = make_client({"/health": httpx.Response(200, content=b"<html>")})
    assert client.get("/health").error.kind == ErrorKind.BAD_PAYLOAD
    client, _ = make_client({"/health": {"status": "ok"}})  # 'mode' missing
    _, resp = FinObsApiClient.parse(client.get("/health"), m.Health)
    assert resp.error.kind == ErrorKind.BAD_PAYLOAD and "mode" in resp.error.message


def test_missing_optional_fields_stay_none():
    item = {k: v for k, v in ALERT.items() if k not in ("observed", "baseline", "status")}
    client, _ = make_client({"/alerts": page([item])})
    result = client.get_all_pages("/alerts", {}, m.Alert)
    assert result.ok and result.items[0].observed is None and result.items[0].status is None


def test_decimal_strings_are_decimals():
    bar = {"minute": "2026-12-13T15:32:00Z", "source": "binance", "symbol_std": "BTC/USD",
           "symbol_canonical": "BTC-USDT", "open": "60360.98", "high": "60379.03", "low": "60356.15",
           "close": "60372.27815015", "volume": "0.066138030000000000", "trade_count": 10}
    client, _ = make_client({"/ohlcv": page([bar], backend="trino")})
    result = client.get_all_pages("/ohlcv", {}, m.Ohlcv)
    assert str(result.items[0].close) == "60372.27815015"


def test_paging_follows_next_offset_with_fixed_filter():
    def handler(request):
        offset = int(request.url.params["offset"])
        assert request.url.params["start"] == "2026-12-13T14:00:00Z"  # window kept between pages
        items = [dict(ALERT, alert_id=f"AL-{offset + i}") for i in range(2)]
        return page(items, offset=offset, next_offset=offset + 2 if offset < 4 else None, limit=2)

    client, rec = make_client({"/alerts": handler})
    window = {"start": datetime(2026, 12, 13, 14, tzinfo=timezone.utc),
              "end": datetime(2026, 12, 13, 15, tzinfo=timezone.utc)}
    result = client.get_all_pages("/alerts", window, m.Alert, page_size=2)
    assert result.ok and len(result.items) == 6 and result.pages == 3 and not result.truncated
    assert [c.url.params["offset"] for c in rec.calls] == ["0", "2", "4"]
    assert result.mode == "live" and result.backend == "metric_store"


def test_paging_truncates_at_max_items():
    client, _ = make_client({"/alerts": lambda r: page([ALERT] * 3, next_offset=int(r.url.params["offset"]) + 3)})
    result = client.get_all_pages("/alerts", {}, m.Alert, max_items=5)
    assert result.truncated and len(result.items) == 5


def test_paging_rejects_non_advancing_offset():
    client, _ = make_client({"/alerts": page([ALERT], next_offset=0)})
    result = client.get_all_pages("/alerts", {}, m.Alert)
    assert result.error.kind == ErrorKind.BAD_PAYLOAD


def test_normalize_params():
    params = normalize_params({"b": None, "a": "", "start": datetime(2026, 12, 13, 22, tzinfo=timezone.utc),
                               "k": 5, "flag": True})
    assert params == (("flag", "true"), ("k", "5"), ("start", "2026-12-13T22:00:00Z"))
    with pytest.raises(ValueError):
        normalize_params({"start": datetime(2026, 12, 13)})


def test_plus_offset_converted_to_utc_z():
    from zoneinfo import ZoneInfo

    local = datetime(2026, 12, 14, 5, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
    assert normalize_params({"start": local}) == (("start", "2026-12-13T22:00:00Z"),)
