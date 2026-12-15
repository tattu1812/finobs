"""Providers: labels, no silent fallback, staleness, snapshot/historical behaviour, cache isolation."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import httpx
import pytest
from conftest import make_client, page

from streamlit_app.services import evidence
from streamlit_app.services.api_client import ErrorKind
from streamlit_app.services.api_provider import ApiProvider, DirectFetcher
from streamlit_app.services.data_provider import DataLabel, TimeWindow
from streamlit_app.services.historical_provider import HistoricalProvider
from streamlit_app.services.snapshot_provider import SnapshotProvider, synthetic_ohlcv

NOW = datetime.now(timezone.utc).replace(second=0, microsecond=0)
LIVE_HEALTH = {"status": "ok", "mode": "live", "backend": "metric_store ok"}


def provider(routes, **kw):
    client, rec = make_client(routes, retries=0)
    return ApiProvider("live:test", "live", "", DirectFetcher(client), base_url="http://api.test", **kw), rec


def test_archive_quality_uses_weighted_minutes_not_mean_of_percentages():
    p, _ = provider({"/health": {"mode": "historical", "status": "ok"},
                     "/history/quality": {"snapshot_id": "1", "age_limit": 30, "min_trades": 1, "days": [
                         dict(day="2026-12-05", source="coinbase", minutes=2, active=1, fresh=0),
                         dict(day="2026-12-05", source="binance", minutes=8, active=8, fresh=8)]}})
    result = p.archive_quality()
    assert result.ok and result.data.day_count == 1
    assert result.data.share("fresh") == 0.8 and result.data.share("active") == 0.9


def test_archive_incident_queries_and_layer_summary_share_window():
    p, recorder = provider({"/health": {"status": "ok", "mode": "historical"}, "/incidents": [],
                            "/incidents/INC-123": {"id": "INC-123", "detected_at": "2026-12-05T11:00:00Z",
                                                  "detector": "rule_threshold"},
                            "/layers/stats": page([], mode="historical", backend="duckdb")})
    start = datetime(2026, 12, 5, 11, tzinfo=timezone.utc)
    p.archive_window = TimeWindow(start, start + timedelta(hours=1))
    assert p.incidents().ok and p.incident("INC-123").ok and p.layer_stats(p.archive_window).ok
    assert p.pipeline_health().label == DataLabel.UNAVAILABLE
    calls = {r.url.path: dict(r.url.params) for r in recorder.calls}
    for path in ("/incidents", "/incidents/INC-123", "/layers/stats"):
        assert calls[path]["start"] == "2026-12-05T11:00:00Z"
        assert calls[path]["end"] == "2026-12-05T12:00:00Z"
    assert calls["/layers/stats"]["rollup"] == "true"
    assert "/pipeline/health" not in calls


def metric(ts, value="1.0", status="ok"):
    return {"observed_at": ts, "metric_name": "trade_count_1m",
            "dimensions": {"source": "binance", "symbol_canonical": "BTC-USDT"}, "value": value, "status": status,
            "unit": "trades", "pillar": "volume"}


@pytest.mark.parametrize("mode,label", [("live", DataLabel.LIVE), ("synthetic_replay", DataLabel.SYNTHETIC),
                                        ("other_snapshot", DataLabel.SNAPSHOT)])
def test_label_comes_from_reported_mode(mode, label):
    p, _ = provider({"/health": {"status": "ok", "mode": mode}, "/incidents": []})
    assert p.health().label == label
    result = p.incidents()
    assert result.label == label and result.ok and result.is_empty


def test_unreachable_api_is_disconnected_not_fallback():
    p, _ = provider({"/health": lambda r: httpx.ConnectError("refused", request=r),
                     "/incidents": lambda r: httpx.ConnectError("refused", request=r)})
    for result in (p.health(), p.incidents(), p.trust()):
        assert result.label == DataLabel.DISCONNECTED and result.data is None and not result.ok


def test_503_is_disconnected_with_detail():
    p, _ = provider({"/health": LIVE_HEALTH,
                     "/layers/stats": httpx.Response(503, json={"detail": "Trino unavailable"})})
    result = p.layer_stats(TimeWindow(NOW - timedelta(hours=1), NOW))
    assert result.label == DataLabel.DISCONNECTED and result.error.message == "Trino unavailable"


def test_404_keeps_mode_and_carries_error():
    p, rec = provider({"/health": LIVE_HEALTH})
    result = p.incident("INC/../x", k=3)
    assert result.error.kind == ErrorKind.NOT_FOUND and result.label == DataLabel.LIVE
    paths = [c.url.raw_path for c in rec.calls]
    assert b"/incidents/INC%2F..%2Fx?k=3" in paths  # id is path-encoded, k sent as query


def test_stale_when_newest_record_is_old_and_window_is_now():
    old = (NOW - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    p, _ = provider({"/health": LIVE_HEALTH, "/metrics": page([metric(old)])}, stale_after_s=900)
    result = p.metrics(TimeWindow(NOW - timedelta(hours=3), NOW + timedelta(minutes=1)))
    assert result.label == DataLabel.STALE and "cách đây" in result.note


def test_not_stale_for_a_past_window():
    p, _ = provider({"/health": LIVE_HEALTH, "/metrics": page([metric("2026-12-13T15:00:00Z")])})
    result = p.metrics(TimeWindow(datetime(2026, 12, 13, 14, tzinfo=timezone.utc),
                                  datetime(2026, 12, 13, 16, tzinfo=timezone.utc)))
    assert result.label == DataLabel.LIVE and result.newest_ts == "2026-12-13T15:00:00Z"


def test_null_metric_value_is_not_zero():
    p, _ = provider({"/health": LIVE_HEALTH,
                     "/metrics": page([metric("2026-12-13T15:00:00Z", None, "source_unavailable")])})
    result = p.metrics(TimeWindow(datetime(2026, 12, 13, 14, tzinfo=timezone.utc),
                                  datetime(2026, 12, 13, 16, tzinfo=timezone.utc)))
    assert result.data[0].value is None and result.data[0].status == "source_unavailable"


def test_window_and_filters_sent_as_query():
    p, rec = provider({"/health": LIVE_HEALTH, "/alerts": page([])})
    p.alerts(TimeWindow(datetime(2026, 12, 13, 14, tzinfo=timezone.utc), datetime(2026, 12, 13, 15,
                                                                                tzinfo=timezone.utc)),
             severity="high", status="open", source=None)
    params = dict(rec.calls[-1].url.params)
    assert params["start"] == "2026-12-13T14:00:00Z" and params["end"] == "2026-12-13T15:00:00Z"
    assert params["severity"] == "high" and params["status"] == "open" and "source" not in params


# ------------------------------------------------------------------ snapshot (in-process api.main)
@pytest.fixture(scope="module")
def snapshot():
    return SnapshotProvider()


def test_snapshot_runs_the_real_api(snapshot):
    health = snapshot.health()
    assert health.label == DataLabel.SYNTHETIC and health.mode == "synthetic_replay"
    assert [i.id for i in snapshot.incidents().data] == ["demo-001"]
    one = snapshot.incident("demo-001", k=1)
    assert one.ok and all(c.rank <= 1 for c in one.data.candidates)
    assert snapshot.incident("nope").error.kind == ErrorKind.NOT_FOUND
    assert snapshot.incident("demo-001", k=0).error.kind == ErrorKind.VALIDATION
    assert snapshot.incident("demo-001", k=51).error.kind == ErrorKind.VALIDATION


def test_snapshot_does_not_invent_live_only_data(snapshot):
    window = snapshot.default_window()
    for result in (snapshot.metrics(window), snapshot.alerts(window), snapshot.layer_stats(window),
                   snapshot.pipeline_health(), snapshot.pilots()):
        assert result.label == DataLabel.UNAVAILABLE and result.data is None


def test_snapshot_ohlcv_is_deterministic_and_labelled(snapshot):
    window = snapshot.default_window()
    a, b = snapshot.ohlcv(window), snapshot.ohlcv(window)
    assert a.label == DataLabel.SYNTHETIC and [x.model_dump() for x in a.data] == [x.model_dump() for x in b.data]
    assert all(x.volume is None for x in a.data)  # the fixture has no trade size
    coinbase = {x.minute: x.close for x in synthetic_ohlcv() if x.source == "coinbase"}
    assert coinbase["2026-11-25T16:15:00Z"] > coinbase["2026-11-25T16:14:00Z"] * Decimal("1.04")  # the replayed 5 % drift


# ------------------------------------------------------------------ historical evidence
def unreachable_reports():
    client, _ = make_client({"/pilots": lambda r: httpx.ConnectError("down", request=r)}, retries=0)
    return ApiProvider("live:x", "live", "", DirectFetcher(client), base_url="http://api.test")


def test_historical_mirrors_live_api_mapping():
    """evidence.live_shape_incident == api.main.LiveBackend.snapshot() on the same LiveRca output."""
    from api.main import LiveBackend

    rca_out = evidence.e2e_rca()["result"]

    class FakeRca:
        def alerts(self, start, end):
            return []

        def incidents(self, start, end, alerts=None):
            return rca_out

    backend = LiveBackend("unused", rca=FakeRca())
    expected = [i.model_dump() for i in backend.snapshot().incidents]
    ours = [{k: v for k, v in i.items() if k != "evidence_context"} for i in evidence.e2e_incidents()]
    assert ours == expected


def test_historical_provider():
    hp = HistoricalProvider(unreachable_reports())
    assert hp.health().label == DataLabel.HISTORICAL
    ids = [i.id for i in hp.incidents().data]
    assert ids == ["INC-25E40E61", "INC-FFAE0C29"]
    big = hp.incident(ids[0], k=50)
    assert big.ok and "top 5" in big.note
    assert len(hp.incident(ids[0], k=1).data.candidates) >= 1
    assert all(c.rank <= 1 for c in hp.incident(ids[0], k=1).data.candidates)
    assert hp.incident("nope").error.kind == ErrorKind.NOT_FOUND
    assert hp.incident(ids[0], k=0).error.kind == ErrorKind.VALIDATION
    assert {t.source for t in hp.trust().data} == {"binance", "coinbase"}
    window = hp.default_window()
    alerts = hp.alerts(window)
    assert len(alerts.data) == 202
    assert all(a.detector == "cross_source_c1" for a in hp.alerts(window, detector="cross_source_c1").data)
    assert hp.metrics(window).label == DataLabel.UNAVAILABLE
    pilots = hp.pilots()
    assert pilots.label == DataLabel.DISCONNECTED and pilots.data is None


# ------------------------------------------------------------------ cache isolation (st.cache_data)
def test_cache_is_isolated_by_provider_key_and_params():
    from streamlit_app.services import runtime

    runtime.clear_cache()
    live_client, live_rec = make_client({"/health": LIVE_HEALTH}, retries=0)
    snap_client, snap_rec = make_client({"/health": {"status": "ok", "mode": "synthetic_replay"}}, retries=0)
    live = runtime.CachedFetcher(live_client, "live:http://a")
    snap = runtime.CachedFetcher(snap_client, "snapshot:in-process")
    assert live.get("/health", ()).data["mode"] == "live"
    assert snap.get("/health", ()).data["mode"] == "synthetic_replay"
    live.get("/health", ())
    assert len(live_rec.calls) == 1 and len(snap_rec.calls) == 1  # second call served from cache
    live.get("/health", (("k", "1"),))
    assert len(live_rec.calls) == 2  # different params -> different entry
    runtime.clear_cache()
    live.get("/health", ())
    assert len(live_rec.calls) == 3
