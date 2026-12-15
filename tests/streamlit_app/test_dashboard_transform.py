"""Pure transformations, timezone handling, windows and the template explanation."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pandas as pd
import pytest

from streamlit_app.context import resolve_window
from streamlit_app.models import api as m
from streamlit_app.services.data_provider import TimeWindow
from streamlit_app.utils import transform as tf
from streamlit_app.utils.explain import explain
from streamlit_app.utils.timefmt import age_seconds, fmt_ts, humanize_seconds, newest, parse_ts, to_tz

UTC = timezone.utc


# ------------------------------------------------------------------ time
@pytest.mark.parametrize("raw", ["2026-12-13T15:00:00Z", "2026-12-13T15:00:00.000Z", "2026-12-13T22:00:00+07:00",
                                 "2026-12-13 15:00:00.000000 UTC", "2026-12-13T15:00:00"])
def test_parse_ts_variants(raw):
    assert parse_ts(raw) == datetime(2026, 12, 13, 15, tzinfo=UTC)


def test_parse_ts_invalid_and_empty():
    assert parse_ts("not a time") is None and parse_ts(None) is None and parse_ts("") is None


def test_display_timezones():
    assert fmt_ts("2026-12-13T15:00:00Z", "UTC") == "2026-12-13 15:00:00 UTC"
    assert fmt_ts("2026-12-13T20:30:00Z", "Asia/Ho_Chi_Minh") == "2026-12-14 03:30:00 ICT"
    assert to_tz("2026-12-13T15:00:00Z", "Asia/Ho_Chi_Minh").utcoffset() == timedelta(hours=7)
    assert fmt_ts(None) == "—"


def test_age_and_humanize():
    now = datetime(2026, 12, 13, 16, tzinfo=UTC)
    assert age_seconds("2026-12-13T15:00:00Z", now) == 3600
    assert humanize_seconds(45) == "45 giây" and humanize_seconds(3600) == "60,0 phút"
    assert humanize_seconds(7200) == "2,0 giờ" and humanize_seconds(None) == "—"
    assert humanize_seconds(-150) == "-2,5 phút" and humanize_seconds(216000) == "2,5 ngày"
    assert newest(["2026-12-13T15:00:00Z", "bad", "2026-12-13T16:00:00Z"]) == "2026-12-13T16:00:00Z"


def test_time_window_validation():
    with pytest.raises(ValueError):
        TimeWindow(datetime(2026, 12, 13, 15), datetime(2026, 12, 13, 16))
    with pytest.raises(ValueError):
        TimeWindow(datetime(2026, 12, 13, 16, tzinfo=UTC), datetime(2026, 12, 13, 15, tzinfo=UTC))


def test_resolve_window_presets_and_custom_cap():
    anchor = datetime(2026, 12, 14, 0, 0, tzinfo=UTC)
    default = TimeWindow(anchor - timedelta(hours=1), anchor)
    w, label = resolve_window("6h", anchor, default, None, None)
    assert w.end == anchor and w.start == anchor - timedelta(hours=6) and label == "6 giờ qua"
    w, _ = resolve_window("custom", anchor, default, datetime(2026, 12, 13, 21, 50,
                                                                  tzinfo=timezone(timedelta(hours=7))), 99)
    assert w.start == datetime(2026, 12, 13, 14, 50, tzinfo=UTC) and w.minutes == 24 * 60  # capped at 24 h
    w, label = resolve_window("mode", anchor, default, None, None)
    assert w == default and label == "Mặc định"


# ------------------------------------------------------------------ frames
def obs(ts, value, status="ok", **dims):
    return m.MetricObservation(observed_at=ts, metric_name="trade_count_1m", dimensions=dims,
                               value=None if value is None else Decimal(value), status=status, unit="trades")


def test_metrics_frame_keeps_null_and_dimensions():
    frame = tf.metrics_frame([obs("2026-12-13T15:00:00Z", "4", source="binance", symbol_canonical="BTC-USDT"),
                              obs("2026-12-13T15:01:00Z", None, "no_data", source="binance", symbol_std="BTC/USD")])
    assert frame["value"].tolist()[0] == 4.0 and pd.isna(frame["value"].tolist()[1])
    assert frame["symbol"].tolist() == ["BTC-USDT", "BTC/USD"]
    assert frame["status"].tolist() == ["ok", "no_data"]


def test_empty_frames_have_columns():
    assert list(tf.metrics_frame([]).columns)[:3] == ["observed_at", "metric", "source"]
    assert tf.alerts_frame([]).empty and "severity" in tf.alerts_frame([]).columns
    assert tf.incidents_frame([]).empty and tf.layer_pivot([]).empty
    assert tf.divergence_bps(tf.ohlcv_frame([])).empty


def test_latest_per_series():
    frame = tf.metrics_frame([obs("2026-12-13T15:00:00Z", "1", source="binance"),
                              obs("2026-12-13T15:02:00Z", "3", source="binance"),
                              obs("2026-12-13T15:01:00Z", "7", source="coinbase")])
    latest = tf.latest_per_series(frame)
    assert dict(zip(latest["series"], latest["value"])) == {"binance": 3.0, "coinbase": 7.0}


def bar(minute, source, close, sym="BTC/USD"):
    c = Decimal(str(close))
    return m.Ohlcv(minute=minute, source=source, symbol_std=sym, symbol_canonical=sym, open=c, high=c, low=c,
                   close=c, volume=Decimal("1"), trade_count=1)


def test_divergence_against_median_skips_single_source_minutes():
    frame = tf.ohlcv_frame([bar("2026-12-13T15:00:00Z", "binance", 100), bar("2026-12-13T15:00:00Z", "coinbase", 102),
                            bar("2026-12-13T15:00:00Z", "kraken", 100), bar("2026-12-13T15:01:00Z", "binance", 100)])
    div = tf.divergence_bps(frame)
    assert len(div) == 3 and set(div["sources"]) == {3}
    assert div.set_index("source").loc["coinbase", "divergence_bps"] == pytest.approx(200.0)
    assert div.set_index("source").loc["binance", "divergence_bps"] == pytest.approx(0.0)


def test_missing_minutes_ranges():
    bars = [bar(f"2026-12-13T15:0{i}:00Z", "binance", 100) for i in (0, 1, 4, 5)]
    gaps = tf.missing_minutes(tf.ohlcv_frame(bars, "Asia/Ho_Chi_Minh"), None, None)
    assert gaps["minutes"].tolist() == [2]
    assert gaps["gap_start"].iloc[0].hour == 22  # stays in the display timezone


def test_layer_pivot():
    items = [m.LayerStat(layer=layer, source="binance", symbol_canonical="BTC-USDT", row_count=n)
             for layer, n in (("bronze", 10), ("silver", 8), ("gold", 3))]
    row = tf.layer_pivot(items).iloc[0]
    assert (row["bronze"], row["silver"], row["gold"], row["bronze_minus_silver"]) == (10, 8, 3, 2)


def test_candidate_evidence_and_frame():
    assert tf.parse_candidate_evidence(["baro rank=1", "rcd rank=3", "heuristic rank=2", "free text"]) == \
        {"baro": 1, "rcd": 3, "heuristic": 2}
    c = m.Candidate(candidate_node="finobs:raw.binance.trade", rank=1, score=0.049, evidence=["baro rank=1"])
    frame = tf.candidates_frame([c])
    assert frame.loc[0, "candidate"] == "raw.binance.trade" and frame.loc[0, "baro_rank"] == 1
    assert frame.loc[0, "methods_agreeing"] == 1 and pd.isna(frame.loc[0, "rcd_rank"])


def test_incidents_frame_uses_only_api_fields():
    s = m.IncidentSummary(id="INC-1", detected_at="2026-12-13T15:00:00Z", detector="rule_threshold,cross_source_c1")
    d = m.Incident(**s.model_dump(), alert_evidence={"alert_count": 4, "first_alert": {"source": "binance",
                                                                                       "severity": "high"}},
                   candidates=[])
    frame = tf.incidents_frame([s], {"INC-1": d})
    row = frame.iloc[0]
    assert row["alerts"] == 4 and row["first_source"] == "binance" and row["first_severity"] == "high"
    assert row["detectors"] == "rule_threshold, cross_source_c1" and row["top_candidate"] is None


def test_scrape_targets_keep_unknown():
    items = [m.Gauge(metric="up", job="producer", instance="producer:8000", ts="2026-12-14T00:00:00Z", value=0.0),
             m.Gauge(metric="up", job="x", instance="x:1", ts="2026-12-14T00:00:00Z", value=None)]
    assert [t["up"] for t in tf.scrape_targets(items)] == [False, None]


def test_config_backed_lookups():
    rules = tf.rule_thresholds()
    assert rules["last_live_trade_age_seconds"] == {"op": ">", "threshold": 180.0, "severity": "high"}
    assert "historical_bounds" in tf.detectors_for_metric("ingest_delay_p95_ms")
    assert len(tf.slo_config()) == 7


# ------------------------------------------------------------------ template explanation
def test_explanation_uses_only_present_fields():
    inc = m.Incident(id="INC-1", detected_at="2026-12-13T15:01:00.000Z", detector="rule_threshold",
                     alert_evidence={"first_alert": {"detector": "rule_threshold", "metric": "trade_id_gap_missing_1m",
                                                     "source": "binance", "symbol": "BTC-USDT", "observed": 3.0},
                                     "evidence": {"rule": "trade_id_gap_missing_1m > 0", "value": 3.0},
                                     "alert_count": 2, "grouping_reasons": ["same_source:binance"]},
                     candidates=[m.Candidate(candidate_node="finobs:raw.binance.trade", rank=1, score=0.05,
                                             evidence=["heuristic rank=1"]),
                                 m.Candidate(candidate_node="finobs:raw.coinbase.trade", rank=1, score=0.05,
                                             evidence=["baro rank=1"])])
    text = " ".join(explain(inc, [("finobs:raw.binance.trade", "finobs:bronze.trades_raw")]))
    assert "ID giao dịch thiếu mỗi phút" in text and "raw.binance.trade" in text
    assert "Cùng nguồn Binance" in text and "BTC-USDT" in text
    assert "Đồng hạng với raw.coinbase.trade" in text and "Không thể diễn giải điểm này thành xác suất" in text
    assert "mốc so sánh" not in text  # not provided -> not mentioned
    assert "bronze.trades_raw" in text


def test_explanation_without_candidates():
    inc = m.Incident(id="x", detected_at="2026-12-13T15:00:00Z", detector="cross_source_c1", alert_evidence={},
                     candidates=[])
    assert any("Chưa có ứng viên" in line for line in explain(inc))
