"""Validate Vietnamese display boundaries without a running API, model or Streamlit server."""
from datetime import datetime, timezone
from unittest.mock import patch

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.cards import Kpi, fmt_num, kpi_html
from streamlit_app.components.charts import select_series, styled
from streamlit_app.components.data import dataframe
from streamlit_app.components.pipeline_model import lineage_dot, measure, topology_dot
from streamlit_app.components.theme import PANEL, SOURCE_COLORS
from streamlit_app.models.api import Candidate, Incident
from streamlit_app.utils import transform as tf
from streamlit_app.utils.explain import explain
from streamlit_app.utils.vi import label


def test_catalog_and_dimensions_have_vietnamese_labels():
    for category in tf.DIMENSIONS:
        assert label(category) != category
    for key, metric in tf.metric_catalog().items():
        assert label(key) != key
        assert label(metric["unit"]) != metric["unit"]
        assert label(metric["pillar"]) != metric["pillar"]
    for slo in tf.slo_config():
        assert label(slo["name"]) != slo["name"]
    assert label("trade_id_gap_missing_1m") == "ID giao dịch thiếu mỗi phút"
    assert label("coinbase · BTC-USD") == "Coinbase · BTC-USD"
    assert label("same_source:binance") == "Cùng nguồn Binance"
    assert label("INC-777") == "INC-777"
    assert label("new_metric") == "new_metric"
    assert label("rule_threshold,cross_source_c1") == "Ngưỡng cố định, C1 liên sàn"
    assert label("within_window:600s") == "Trong vòng 600 giây"


def test_table_only_translates_visible_fields():
    original = pd.DataFrame({
        "source": ["binance", "coinbase"], "status": ["ok", "no_data"],
        "metric": ["close_price", "close_price"], "value": [123.25, None],
        "detectors": ["rule_threshold, cross_source_c1", None], "symbol": ["BTC-USDT", "BTC-USD"],
        "high": [456, 111], "severity": ["high", "low"], "id": ["INC-1", "INC-2"],
    })
    saved = original.copy()
    options = {"value": st.column_config.NumberColumn(format="%.2f"), "id": "Mã sự cố"}
    with patch("streamlit_app.components.data.st.dataframe") as render:
        result = dataframe(original, column_config=options, on_select="rerun", key="table")
    assert result is render.return_value
    display = render.call_args.args[0]
    config = render.call_args.kwargs["column_config"]
    assert config["value"]["label"] == "Giá trị" and config["value"]["type_config"]["format"] == "%.2f"
    assert config["high"] == "Cao nhất" and config["id"] == "Mã sự cố"
    assert display["severity"].tolist() == ["Cao", "Thấp"]
    assert display["metric"].iloc[0] == "Giá đóng cửa"
    assert display["status"].iloc[1] == "Không có dữ liệu"
    assert display["detectors"].iloc[0] == "Ngưỡng cố định, C1 liên sàn"
    assert display["detectors"].iloc[1] is None
    assert display["value"].equals(original["value"])
    assert render.call_args.kwargs["key"] == "table"
    assert render.call_args.kwargs["on_select"] == "rerun"
    pd.testing.assert_frame_equal(original, saved)
    assert options["value"]["label"] is None


def test_chart_defaults_to_btc_and_preserves_missing_samples():
    frame = pd.DataFrame({
        "source": ["binance", "coinbase", "binance", "binance"],
        "symbol": ["BTC-USDT", "BTC-USD", "BTC-USDT", "ADA-USDT"],
        "status": ["ok", "ok", "no_data", "ok"], "value": [100, 101, None, 2]})
    with patch("streamlit_app.components.charts.st") as ui:
        ui.multiselect.side_effect = lambda *args, **kw: kw["default"]
        selected = select_series(frame, "chart")
        assert selected.index.tolist() == [0, 1, 2]
        assert len(ui.multiselect.call_args.args[1]) == 3
        ui.multiselect.side_effect = None
        ui.multiselect.return_value = []
        assert select_series(frame, "chart").empty
        ui.multiselect.return_value = ["binance · ADA-USDT"]
        assert select_series(frame, "chart").index.tolist() == [3]
        ui.multiselect.reset_mock()
        assert select_series(frame.iloc[:1], "chart").equals(frame.iloc[:1])
        ui.multiselect.assert_not_called()


def test_chart_style_preserves_categories_and_uses_numeric_date():
    frame = pd.DataFrame({"ts": [datetime(2026, 12, 3, 11, 1, tzinfo=timezone.utc)]})
    fig = styled(go.Figure(go.Scatter(x=frame["ts"], y=[2], mode="lines", name="coinbase")))
    assert fig.data[0].name == "Coinbase" and fig.data[0].line.color == SOURCE_COLORS["coinbase"]
    assert "%d/%m" in fig.layout.xaxis.tickformat and "%H:%M" in fig.layout.xaxis.tickformat
    assert fig.layout.separators == ",." and fig.layout.plot_bgcolor == PANEL
    assert fig.layout.hovermode == "x unified"
    bars = styled(go.Figure(go.Bar(x=["XRP-USD", "BTC-USD"], y=[1, 2], name="high")))
    assert bars.data[0].name == "Cao" and bars.layout.xaxis.tickformat is None


def test_candlestick_hover_and_timezone():
    bars = go.Candlestick(x=[datetime(2026, 12, 3, 11, 1)], open=[2], high=[3], low=[1], close=[2])
    fig = styled(go.Figure(bars), xaxis_title="Thời gian (Asia/Ho_Chi_Minh)")
    assert fig.layout.xaxis.title.text == "Thời gian (giờ Việt Nam)"
    assert "Mở cửa %{open}" in fig.data[0].hovertemplate
    assert "Đóng cửa %{close}" in fig.data[0].hovertemplate


def test_archive_does_not_claim_hybrid_ranking():
    incident = Incident(id="test", detected_at="2026-12-05T11:01:00Z", detector="rule_threshold",
                        alert_evidence={"method": "heuristic", "lineage_source": "static"},
                        candidates=[Candidate(rank=1, candidate_node="finobs:raw.binance.trade", score=1.0)])
    note = " ".join(explain(incident, tz="Asia/Ho_Chi_Minh"))
    assert "Quy tắc theo luồng dữ liệu" in note and "kết hợp" not in note
    assert "18:01:00 ICT" in note


def test_card_formatting_and_escaping():
    assert fmt_num(1200) == "1.200" and fmt_num(12345.6, 2) == "12.345,60"
    assert fmt_num(0) == "0" and fmt_num(None) == "—"
    html = kpi_html(Kpi("close_price", "42", "seconds", context="<&", status="ok"))
    assert "Giá đóng cửa" in html and "giây" in html and "&lt;&amp;" in html


def test_diagram_preserves_measured_states_and_identifiers():
    states = measure(None, trino_ok=True, metric_store_ok=None, incidents_ok=None, api_ok=False)
    assert states["trino"].state == "reachable" and states["api"].state == "error"
    assert states["metric_store"].state == "unmeasured"
    dot = topology_dot(states)
    assert "Chưa đo" in dot and "Truy vấn được" in dot and "Lỗi truy vấn" in dot
    graph = lineage_dot([("finobs:raw.binance.trade", "bronze.trades_raw")],
                        {"finobs:raw.binance.trade": 1}, {"bronze.trades_raw"}, set())
    assert "Ứng viên hạng 1" in graph and "raw.binance.trade" in graph
