"""Streamlit AppTest: every page renders, navigation, drill-down, Top-K, filters, mode switching.

Snapshot and historical modes need no network. Live tests point the session at an unreachable URL
to check the error state; tests against a running finobs-it API are opt-in (FINOBS_TEST_LIVE_URL).
"""
from __future__ import annotations

import os
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

APP = str(Path(__file__).resolve().parents[2] / "streamlit_app" / "app.py")
PAGES = ["views/overview.py", "views/pipeline.py", "views/data_quality.py", "views/incidents.py",
         "views/root_cause.py", "views/source_trust.py", "views/market_data.py", "views/slo.py",
         "views/experiments.py", "views/system_health.py"]
DEAD_URL = "http://127.0.0.1:9"  # discard port: connection refused immediately


def app(mode: str, **state) -> AppTest:
    at = AppTest.from_file(APP, default_timeout=120)
    at.session_state["mode"] = mode
    for key, value in state.items():
        at.session_state[key] = value
    return at.run()


def texts(at: AppTest) -> str:
    parts = [e.value for e in at.markdown] + [e.value for e in at.caption] + [e.value for e in at.info] + \
        [e.value for e in at.error] + [e.value for e in at.warning]
    return "\n".join(str(p) for p in parts)


@pytest.mark.parametrize("mode", ["snapshot", "historical"])
@pytest.mark.parametrize("page", PAGES)
def test_every_page_renders_offline(mode, page):
    at = app(mode, api_url_override=DEAD_URL)
    at.switch_page(page).run()
    assert not at.exception, at.exception[0].value if at.exception else ""
    assert any(m.value.startswith("## ") for m in at.markdown)


def test_overview_header_and_kpis_snapshot():
    at = app("snapshot")
    body = texts(at)
    assert "SYNTHETIC" in body and "FinObs" in body
    assert "Incidents" in body and "SLO compliance" in body and "Not measured" in body


def test_live_unreachable_shows_error_without_fallback():
    at = app("live", api_url_override=DEAD_URL)
    assert any("Live API unreachable" in e.value for e in at.error)
    assert "demo-001" not in texts(at)  # no snapshot data substituted
    at.switch_page("views/incidents.py").run()
    assert not at.exception and any("DISCONNECTED" in e.value for e in at.error)


def test_switch_to_snapshot_button_after_failure():
    at = app("live", api_url_override=DEAD_URL)
    at.button(key="hdr_snapshot").click().run()
    assert at.session_state["mode"] == "snapshot" and not at.error


def test_mode_switch_clears_incident_selection():
    at = app("historical", selected_incident="INC-25E40E61")
    at.radio[0].set_value("snapshot").run()
    assert at.session_state["selected_incident"] is None


def test_incident_drill_down_historical():
    at = app("historical", selected_incident="INC-25E40E61")
    at.switch_page("views/incidents.py").run()
    assert not at.exception
    body = texts(at)
    assert "Incident `INC-25E40E61`" in body and "Linked RCA candidates" in body


def test_analyze_root_cause_keeps_mode_and_window():
    """The page button uses st.switch_page; mode/tz/window must survive it (they reset to defaults before)."""
    at = app("historical", selected_incident="INC-FFAE0C29", tz="Asia/Ho_Chi_Minh")
    at.switch_page("views/incidents.py").run()
    at.button(key="inc_to_rca").click().run()
    assert not at.exception
    assert at.session_state["mode"] == "historical"
    assert at.session_state["tz"] == "Asia/Ho_Chi_Minh"
    assert at.session_state["selected_incident"] == "INC-FFAE0C29"
    assert "HISTORICAL" in texts(at) and "Root Cause Analysis" in texts(at)


def test_incident_search_filter():
    at = app("historical")
    at.switch_page("views/incidents.py").run()
    at.text_input(key="inc_search").set_value("FFAE0C29").run()
    assert any("1 of 2 incidents" in c.value for c in at.caption)
    at.text_input(key="inc_search").set_value("no-such-thing").run()
    assert any("0 of 2 incidents" in c.value for c in at.caption)


def test_rca_top_k_limits_candidates():
    at = app("historical", selected_incident="INC-FFAE0C29")
    at.switch_page("views/root_cause.py").run()
    at.slider(key="rca_k").set_value(1).run()
    assert not at.exception
    frames = [df.value for df in at.dataframe if "candidate" in df.value.columns]
    assert frames and (frames[0]["rank"] <= 1).all()
    body = texts(at)
    assert "TEMPLATE" in body and "not probabilities" in body and "NOT RUN" in body


def test_rca_snapshot_demo_incident():
    at = app("snapshot")
    at.switch_page("views/root_cause.py").run()
    assert not at.exception and "raw.coinbase.trade" in texts(at)


def test_timezone_switch_changes_display():
    at = app("historical", selected_incident="INC-25E40E61")
    at.radio(key="tz").set_value("Asia/Ho_Chi_Minh").run()
    assert "ICT" in texts(at)


def test_experiments_shows_failures():
    at = app("historical")
    at.switch_page("views/experiments.py").run()
    body = texts(at)
    assert "FAIL" in body and "SIMULATED" in body and "ALG-01" in body


LIVE_URL = os.getenv("FINOBS_TEST_LIVE_URL")


@pytest.mark.skipif(not LIVE_URL, reason="set FINOBS_TEST_LIVE_URL to test against a running API")
@pytest.mark.parametrize("page", PAGES)
def test_every_page_renders_live(page):
    from datetime import date, time

    at = app("live", api_url_override=LIVE_URL, window_preset="custom", custom_date=date(2026, 12, 13),
             custom_time=time(14, 50), custom_hours=2.0)
    at.switch_page(page).run()
    assert not at.exception, at.exception[0].value if at.exception else ""
    assert not any("Live API unreachable" in e.value for e in at.error)
