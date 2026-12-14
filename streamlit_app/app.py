"""FinObs dashboard entry point: ``streamlit run streamlit_app/app.py``.

Builds the session context (data mode, timezone, fixed time window), renders the header and the
sidebar controls, then runs the selected page from ``views/``.
"""
from __future__ import annotations

import sys
import time
from datetime import datetime, time as dtime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import streamlit as st  # noqa: E402

st.set_page_config(page_title="FinObs · Data Observability", page_icon=":material/monitoring:", layout="wide",
                   initial_sidebar_state="expanded")

from streamlit_app import navigation  # noqa: E402
from streamlit_app.components.status import badge_html, label_badge  # noqa: E402
from streamlit_app.components.theme import STATUS_COLORS, apply_theme  # noqa: E402
from streamlit_app.config import APP_NAME, APP_SUBTITLE, MODES, TIMEZONES, redact_url  # noqa: E402
from streamlit_app.context import (  # noqa: E402
    CTX_KEY,
    MAX_LIVE_WINDOW_H,
    WINDOW_PRESETS,
    PageContext,
    anchor_now,
    resolve_window,
)
from streamlit_app.services import runtime  # noqa: E402
from streamlit_app.services.data_provider import DataLabel, TimeWindow  # noqa: E402
from streamlit_app.utils.timefmt import TZ_LABELS, fmt_ts, zone  # noqa: E402

MODE_TEXT = {"snapshot": "Snapshot (offline demo)", "live": "Live API", "historical": "Historical evidence"}
MODE_CAPTION = {"snapshot": "In-process FastAPI snapshot · synthetic replay",
                "live": "finobs-it read-only API",
                "historical": "Verified E2E evidence + stored pilot reports"}
REFRESH_CHOICES = [30, 60, 120, 300]
E2E_LIVE_WINDOW = (datetime(2026, 12, 13, 14, 50, tzinfo=timezone.utc), 2.0)

settings = runtime.SETTINGS


# Streamlit drops a keyed widget's state when a run is interrupted before the widget renders (st.switch_page
# from a page button). Keep a shadow copy and restore it, so mode, window and timezone survive drill-downs.
KEPT_WIDGETS = ("mode", "tz", "window_preset", "custom_date", "custom_time", "custom_hours", "auto_refresh",
                "refresh_interval", "rca_k")


def _restore_widgets() -> None:
    for key in KEPT_WIDGETS:
        shadow = f"_keep_{key}"
        if key not in st.session_state and shadow in st.session_state:
            st.session_state[key] = st.session_state[shadow]


def _remember_widgets() -> None:
    for key in KEPT_WIDGETS:
        if key in st.session_state:
            st.session_state[f"_keep_{key}"] = st.session_state[key]


def _init_state() -> None:
    _restore_widgets()
    defaults = {"mode": settings.mode, "tz": settings.timezone, "window_preset": "mode", "anchor": anchor_now(),
                "auto_refresh": False, "refresh_interval": 60, "rca_k": 5, "selected_incident": None,
                "custom_hours": 1.0}
    for key, value in defaults.items():
        st.session_state.setdefault(key, value)
    st.session_state["_last_full_run"] = time.monotonic()


def _on_mode_change() -> None:
    # Incident ids belong to one mode's data: never carry a selection across modes.
    st.session_state["selected_incident"] = None
    st.session_state["window_preset"] = "mode"


def _refresh() -> None:
    runtime.clear_cache()
    st.session_state["anchor"] = anchor_now()


def _use_e2e_window() -> None:
    start, hours = E2E_LIVE_WINDOW
    local = start.astimezone(zone(st.session_state["tz"]))
    st.session_state.update(window_preset="custom", custom_date=local.date(), custom_time=local.time(),
                            custom_hours=hours)


def sidebar() -> tuple[str, str]:
    with st.sidebar:
        st.radio("Data mode", MODES, key="mode", format_func=MODE_TEXT.get, on_change=_on_mode_change,
                 captions=[MODE_CAPTION[m] for m in MODES],
                 help="Modes never fall back to each other: if the live API fails, the page says so.")
        st.radio("Timezone", TIMEZONES, key="tz", format_func=TZ_LABELS.get, horizontal=True,
                 help="API timestamps are UTC; conversion is for display only.")
        st.selectbox("Time window", list(WINDOW_PRESETS), key="window_preset", format_func=WINDOW_PRESETS.get,
                     help="Applies to /metrics, /alerts, /ohlcv and /layers/stats (max 24 h). Incidents and trust "
                          "use the API's own 180-minute lookback.")
        if st.session_state["window_preset"] == "custom":
            tz = st.session_state["tz"]
            now_local = datetime.now(timezone.utc).astimezone(zone(tz))
            st.session_state.setdefault("custom_date", now_local.date())
            st.session_state.setdefault("custom_time", dtime(now_local.hour, 0))
            c1, c2 = st.columns(2)
            c1.date_input("Start date", key="custom_date")
            c2.time_input("Start time", key="custom_time", step=timedelta(minutes=5))
            st.number_input("Duration (hours)", min_value=0.25, max_value=float(MAX_LIVE_WINDOW_H), step=0.25,
                            key="custom_hours")
            st.caption(f"Start time is in {TZ_LABELS[tz]}.")
        if st.session_state["mode"] == "live":
            st.button("Jump to E2E-2 data window (13 Dec)", on_click=_use_e2e_window, width="stretch",
                      help="2026-12-13 14:50–16:50 UTC: the last window with pipeline activity in the finobs-it "
                           "stores. Still read live from the API.")
        c1, c2 = st.columns([1, 1])
        c1.button("Refresh", icon=":material/refresh:", on_click=_refresh, width="stretch",
                  help="Clear cached API answers and move the window end to now.")
        if st.session_state["mode"] == "live":
            c2.toggle("Auto", key="auto_refresh", help="Re-run the page on a timer (live mode only).")
            if st.session_state["auto_refresh"]:
                st.select_slider("Auto-refresh every", REFRESH_CHOICES, key="refresh_interval",
                                 format_func=lambda s: f"{s} s")
    return st.session_state["mode"], st.session_state["tz"]


def build_context(mode: str, tz: str) -> PageContext:
    provider = runtime.get_provider(mode, url=st.session_state.get("api_url_override") or None)
    anchor = st.session_state["anchor"]
    if mode == "live":
        mode_default = TimeWindow(anchor - timedelta(hours=1), anchor)
    else:
        mode_default = provider.default_window()
    custom_start = None
    if st.session_state["window_preset"] == "custom" and "custom_date" in st.session_state:
        naive = datetime.combine(st.session_state["custom_date"], st.session_state["custom_time"])
        custom_start = naive.replace(tzinfo=zone(tz))
    window, label = resolve_window(st.session_state["window_preset"], anchor, mode_default, custom_start,
                                   st.session_state.get("custom_hours"))
    return PageContext(mode=mode, provider=provider, settings=settings, tz=tz, window=window, window_label=label,
                       anchor=anchor)


def header(ctx: PageContext) -> None:
    health = ctx.provider.health()
    mode_badge = badge_html(ctx.mode.upper(), "#d8dee9", "▣", "Selected data mode")
    if health.ok:
        conn = badge_html("CONNECTED" if ctx.mode != "historical" else "EVIDENCE LOADED", STATUS_COLORS["ok"], "✓",
                          health.data.backend or "")
    else:
        conn = badge_html("DISCONNECTED", STATUS_COLORS["error"], "✕",
                          health.error.describe() if health.error else (health.note or ""))
    data = label_badge(health.label, health.mode if health.mode and health.mode not in ("live", "historical") else "")
    where = "in-process" if ctx.mode == "snapshot" else redact_url(getattr(ctx.provider, "base_url", ""))
    meta = (f'{mode_badge}{data}{conn}<span>{where}</span><span>·</span>'
            f'<span>window {fmt_ts(ctx.window.start, ctx.tz, seconds=False)} → '
            f'{fmt_ts(ctx.window.end, ctx.tz, seconds=False)}</span><span>·</span>'
            f'<span>refreshed {fmt_ts(health.fetched_at, ctx.tz)}</span>')
    st.markdown(f'<div class="fo-header"><div><span class="fo-title">{APP_NAME}</span>'
                f'<span class="fo-sub">{APP_SUBTITLE}</span></div><div class="fo-meta">{meta}</div></div>',
                unsafe_allow_html=True)
    if not health.ok and ctx.mode == "live":
        st.error(f"Live API unreachable at {redact_url(ctx.provider.base_url)} — "
                 f"{health.error.describe() if health.error else health.note}. Pages show the error state; "
                 "nothing is replaced with demo data. Retry with **Refresh** or choose another data mode.",
                 icon=":material/cloud_off:")
        c1, c2, _ = st.columns([1, 1, 4])
        c1.button("Retry", on_click=_refresh, key="hdr_retry", icon=":material/refresh:")
        c2.button("Switch to Snapshot", key="hdr_snapshot", on_click=lambda: (
            st.session_state.update(mode="snapshot"), _on_mode_change()))
    elif health.label == DataLabel.SYNTHETIC and ctx.mode == "live":
        st.warning("The API at this URL reports mode=synthetic_replay: it is serving the offline demo snapshot, "
                   "not live data.", icon=":material/info:")


def auto_refresh(ctx: PageContext) -> None:
    if ctx.mode != "live" or not st.session_state.get("auto_refresh"):
        return
    interval = int(st.session_state.get("refresh_interval", 60))

    @st.fragment(run_every=interval)
    def _tick():
        # The first call happens inside the full run; later timer calls trigger a full rerun.
        if time.monotonic() - st.session_state.get("_last_full_run", 0) >= interval - 1:
            st.session_state["anchor"] = anchor_now()
            st.rerun(scope="app")

    with st.sidebar:
        _tick()
        st.caption(f"Auto-refresh every {interval} s (API cache {settings.cache_ttl_s} s).")


def main() -> None:
    apply_theme()
    _init_state()
    page = st.navigation(navigation.pages(), position="sidebar", expanded=True)
    mode, tz = sidebar()
    _remember_widgets()
    try:
        ctx = build_context(mode, tz)
    except Exception as exc:  # noqa: BLE001 — e.g. snapshot app failed to start: say it, do not fall back
        st.error(f"Could not start the **{MODE_TEXT[mode]}** data provider: {type(exc).__name__}: {exc}",
                 icon=":material/error:")
        st.stop()
    st.session_state[CTX_KEY] = ctx
    header(ctx)
    auto_refresh(ctx)
    page.run()


main()
