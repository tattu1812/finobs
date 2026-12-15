"""FinObs dashboard entry point: ``streamlit run streamlit_app/app.py``.

Builds the session context (data mode, timezone, fixed time window), renders the header and the
sidebar controls, then runs the selected page from ``views/``.
"""
from __future__ import annotations

import os
import sys
import time
from datetime import datetime, time as dtime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import streamlit as st  # noqa: E402

st.set_page_config(page_title="FinObs · Phân tích dữ liệu", page_icon=":material/monitoring:", layout="wide",
                   initial_sidebar_state="auto")

from streamlit_app import navigation  # noqa: E402
from streamlit_app.components.status import badge_html, label_badge  # noqa: E402
from streamlit_app.components.theme import STATUS_COLORS, apply_theme  # noqa: E402
from streamlit_app.config import APP_NAME, APP_SUBTITLE, TIMEZONES, redact_url  # noqa: E402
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

MODE_TEXT = {"snapshot": "Mô phỏng", "live": "Kết nối API", "historical": "Báo cáo kiểm thử"}
MODE_CAPTION = {"snapshot": "Mẫu minh họa ngoại tuyến", "live": "Kho dữ liệu trên máy",
                "historical": "Kết quả kiểm thử tích hợp E2E"}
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


def _clear_incident() -> None:
    st.session_state["selected_incident"] = None


def _change_tz() -> None:
    s = st.session_state
    if "custom_date" in s and "custom_time" in s:
        old = zone(s.get("_keep_tz", "UTC"))
        start = datetime.combine(s["custom_date"], s["custom_time"], tzinfo=old).astimezone(zone(s["tz"]))
        s.update(custom_date=start.date(), custom_time=start.time())


def _pilot() -> None:
    start = datetime(2026, 12, 5, 11, tzinfo=timezone.utc).astimezone(zone(st.session_state["tz"]))
    st.session_state.update(window_preset="custom", custom_date=start.date(), custom_time=start.time(),
                            custom_hours=1.0, selected_incident=None)


def sidebar() -> tuple[str, str]:
    with st.sidebar:
        st.radio("Nguồn phân tích", ("live", "historical", "snapshot"), key="mode", format_func=MODE_TEXT.get,
                 captions=[MODE_CAPTION[m] for m in ("live", "historical", "snapshot")], on_change=_on_mode_change)
        st.radio("Múi giờ", TIMEZONES, key="tz", format_func=TZ_LABELS.get, horizontal=True, on_change=_change_tz)
        remote = st.session_state["mode"] == "live"
        archive = remote and runtime.get_provider("live", url=st.session_state.get("api_url_override") or None
                                                ).health().mode == "historical"
        if archive:
            st.caption("12 ngày lịch sử · 26/11–07/12/2026 UTC. Ngày đầu và cuối có dữ liệu một phần.")
            st.button("Xem giờ BTC ngày 05/12", on_click=_pilot, width="stretch", icon=":material/history:")
        options = dict(WINDOW_PRESETS)
        if archive:
            options.update({"mode": "Giờ BTC ngày 05/12", "1h": "1 giờ cuối kho", "6h": "6 giờ cuối kho",
                            "24h": "24 giờ cuối kho"})
        st.selectbox("Khoảng thời gian", list(options), key="window_preset", format_func=options.get,
                     on_change=_clear_incident, help="Mỗi truy vấn phân tích tối đa 24 giờ.")
        if st.session_state["window_preset"] == "custom":
            tz = st.session_state["tz"]
            now_local = datetime.now(timezone.utc).astimezone(zone(tz))
            if archive:
                now_local = datetime(2026, 12, 5, 11, tzinfo=timezone.utc).astimezone(zone(tz))
            st.session_state.setdefault("custom_date", now_local.date())
            st.session_state.setdefault("custom_time", dtime(now_local.hour, 0))
            st.date_input("Ngày bắt đầu", key="custom_date", format="DD/MM/YYYY", on_change=_clear_incident)
            c1, c2 = st.columns(2)
            c1.time_input("Bắt đầu", key="custom_time", step=timedelta(minutes=5), on_change=_clear_incident)
            c2.number_input("Số giờ", min_value=0.25, max_value=float(MAX_LIVE_WINDOW_H), step=0.25,
                            key="custom_hours", on_change=_clear_incident)
        if remote and not archive:
            st.button("Mở đợt kiểm thử 13/12", on_click=_use_e2e_window, width="stretch")
            st.toggle("Tự động cập nhật", key="auto_refresh")
            if st.session_state["auto_refresh"]:
                st.select_slider("Chu kỳ", REFRESH_CHOICES, key="refresh_interval",
                                 format_func=lambda s: f"{s} giây")
        st.button("Tải lại", icon=":material/refresh:", on_click=_refresh, width="stretch")
    return st.session_state["mode"], st.session_state["tz"]


def build_context(mode: str, tz: str) -> PageContext:
    provider = runtime.get_provider(mode, url=st.session_state.get("api_url_override") or None)
    anchor = st.session_state["anchor"]
    archive = mode == "live" and provider.health().mode == "historical"
    if archive:
        pilot = datetime(2026, 12, 5, 11, tzinfo=timezone.utc)
        mode_default = TimeWindow(pilot, pilot + timedelta(hours=1))
        anchor = datetime(2026, 12, 7, 8, 56, tzinfo=timezone.utc)
    elif mode == "live":
        mode_default = TimeWindow(anchor - timedelta(hours=1), anchor)
    else:
        mode_default = provider.default_window()
    custom_start = None
    if st.session_state["window_preset"] == "custom" and "custom_date" in st.session_state:
        naive = datetime.combine(st.session_state["custom_date"], st.session_state["custom_time"])
        custom_start = naive.replace(tzinfo=zone(tz))
    window, label = resolve_window(st.session_state["window_preset"], anchor, mode_default, custom_start,
                                   st.session_state.get("custom_hours"))
    if archive:
        if (window.start < datetime(2026, 11, 26, tzinfo=timezone.utc)
                or window.end > datetime(2026, 12, 8, tzinfo=timezone.utc)):
            st.info("Vui lòng chọn thời gian trong 12 ngày từ 26/11 đến hết 07/12/2026 UTC.")
            st.button("Về giờ BTC ngày 05/12", on_click=_pilot)
            st.stop()
        provider.archive_window = window
    return PageContext(mode=mode, provider=provider, settings=settings, tz=tz, window=window, window_label=label,
                       anchor=anchor, is_archive=archive)


def header(ctx: PageContext) -> None:
    from html import escape

    health = ctx.provider.health()
    data = label_badge(health.label)
    connected = "Đã kết nối" if ctx.mode == "live" else "Đã tải"
    conn = badge_html(connected, STATUS_COLORS["ok"], "✓") if health.ok else ""
    links = ""
    if os.environ.get("FINOBS_MARKET_APP"):
        links = ('<nav class="fo-nav"><a class="fo-link" href="/?view=markets" target="_self">Thị trường</a>'
                 '<a class="fo-link" href="/?view=live" target="_self">Trực tiếp ↗</a>'
                 '<a class="fo-link" href="/?view=ai" target="_self">Điều tra AI</a>'
                 '<a class="fo-link" href="/?view=c1" target="_self">C1 · C2 · C3</a></nav>')
    start = fmt_ts(ctx.window.start, ctx.tz, seconds=False)
    end = fmt_ts(ctx.window.end, ctx.tz, seconds=False)
    meta = (f'{data}{conn}<span>{start} → {end}</span>'
            f'<span>· Cập nhật lúc {fmt_ts(health.fetched_at, ctx.tz).split(" ", 1)[-1]}</span>')
    st.markdown(f'<div class="fo-header"><div class="fo-logo" aria-label="FinObs"><svg width="26" height="26" viewBox="0 0 32 32">'
                f'<path fill="#aca1ff" d="M1 8 8 1h23l-6 6H7v18l-6 6zm9 2h14l-6 6h-8zm0 9h7l-7 7z"/></svg>'
                f'<span class="fo-title">{APP_NAME[:3]}<b>{APP_NAME[3:]}</b></span>'
                f'<span class="fo-sub">{APP_SUBTITLE}</span></div>{links}<div class="fo-meta">{meta}</div></div>',
                unsafe_allow_html=True)
    if not health.ok and ctx.mode == "live":
        st.error(f"Mất kết nối với API tại {escape(redact_url(ctx.provider.base_url))}. "
                 "Hãy thử lại hoặc chọn một nguồn phân tích khác.", icon=":material/cloud_off:")
        c1, c2, _ = st.columns([1, 2, 3])
        c1.button("Thử lại", on_click=_refresh, key="hdr_retry", icon=":material/refresh:")
        c2.button("Mở bản mô phỏng", key="hdr_snapshot", on_click=lambda: (
            st.session_state.update(mode="snapshot"), _on_mode_change()))
    elif health.label == DataLabel.SYNTHETIC and ctx.mode == "live":
        st.warning("API đang trả dữ liệu mô phỏng.", icon=":material/info:")


def auto_refresh(ctx: PageContext) -> None:
    if ctx.is_archive or ctx.mode != "live" or not st.session_state.get("auto_refresh"):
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
        st.caption(f"Tải lại sau {interval} giây. Bộ nhớ đệm API có hiệu lực {settings.cache_ttl_s} giây.")


def main() -> None:
    apply_theme()
    _init_state()
    page = st.navigation(navigation.pages(), position="sidebar", expanded=True)
    mode, tz = sidebar()
    _remember_widgets()
    try:
        ctx = build_context(mode, tz)
    except Exception as exc:  # noqa: BLE001 — e.g. snapshot app failed to start: say it, do not fall back
        st.error(f"Không thể mở nguồn **{MODE_TEXT[mode]}** ({type(exc).__name__}).",
                 icon=":material/error:")
        st.stop()
    st.session_state[CTX_KEY] = ctx
    header(ctx)
    if mode == "live" and not ctx.provider.health().ok:
        st.stop()
    auto_refresh(ctx)
    page.run()


main()
