"""Per-session page context: provider for the chosen mode, display timezone and the fixed time window.

``app.py`` builds the context once per rerun and stores it in ``st.session_state``; pages read it with
:func:`get_ctx`. Session state survives page switches, so filters and the selected incident persist.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import streamlit as st

from streamlit_app.config import Settings
from streamlit_app.services.data_provider import TimeWindow

CTX_KEY = "_finobs_ctx"
WINDOW_PRESETS = {"mode": "Mặc định", "1h": "1 giờ qua", "6h": "6 giờ qua", "24h": "24 giờ qua",
                  "custom": "Tùy chọn"}
PRESET_HOURS = {"1h": 1, "6h": 6, "24h": 24}
MAX_LIVE_WINDOW_H = 24  # contract: live PostgreSQL/Trino windows are limited to 24 h


@dataclass
class PageContext:
    mode: str
    provider: object
    settings: Settings
    tz: str
    window: TimeWindow
    window_label: str
    anchor: datetime
    is_archive: bool = False


def get_ctx() -> PageContext:
    ctx = st.session_state.get(CTX_KEY)
    if ctx is None:
        raise RuntimeError("Page opened without app context; start the dashboard with app.py")
    return ctx


def floor_minute(dt: datetime) -> datetime:
    return dt.replace(second=0, microsecond=0)


def anchor_now() -> datetime:
    """End of the current minute: a fixed anchor keeps paging stable until the user refreshes."""
    return floor_minute(datetime.now(timezone.utc)) + timedelta(minutes=1)


def resolve_window(preset: str, anchor: datetime, mode_default: TimeWindow, custom_start: datetime | None,
                   custom_hours: float | None) -> tuple[TimeWindow, str]:
    if preset in PRESET_HOURS:
        hours = PRESET_HOURS[preset]
        return TimeWindow(anchor - timedelta(hours=hours), anchor), WINDOW_PRESETS[preset]
    if preset == "custom" and custom_start is not None and custom_hours:
        hours = max(1 / 60, min(float(custom_hours), MAX_LIVE_WINDOW_H))
        start = custom_start.astimezone(timezone.utc)
        return TimeWindow(start, start + timedelta(hours=hours)), WINDOW_PRESETS["custom"]
    return mode_default, WINDOW_PRESETS["mode"]
