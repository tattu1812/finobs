"""Data-label badges, provenance captions and the guard every data block goes through.

``guard(result)`` renders the loading/empty/error/unavailable state and returns True only when there
is data to draw. It never swaps in other data.
"""
from __future__ import annotations

from html import escape

import streamlit as st

from streamlit_app.components.theme import LABEL_COLORS, STATUS_COLORS
from streamlit_app.services.api_client import ErrorKind
from streamlit_app.services.data_provider import LABEL_HELP, DataLabel, Result
from streamlit_app.utils.timefmt import fmt_ts

# Distinct glyph per label so the state is readable without color.
LABEL_GLYPH = {"LIVE": "●", "HISTORICAL": "◆", "SYNTHETIC": "◇", "SNAPSHOT": "◇", "SIMULATED": "△",
               "STALE": "◐", "DISCONNECTED": "✕", "UNAVAILABLE": "○"}
STATUS_GLYPH = {"ok": "✓", "warn": "!", "error": "✕", "unknown": "?", "info": "i"}


def badge_html(text: str, color: str, glyph: str = "", title: str = "") -> str:
    t = f' title="{escape(title)}"' if title else ""
    return (f'<span class="fo-badge" style="color:{color};border-color:{color}66;background:{color}14"{t}>'
            f'{escape(glyph)} {escape(text)}</span>')


def label_badge(label: DataLabel | str, suffix: str = "") -> str:
    value = label.value if isinstance(label, DataLabel) else str(label)
    help_text = LABEL_HELP.get(DataLabel(value), "") if value in DataLabel.__members__ else ""
    return badge_html(value + (f" · {suffix}" if suffix else ""), LABEL_COLORS.get(value, "#8b949e"),
                      LABEL_GLYPH.get(value, ""), help_text)


def status_badge(status: str, text: str) -> str:
    return badge_html(text, STATUS_COLORS.get(status, STATUS_COLORS["unknown"]), STATUS_GLYPH.get(status, ""))


def provenance(result: Result, tz: str = "UTC") -> None:
    parts = [label_badge(result.label, result.mode if result.mode and result.mode != "live" else ""),
             escape(result.origin)]
    if result.backend:
        parts.append(f"backend {escape(str(result.backend))}")
    parts.append(f"fetched {fmt_ts(result.fetched_at, tz)}")
    if result.latency_ms is not None:
        parts.append(f"{result.latency_ms:.0f} ms")
    if result.newest_ts:
        parts.append(f"newest record {fmt_ts(result.newest_ts, tz)}")
    st.markdown(f'<div class="fo-provenance">{" · ".join(parts)}</div>', unsafe_allow_html=True)


def guard(result: Result, what: str, tz: str = "UTC", *, empty_message: str | None = None,
          show_provenance: bool = True) -> bool:
    """Render non-data states. Returns True when ``result.data`` should be drawn."""
    if result.label == DataLabel.UNAVAILABLE:
        st.info(f"**{what} — unavailable in this mode.** {result.note or ''}", icon=":material/block:")
        return False
    if result.error is not None:
        err = result.error
        if err.kind == ErrorKind.NOT_FOUND:
            st.warning(f"**{what} — not found (HTTP 404).** {err.message}. The incident may have left the "
                       "API's lookback window; refresh the list.", icon=":material/search_off:")
        elif err.kind == ErrorKind.VALIDATION:
            st.warning(f"**{what} — request rejected (HTTP 422).** {err.message}", icon=":material/rule:")
        elif err.kind == ErrorKind.BAD_PAYLOAD:
            st.error(f"**{what} — unexpected response schema.** {err.message}. The API contract may have "
                     "changed; nothing is shown in its place.", icon=":material/data_alert:")
        else:
            st.error(f"**{what} — {result.label.value}.** {err.describe()}. No cached or demo data is shown in "
                     "its place; use Refresh or switch the data mode in the sidebar.",
                     icon=":material/cloud_off:")
        st.caption(f"Request: {result.origin}")
        return False
    if not result.data:
        if show_provenance:
            provenance(result, tz)
        st.info(empty_message or f"**{what}: no records** for the selected window and filters. An empty answer "
                "is not evidence that everything is healthy.", icon=":material/inbox:")
        return False
    if show_provenance:
        provenance(result, tz)
    if result.label == DataLabel.STALE and result.note:
        st.warning(f"**Stale data.** {result.note}", icon=":material/history:")
    if result.truncated and result.note:
        st.warning(result.note, icon=":material/content_cut:")
    return True


def unavailable_panel(title: str, reason: str, integration: str | None = None) -> None:
    """A clearly marked gap: what is missing and how it would be integrated."""
    body = f"**{title} — not provided by the backend.** {reason}"
    if integration:
        body += f"\n\nIntegration plan: {integration}"
    st.info(body, icon=":material/construction:")
