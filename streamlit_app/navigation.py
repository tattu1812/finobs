"""Page registry. Pages are files under ``views/`` (paths relative to ``app.py``)."""
from __future__ import annotations

import streamlit as st

PAGES = {
    "overview": ("views/overview.py", "Overview", ":material/dashboard:"),
    "pipeline": ("views/pipeline.py", "Pipeline", ":material/account_tree:"),
    "data_quality": ("views/data_quality.py", "Data Quality", ":material/fact_check:"),
    "incidents": ("views/incidents.py", "Incident Explorer", ":material/notifications_active:"),
    "root_cause": ("views/root_cause.py", "Root Cause Analysis", ":material/troubleshoot:"),
    "source_trust": ("views/source_trust.py", "Source Trust", ":material/verified_user:"),
    "market_data": ("views/market_data.py", "Market Data", ":material/candlestick_chart:"),
    "slo": ("views/slo.py", "SLO & Reliability", ":material/speed:"),
    "experiments": ("views/experiments.py", "Experiments & Validation", ":material/science:"),
    "system_health": ("views/system_health.py", "System & Settings", ":material/settings:"),
}
SECTIONS = {
    "Monitor": ["overview", "pipeline", "data_quality"],
    "Investigate": ["incidents", "root_cause", "source_trust", "market_data"],
    "Reliability": ["slo", "experiments"],
    "System": ["system_health"],
}


def pages() -> dict[str, list]:
    out = {}
    for section, keys in SECTIONS.items():
        out[section] = [st.Page(PAGES[k][0], title=PAGES[k][1], icon=PAGES[k][2], url_path=k,
                                default=(k == "overview")) for k in keys]
    return out


def go(key: str) -> None:
    """Switch page (keeps session state: selected incident, filters)."""
    st.switch_page(PAGES[key][0])
