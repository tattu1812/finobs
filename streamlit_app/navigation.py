"""Page registry. Pages are files under ``views/`` (paths relative to ``app.py``)."""
from __future__ import annotations

import streamlit as st

PAGES = {
    "overview": ("views/overview.py", "Tổng quan", ":material/dashboard:"),
    "pipeline": ("views/pipeline.py", "Luồng dữ liệu", ":material/account_tree:"),
    "data_quality": ("views/data_quality.py", "Chất lượng dữ liệu", ":material/fact_check:"),
    "incidents": ("views/incidents.py", "Tra cứu sự cố", ":material/notifications_active:"),
    "root_cause": ("views/root_cause.py", "Phân tích nguyên nhân", ":material/troubleshoot:"),
    "source_trust": ("views/source_trust.py", "Độ tin cậy của nguồn", ":material/verified_user:"),
    "market_data": ("views/market_data.py", "Giá thị trường", ":material/candlestick_chart:"),
    "slo": ("views/slo.py", "Mục tiêu dịch vụ", ":material/speed:"),
    "experiments": ("views/experiments.py", "Thực nghiệm", ":material/science:"),
    "system_health": ("views/system_health.py", "Trạng thái hệ thống", ":material/settings:"),
}
SECTIONS = {
    "Giám sát": ["overview", "pipeline", "data_quality"],
    "Điều tra": ["incidents", "root_cause", "source_trust", "market_data"],
    "Độ tin cậy": ["slo", "experiments"],
    "Hệ thống": ["system_health"],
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
