"""FinObs four-source workspace, mounted by the historical Streamlit launcher."""
import json
import os
import runpy
import urllib.parse
import urllib.request
from pathlib import Path

import streamlit as st

HERE = Path(__file__).resolve().parent
API = os.environ["FINOBS_API_URL"].rstrip("/")
KEY = "market_view"
SOURCE_NAMES = ("binance", "coinbase", "kraken", "vnstock")
DEFAULT = ("BTCUSDT", "BTC-USD", "BTC/USD", "FPT")


def read(path):
    with urllib.request.urlopen(f"{API}/{path}", timeout=35) as response:
        return json.load(response)


@st.cache_data(ttl=90, show_spinner=False, max_entries=48)
def fetch(api, path):
    if api != API:
        raise ValueError("Unexpected service")
    return read(path)


@st.cache_resource
def component(css, js):
    return st.components.v2.component(
        "finobs.market",
        html='<div id="market"></div>',
        css=css,
        js=js,
    )


def refresh():
    fetch.clear()
    st.session_state['revision'] = st.session_state.get('revision', 0) + 1


def check_services():
    checker = runpy.run_path(str(HERE / "services.py"))
    st.session_state["checked_services"] = checker["check"]()


def render():
    st.markdown("""<style>
    [data-testid="stHeader"],[data-testid="stToolbar"],#MainMenu,footer{display:none!important}
    [data-testid="stAppViewContainer"],.stApp{background:#0a0e16}
    .stMainBlockContainer,.block-container{max-width:none!important;padding:0!important}
    .stMainBlockContainer [data-testid="stVerticalBlock"]{gap:0!important}
    [data-testid="stElementContainer"]:has(.stSpinner){padding:1rem 3%}
    </style>""", unsafe_allow_html=True)
    choice = st.session_state.get(KEY, {}).get("choice") or {}
    src = choice.get("source", SOURCE_NAMES[0])
    if src not in SOURCE_NAMES:
        src = SOURCE_NAMES[0]
    try:
        with st.spinner("Đang tải dữ liệu thị trường…"):
            overview = fetch(API, "demo/overview")
            summary = fetch(API, "history/summary")
            symbols = [r["symbol"] for r in overview["items"] if r["source"] == src]
            symbol = choice.get("symbol")
            if symbol not in symbols:
                symbol = DEFAULT[SOURCE_NAMES.index(src)]
            params = dict(source=src, symbol=symbol, limit=360)
            pilot = bool(choice.get("pilot")) and src in SOURCE_NAMES[:2] and symbol.startswith("BTC")
            if pilot:
                params.update(start="2026-12-05T11:00:00Z", end="2026-12-05T12:00:00Z")
            candles = fetch(API, "demo/candles?" + urllib.parse.urlencode(params))
            if not candles["items"] or not symbols:
                raise ValueError("No recorded trades")
    except (OSError, ValueError, KeyError):
        st.error("Không tải được dữ liệu đã ghi nhận. Kiểm tra kết nối API hoặc thử lại.")
        if st.button("Tải lại dữ liệu"):
            refresh()
            st.session_state.pop(KEY, None)
            st.rerun()
        st.link_button("Mở bản dự phòng", "http://127.0.0.1:8501/market_data")
        return
    view = component((HERE / "market.css").read_text(encoding="utf-8"),
                     (HERE / "market.js").read_text(encoding="utf-8"))
    view(key=KEY, data=dict(overview=overview, candles=candles, api=API,
                            totals=summary["totals"], snapshot=summary["snapshot_id"], pilot=pilot,
                            health=st.session_state.get("checked_services"), revision=st.session_state.get("revision", 0)),
         on_choice_change=lambda: None, on_refresh_change=refresh, on_check_change=check_services)


def main():
    st.set_page_config(page_title="FinObs · Thị trường", layout="wide",
                       page_icon=":material/candlestick_chart:", initial_sidebar_state="collapsed")
    pages = [
        st.Page(render, title="FinObs", default=True),
        st.Page(render, title="Thị trường", url_path="market_data"),
    ]
    st.navigation(pages, position="hidden").run()


if __name__ == "__main__":
    main()
