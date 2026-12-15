"""FinObs four-source workspace, mounted by the historical Streamlit launcher."""
import json
import os
import runpy
import urllib.error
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
    result = checker["check"]()
    try:
        feed = read("demo/live")
        ready = feed["state"] == "running"
        sources = (feed.get("publication") or {}).get("sources", {})
        receiving = sum(s["status"] == "live" for s in sources.values())
        closed = sum(s["status"] == "closed" for s in sources.values())
        note = (f"{receiving}/4 nguồn có giao dịch mới · {closed} ngoài phiên" if ready
                else "Phiên thu chưa hoạt động hoặc đã kết thúc")
    except (OSError, KeyError, TypeError, ValueError):
        ready, note = False, "Chưa kết nối được API thị trường"
    result["items"].append(dict(name="Bộ thu trực tiếp", url=API + "/demo/live", ok=ready, note=note))
    st.session_state["checked_services"] = result


EVIDENCE = HERE.parents[1] / "docs/integration/real-data/evidence"
STUDIES = ("c1", "c2", "c3")


def _report_matches(study, report, snapshot):
    """Keep invalid, incomplete or unrelated artifacts out of the dashboard."""
    if not snapshot or not isinstance(report, dict) or report.get("snapshot_id") != snapshot:
        return False
    if study == "c1":
        controlled = report["controlled"]
        return (0 < len(report["by_day"]) == report["days"]
                and sum(row["alerts"] for row in report["by_day"]) == report["alerts"]
                and sum(report["by_symbol"].values()) == report["alerts"]
                and isinstance(report["aligned"]["market_timestamps"], list)
                and all(isinstance(controlled[k], dict) for k in ("baseline", "c1")))
    if study == "c2":
        days, totals = report["days"], report["totals"]
        return (report["symbol"] == "BTCUSDT" and 0 < len(days) == report["verified_days"]
                and all([h["hour_utc"] for h in day["hourly_volume"]] == list(range(24)) for day in days)
                and all(sum(row[k] for row in days) == totals[k]
                        for k in ("stream_count", "official_count", "matched", "missing", "mismatch", "extra")))
    methods = {"heuristic", "baro", "rcd", "hybrid", "agent"}
    return (report["scope"] == "real_capture_injected"
            and 0 < len(report["cases"]) == report["n_scenarios"]
            and {row["method"] for row in report["rows"]} == methods
            and all({row["method"] for row in case["rows"]} == methods for case in report["cases"]))


def research_reports(snapshot):
    """Read only pinned, aggregate reports. A missing study cannot block other tabs."""
    reports = {}
    for key in STUDIES:
        try:
            report = json.loads((EVIDENCE / f"real-{key}.json").read_bytes())
            if _report_matches(key, report, snapshot):
                reports[key] = report
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            continue
    return reports


def ai_catalog():
    """Keep market data available even if the RCA extension is unavailable."""
    try:
        with urllib.request.urlopen(f"{API}/demo/ai", timeout=5) as response:
            catalog = json.load(response)
        if isinstance(catalog, dict) and isinstance(catalog.get("cases"), list):
            return catalog
    except (OSError, ValueError):
        pass
    return {"cases": [], "llm_ready": False}


def investigate():
    """Only an explicit frontend button click can trigger an investigation."""
    choice = st.session_state.get(KEY, {}).get("investigate")
    if not isinstance(choice, dict):
        return
    case_id, mode = choice.get("case_id"), choice.get("mode")
    catalog = ai_catalog()
    case = next((c for c in catalog["cases"] if c["id"] == case_id), None)
    if case is None:
        st.session_state["ai_result"] = dict(case_id=case_id, status="unavailable", mode=mode)
        return
    allowed = ("replay",) if case["kind"] == "synthetic" else ("local", "llm")
    if mode not in allowed or (mode == "llm" and catalog.get("llm_ready") is not True):
        st.session_state["ai_result"] = dict(case_id=case_id, status="unavailable", mode=mode)
        return
    payload = json.dumps({"case_id": case_id, "mode": mode}).encode("utf-8")
    request = urllib.request.Request(f"{API}/demo/ai/investigate", data=payload,
                                     headers={"Content-Type": "application/json", "X-FinObs-Demo": "1"})
    try:
        with urllib.request.urlopen(request, timeout=230) as response:
            result = json.load(response)
        if not isinstance(result, dict) or result.get("case_id") != case_id or result.get("mode") != mode:
            raise ValueError("Unexpected response")
    except urllib.error.HTTPError as exc:
        status = {429: "rate_limited", 409: "busy", 503: "unavailable"}.get(exc.code, "provider_error")
        result = dict(case_id=case_id, mode=mode, status=status)
        wait = (exc.headers or {}).get("Retry-After", "")
        if wait.isdigit():
            result["retry_after_s"] = int(wait)
    except (TimeoutError, OSError, ValueError) as exc:
        status = "timeout" if isinstance(exc, TimeoutError) else "unavailable"
        result = dict(case_id=case_id, mode=mode, status=status)
    st.session_state["ai_result"] = result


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
    study = st.query_params.get("view")
    view = component((HERE / "market.css").read_text(encoding="utf-8") + "\n" +
                     (HERE / "research.css").read_text(encoding="utf-8") + "\n" +
                     (HERE / "live.css").read_text(encoding="utf-8"),
                     (HERE / "market.js").read_text(encoding="utf-8") + "\n" +
                     (HERE / "investigation.js").read_text(encoding="utf-8") + "\n" +
                     (HERE / "research.js").read_text(encoding="utf-8") + "\n" +
                     (HERE / "live.js").read_text(encoding="utf-8"))
    view(key=KEY, data=dict(overview=overview, candles=candles, api=API,
                            totals=summary["totals"], snapshot=summary["snapshot_id"], pilot=pilot,
                            ai=ai_catalog(), ai_result=st.session_state.get("ai_result"),
                            open_live=study == "live", open_ai=study == "ai", open_study=study if study in STUDIES else None,
                            research=research_reports(summary["snapshot_id"]),
                            health=st.session_state.get("checked_services"), revision=st.session_state.get("revision", 0)),
         on_choice_change=lambda: None, on_refresh_change=refresh, on_check_change=check_services,
         on_investigate_change=investigate)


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
