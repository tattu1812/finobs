"""System & Settings: connection, endpoint availability, cache, versions. No secrets are displayed."""
from __future__ import annotations

import platform
import subprocess
from datetime import timedelta
from functools import lru_cache

import pandas as pd
import plotly
import streamlit as st

from streamlit_app.components.status import guard, label_badge
from streamlit_app.config import REPO_ROOT, redact_url
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services import runtime
from streamlit_app.services.api_client import normalize_params
from streamlit_app.services.data_provider import LABEL_HELP, DataLabel
from streamlit_app.utils.timefmt import fmt_ts

# (path, needs window, description). Probes use limit=1 so they stay cheap.
ENDPOINTS = [
    ("/health", False, "API and metric-store ping"), ("/incidents", False, "incident list (180 min lookback)"),
    ("/sources/trust", False, "C1 trust per source"), ("/slo", False, "SLO configuration"),
    ("/metrics", True, "metric store observations"), ("/alerts", True, "alert history"),
    ("/layers/stats", True, "Bronze/Silver/Gold counts (Trino)"), ("/ohlcv", True, "Gold candles (Trino)"),
    ("/pipeline/health", False, "Prometheus gauges"), ("/pilots", False, "stored pilot reports"),
    ("/historical", False, "historical metric series"), ("/historical/scenarios", False, "historical scenarios"),
]


@lru_cache(maxsize=1)
def git_version() -> dict[str, str]:
    def run(*args):
        try:
            return subprocess.run(["git", *args], cwd=REPO_ROOT, capture_output=True, text=True, timeout=5,
                                  check=False).stdout.strip() or "—"
        except (OSError, subprocess.SubprocessError):
            return "—"
    return {"commit": run("rev-parse", "--short", "HEAD"), "branch": run("rev-parse", "--abbrev-ref", "HEAD"),
            "describe": run("describe", "--tags", "--always")}


def validate_url(url: str) -> str | None:
    url = url.strip()
    if not url:
        return None
    if not url.startswith(("http://", "https://")):
        return "Use an http:// or https:// URL."
    if "@" in url.split("//", 1)[1].split("/", 1)[0]:
        return "Credentials in the URL are not accepted."
    return None


def probe(ctx: PageContext) -> pd.DataFrame:
    fetcher = getattr(ctx.provider, "fetcher", None) or getattr(getattr(ctx.provider, "reports_api", None),
                                                                 "fetcher", None)
    rows = []
    window = {"start": ctx.window.start, "end": min(ctx.window.end, ctx.window.start + timedelta(hours=24))}
    for path, windowed, what in ENDPOINTS:
        if fetcher is None:
            rows.append({"endpoint": path, "purpose": what, "http": None, "result": "not probed", "latency_ms": None,
                         "mode": None, "detail": "no API client in this mode"})
            continue
        params = {"limit": 1} if path not in ("/health", "/incidents", "/sources/trust", "/slo") else {}
        if windowed:
            params.update(window)
        resp = fetcher.get(path, normalize_params(params))
        data = resp.data if isinstance(resp.data, dict) else {}
        rows.append({"endpoint": path, "purpose": what, "http": resp.status,
                     "result": "available" if resp.ok else resp.error.kind.value,
                     "latency_ms": resp.latency_ms, "mode": data.get("mode") or "(not in payload)",
                     "detail": (resp.error.message[:90] if resp.error else
                                f"backend {data.get('backend')}" if data.get("backend") else "")})
    return pd.DataFrame(rows)


def render(ctx: PageContext) -> None:
    st.markdown("## System & Settings")
    s = ctx.settings
    health = ctx.provider.health()
    left, right = st.columns([1, 1], gap="medium")
    with left:
        st.markdown("### Connection")
        if guard(health, "API health", ctx.tz):
            st.write({"status": health.data.status, "mode (from /health)": health.data.mode,
                      "backend": health.data.backend, "latency_ms": health.latency_ms,
                      "last successful refresh": fmt_ts(health.fetched_at, ctx.tz)})
        st.markdown("### Settings (environment, no secrets)")
        st.dataframe(pd.DataFrame([
            {"setting": "Data mode", "value": ctx.mode, "env": "FINOBS_DASHBOARD_MODE"},
            {"setting": "Live API URL", "value": redact_url(st.session_state.get("api_url_override") or s.live_url),
             "env": "session override" if st.session_state.get("api_url_override") else "FINOBS_API_URL"},
            {"setting": "HTTP timeout", "value": f"{s.timeout_s:g} s", "env": "FINOBS_HTTP_TIMEOUT_S"},
            {"setting": "GET retries (transient errors only)", "value": str(s.retries), "env": "FINOBS_HTTP_RETRIES"},
            {"setting": "Cache TTL", "value": f"{s.cache_ttl_s} s", "env": "FINOBS_CACHE_TTL_S"},
            {"setting": "Stale after", "value": f"{s.stale_after_s} s", "env": "FINOBS_STALE_AFTER_S"},
            {"setting": "Max rows per query", "value": str(s.max_rows), "env": "FINOBS_MAX_ROWS"},
            {"setting": "Timezone (display)", "value": ctx.tz, "env": "FINOBS_DASHBOARD_TZ"},
            {"setting": "Evidence directory", "value": str(s.evidence_dir.relative_to(REPO_ROOT))
             if s.evidence_dir.is_relative_to(REPO_ROOT) else str(s.evidence_dir), "env": "FINOBS_EVIDENCE_DIR"},
            {"setting": "Time window", "value": f"{ctx.window_label}: {fmt_ts(ctx.window.start, ctx.tz)} → "
                                                f"{fmt_ts(ctx.window.end, ctx.tz)}", "env": "sidebar"},
        ]), hide_index=True)
        with st.form("api_url_form", border=False):
            url = st.text_input("API URL for this session", value=st.session_state.get("api_url_override") or "",
                                placeholder=redact_url(s.live_url),
                                help="Overrides FINOBS_API_URL for live/historical modes in this browser session. "
                                     "http(s) only; credentials in the URL are rejected.")
            if st.form_submit_button("Apply URL"):
                error = validate_url(url)
                if error:
                    st.error(error)
                else:
                    st.session_state["api_url_override"] = url.strip().rstrip("/") or None
                    st.session_state["selected_incident"] = None
                    st.rerun()
        c1, c2 = st.columns(2)
        if c1.button("Clear API cache", icon=":material/delete_sweep:"):
            runtime.clear_cache()
            st.success("Cached API answers cleared.")
        auto = st.session_state.get("auto_refresh")
        c2.caption(f"Auto-refresh: {'every ' + str(st.session_state.get('refresh_interval')) + ' s' if auto else 'off'}")
    with right:
        st.markdown("### Version")
        v = git_version()
        st.dataframe(pd.DataFrame([
            {"item": "Git commit", "value": v["commit"]}, {"item": "Branch", "value": v["branch"]},
            {"item": "Describe", "value": v["describe"]}, {"item": "Streamlit", "value": st.__version__},
            {"item": "Plotly", "value": plotly.__version__}, {"item": "pandas", "value": pd.__version__},
            {"item": "Python", "value": platform.python_version()},
        ]), hide_index=True)
        st.markdown("### Data labels")
        st.markdown("\n".join(f"- {label_badge(label)} {LABEL_HELP[label]}" for label in DataLabel),
                    unsafe_allow_html=True)
    st.markdown("### Endpoint availability")
    st.caption("GET with limit=1 (cached for the TTL). Windowed endpoints use the sidebar window. 503 = a backend "
               "such as Trino, PostgreSQL or Prometheus is down, or live mode is required.")
    frame = probe(ctx)
    st.dataframe(frame, hide_index=True, height=38 + 35 * len(frame),
                 column_config={"latency_ms": st.column_config.NumberColumn("latency (ms)", format="%.0f")})


if __name__ == "__main__":
    render(get_ctx())
