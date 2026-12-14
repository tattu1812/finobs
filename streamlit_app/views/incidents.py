"""Incident Explorer: /incidents + /incidents/{id}; alert history from /alerts."""
from __future__ import annotations

import math

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app import navigation
from streamlit_app.components.charts import show, styled
from streamlit_app.components.data import load_incidents
from streamlit_app.components.status import badge_html, guard, label_badge, provenance
from streamlit_app.components.theme import SEVERITY_ORDER, severity_color
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils import transform as tf
from streamlit_app.utils.timefmt import fmt_ts, to_tz

SORTS = {"Newest first": ("detected_at", False), "Oldest first": ("detected_at", True),
         "Most alerts": ("alerts", False), "Top RCA score": ("top_score", False)}
PAGE_SIZES = [10, 25, 50]


def _filter_incidents(ctx: PageContext, frame: pd.DataFrame, bundle) -> pd.DataFrame:
    c1, c2, c3, c4 = st.columns([2.2, 1.6, 1.4, 1.2])
    query = c1.text_input("Search", key="inc_search", placeholder="id, detector, source, symbol, metric…")
    detectors = sorted({d for s in bundle.listing.data for d in tf.split_detectors(s.detector)})
    chosen = c2.multiselect("Detector", detectors, key="inc_detectors")
    sources = sorted({s for s in frame["first_source"].dropna().unique()})
    src = c3.multiselect("Source (first alert)", sources, key="inc_sources",
                         help="The API exposes the first alert's source per incident; other sources of a grouped "
                              "incident are visible in the detail.")
    sort = c4.selectbox("Sort", list(SORTS), key="inc_sort")
    in_window = st.checkbox("Only incidents starting inside the sidebar time window", key="inc_in_window",
                            help="Incidents come from the API lookback (live: 180 min), independent of the window.")
    out = frame
    if query:
        q = query.lower()
        hay = out.astype(str).apply(lambda r: " ".join(r).lower(), axis=1)
        out = out[hay.str.contains(q, regex=False)]
    if chosen:
        out = out[out["detectors"].apply(lambda d: any(x in d.split(", ") for x in chosen))]
    if src:
        out = out[out["first_source"].isin(src)]
    if in_window and not out.empty:
        start, end = to_tz(ctx.window.start, ctx.tz), to_tz(ctx.window.end, ctx.tz)
        out = out[(out["detected_at"] >= start) & (out["detected_at"] < end)]
    column, ascending = SORTS[sort]
    return out.sort_values(column, ascending=ascending, na_position="last", ignore_index=True)


def incident_list(ctx: PageContext, bundle) -> str | None:
    frame = tf.incidents_frame(bundle.listing.data, bundle.details, ctx.tz)
    filtered = _filter_incidents(ctx, frame, bundle)
    size = st.session_state.get("inc_page_size", 10)
    pages = max(1, math.ceil(len(filtered) / size))
    page = min(st.session_state.get("inc_page", 1), pages)
    st.session_state["inc_page"] = page  # set before the widget exists: keeps it within range
    chunk = filtered.iloc[(page - 1) * size: page * size].reset_index(drop=True)
    st.caption(f"{len(filtered)} of {len(frame)} incidents · page {page}/{pages}")
    event = st.dataframe(
        chunk, hide_index=True, on_select="rerun", selection_mode="single-row", key=f"inc_table_{page}",
        height=min(38 + 35 * max(len(chunk), 1), 420),
        column_config={
            "detected_at": st.column_config.DatetimeColumn("detected", format="YYYY-MM-DD HH:mm:ss"),
            "first_severity": st.column_config.TextColumn("first alert severity",
                                                          help="Severity of the incident's first alert. The API "
                                                               "has no incident-level severity."),
            "top_score": st.column_config.NumberColumn("top score", format="%.4f",
                                                       help="Hybrid rank-fusion score (Σ 1/(60+rank)); not a probability."),
        })
    c1, c2, _ = st.columns([1, 1, 3])
    c1.selectbox("Rows per page", PAGE_SIZES, key="inc_page_size")
    c2.number_input("Page", min_value=1, max_value=pages, key="inc_page")
    rows = event.selection.rows if event and event.selection else []
    if rows:
        st.session_state["selected_incident"] = chunk.iloc[rows[0]]["id"]
    return st.session_state.get("selected_incident")


def kv_table(data: dict) -> pd.DataFrame:
    return pd.DataFrame([{"field": k, "value": "—" if v is None else str(v)} for k, v in data.items()])


def incident_detail(ctx: PageContext, incident_id: str, known_ids: set[str]) -> None:
    p = ctx.provider
    k = st.session_state.get("rca_k", 5)
    result = p.incident(incident_id, k)
    st.markdown(f"### Incident `{incident_id}`")
    if incident_id not in known_ids and result.ok:
        st.caption("Not in the current list (filters or lookback), but the API still knows it.")
    if not guard(result, f"Incident {incident_id}", ctx.tz):
        if st.button("Clear selection", key="inc_clear"):
            st.session_state["selected_incident"] = None
            st.rerun()
        return
    inc = result.data
    ev = inc.alert_evidence or {}
    first = ev.get("first_alert") if isinstance(ev.get("first_alert"), dict) else None
    chips = " ".join(badge_html(d, "#5794f2") for d in tf.split_detectors(inc.detector))
    sev = first.get("severity") if first else None
    sev_chip = badge_html(f"first alert: {sev}", severity_color(sev), "▲") if sev else ""
    st.markdown(f"{chips} {sev_chip} {label_badge(result.label)}", unsafe_allow_html=True)
    c = st.columns(4)
    stamp = fmt_ts(inc.detected_at, ctx.tz)
    day, _, clock = stamp.partition(" ")
    c[0].metric(f"Detected {day}" if clock else "Detected", clock or stamp,
                help=f"Group start (first alert's detected_at): {stamp}")
    c[1].metric("Alerts in group", ev.get("alert_count", "—"))
    c[2].metric("Lineage source", ev.get("lineage_source") or "—",
                help="static = topology from live_rca.STATIC_JOBS; marquez = OpenLineage graph.")
    c[3].metric("Candidates (k ≤ %d)" % k, len(inc.candidates))
    reasons = ev.get("grouping_reasons") or []
    if reasons:
        st.markdown("**Grouping reasons** " + " ".join(badge_html(r, "#8b949e") for r in reasons),
                    unsafe_allow_html=True)
    left, right = st.columns([1, 1], gap="medium")
    with left:
        st.markdown("**First alert** (evidence of detection)")
        if first:
            st.dataframe(kv_table(first), hide_index=True, height=min(38 + 35 * len(first), 460))
        else:
            st.caption("The API returned no first_alert for this incident (snapshot evidence has another shape).")
    with right:
        st.markdown("**Detector evidence**")
        detail = ev.get("evidence") if first else ev
        st.json(detail or {}, expanded=2)
    st.markdown("**Linked RCA candidates**")
    if inc.candidates:
        cf = tf.candidates_frame(inc.candidates)
        st.dataframe(cf.drop(columns=["node"]), hide_index=True, height=min(38 + 35 * len(cf), 300),
                     column_config={"score": st.column_config.NumberColumn("score", format="%.6f",
                                                                           help="Ranking score; not a probability.")})
    else:
        st.caption("No candidate returned.")
    ctx_ev = getattr(inc, "evidence_context", None)
    if ctx_ev:
        with st.expander("Additional context from the evidence file (not exposed by the live API)"):
            st.markdown(f"{label_badge(DataLabel.HISTORICAL)} group severity: **{ctx_ev.get('severity')}** · "
                        f"ended {fmt_ts(ctx_ev.get('ended_at'), ctx.tz)}", unsafe_allow_html=True)
            st.write({"sources": ctx_ev.get("sources"), "symbols": ctx_ev.get("symbols"),
                      "affected_assets": ctx_ev.get("affected_assets"),
                      "impacted_downstream": ctx_ev.get("impacted_downstream")})
    with st.expander("Raw JSON response"):
        st.json(inc.model_dump(), expanded=False)
    if st.button("Analyze root cause", icon=":material/troubleshoot:", type="primary", key="inc_to_rca"):
        navigation.go("root_cause")


def alert_history(ctx: PageContext) -> None:
    p = ctx.provider
    st.caption(f"Alerts with anomaly time `ts` in the sidebar window ({fmt_ts(ctx.window.start, ctx.tz)} → "
               f"{fmt_ts(ctx.window.end, ctx.tz)}). `detected_at` is the runner's mark, not processing latency.")
    c1, c2, c3, c4, c5 = st.columns(5)
    severity = c1.selectbox("Severity", [None, *SEVERITY_ORDER], key="al_sev", format_func=lambda v: v or "any")
    status = c2.selectbox("Status", [None, "open", "resolved"], key="al_status", format_func=lambda v: v or "any")
    detector = c3.selectbox("Detector", [None, "rule_threshold", "zscore_single", "historical_bounds",
                                         "cross_source_c1"], key="al_det", format_func=lambda v: v or "any")
    source = c4.text_input("Source", key="al_src", placeholder="binance").strip().lower() or None
    symbol = c5.text_input("Symbol (exact)", key="al_sym", placeholder="BTC-USDT").strip() or None
    result = p.alerts(ctx.window, detector=detector, source=source, symbol=symbol, severity=severity, status=status)
    if not guard(result, "Alert history", ctx.tz):
        return
    frame = tf.alerts_frame(result.data, ctx.tz)
    counts = frame.groupby(["detector", "severity"]).size().reset_index(name="alerts")
    fig = go.Figure()
    for sev in SEVERITY_ORDER:
        part = counts[counts["severity"] == sev]
        if not part.empty:
            fig.add_bar(x=part["detector"], y=part["alerts"], name=sev, marker_color=severity_color(sev))
    styled(fig, 220, barmode="stack", yaxis_title="alerts", margin=dict(l=48, r=16, t=28, b=60))
    show(fig, key="al_by_detector")
    st.dataframe(frame, hide_index=True, height=360,
                 column_config={"ts": st.column_config.DatetimeColumn("anomaly ts", format="YYYY-MM-DD HH:mm:ss"),
                                "observed": st.column_config.NumberColumn(format="%.4g"),
                                "baseline": st.column_config.NumberColumn(format="%.4g"),
                                "score": st.column_config.NumberColumn(format="%.4g",
                                                                       help="Detector-specific score.")})
    st.download_button("Export CSV", frame.to_csv(index=False).encode("utf-8"), "finobs-alerts.csv", "text/csv",
                       key="al_export")


def render(ctx: PageContext) -> None:
    st.markdown("## Incident Explorer")
    st.caption("Incidents are alert groups built by the backend (incident_grouper, 600 s window). Severity, status "
               "and sources are shown only where the API provides them.")
    tab_inc, tab_alerts = st.tabs(["Incidents", "Alert history"])
    with tab_inc:
        bundle = load_incidents(ctx.provider, k=5)
        if guard(bundle.listing, "Incidents", ctx.tz, show_provenance=False,
                 empty_message="No incident in the API lookback (live default 180 min). Not evidence of health; "
                               "see the Alert history tab for older alerts."):
            provenance(bundle.listing, ctx.tz)
            selected = incident_list(ctx, bundle)
            for iid, failed in list(bundle.detail_errors.items())[:3]:
                st.warning(f"Detail of {iid} could not be loaded: "
                           f"{failed.error.describe() if failed.error else failed.note}")
            st.divider()
            ids = {s.id for s in bundle.listing.data}
            if selected:
                incident_detail(ctx, selected, ids)
            else:
                st.info("Select an incident in the table to see its evidence and RCA candidates.",
                        icon=":material/touch_app:")
        elif st.session_state.get("selected_incident"):
            st.divider()
            incident_detail(ctx, st.session_state["selected_incident"], set())
    with tab_alerts:
        alert_history(ctx)


if __name__ == "__main__":
    render(get_ctx())
