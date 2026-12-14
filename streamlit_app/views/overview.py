"""Overview: is the pipeline working, what is failing, where to look next."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app import navigation
from streamlit_app.components.cards import Kpi, fmt_num, kpi_row
from streamlit_app.components.charts import show, styled
from streamlit_app.components.data import load_incidents
from streamlit_app.components.pipeline_model import NODES, STATE_STYLE, measure
from streamlit_app.components.status import badge_html, guard, provenance
from streamlit_app.components.theme import SEVERITY_ORDER, severity_color, source_color
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services.data_provider import DataLabel, Result
from streamlit_app.utils import transform as tf
from streamlit_app.utils.timefmt import humanize_seconds, to_tz

QUALITY_METRICS = {"contract_violation_count_1m": "contract", "trade_id_gap_missing_1m": "gaps",
                   "trade_id_duplicate_count_1m": "duplicates", "trade_id_out_of_order_count_1m": "ordering"}
STRIP = ["producer", "bronze_job", "silver_job", "trino", "metric_store", "detector", "rca", "api"]


def _na(result: Result, label: str, help_text: str) -> Kpi:
    if result.label == DataLabel.UNAVAILABLE:
        return Kpi(label, "n/a", context=result.note or "Not provided in this mode.", status="unknown",
                   status_text="N/A", help=help_text)
    return Kpi(label, "—", context=result.error.describe() if result.error else "No answer",
               status="error", status_text=result.label.value, help=help_text)


def kpis(ctx: PageContext, health, bundle, trust, alerts, gauges, layers, fresh, slo) -> list[Kpi]:
    out = []
    # 1. System status: API reachability + Prometheus scrape targets (never inferred from "no incidents").
    if not health.ok:
        out.append(_na(health, "System status", "API /health and Prometheus up targets."))
    else:
        targets = tf.scrape_targets(gauges.data or []) if gauges.ok else []
        if targets:
            down = [t for t in targets if t["up"] is False]
            out.append(Kpi("System status", f"{len(targets) - len(down)}/{len(targets)}", "targets up",
                           context="Down: " + ", ".join(t["job"] for t in down) if down else "All scrape targets up",
                           status="warn" if down else "ok", status_text="DEGRADED" if down else "UP",
                           help="Prometheus `up` per scrape job via GET /pipeline/health (1 = scrape ok)."))
        else:
            out.append(Kpi("System status", health.data.status.upper(), context=(health.data.backend or "")[:60],
                           data_label=health.label.value,
                           help="API /health. Process-level state needs /pipeline/health (live mode)."))
    # 2. Incidents
    if bundle.listing.ok:
        scope = {"live": "API lookback (default 180 min)", "historical": "E2E-2 RCA window",
                 "snapshot": "synthetic replay"}[ctx.mode]
        out.append(Kpi("Incidents", fmt_num(len(bundle.listing.data)), context=scope,
                       data_label=bundle.listing.label.value,
                       help="Alert groups from GET /incidents. Zero incidents does not mean healthy."))
    else:
        out.append(_na(bundle.listing, "Incidents", "GET /incidents"))
    # 3. Active alerts
    if alerts.ok:
        rows = alerts.data or []
        if ctx.mode == "historical":
            out.append(Kpi("Alerts in window", fmt_num(len(rows)), context="status not recorded in evidence",
                           data_label=alerts.label.value, help="Alerts of the E2E-2 evidence in the window."))
        else:
            open_n = sum(1 for a in rows if a.status == "open")
            prefix = "≥" if alerts.truncated else ""
            out.append(Kpi("Open alerts", prefix + fmt_num(open_n), context=f"{fmt_num(len(rows))} alerts in window",
                           status="warn" if open_n else None, status_text="OPEN" if open_n else "",
                           data_label=alerts.label.value,
                           help="GET /alerts in the selected window; status open = not resolved by the runner."))
    else:
        out.append(_na(alerts, "Open alerts", "GET /alerts?status=open"))
    # 4. Source trust
    if trust.ok and trust.data:
        worst = min(trust.data, key=lambda t: t.trust_score)
        out.append(Kpi("Lowest source trust", f"{worst.trust_score:.2f}", f"/ 1 · {worst.source}",
                       context=" · ".join(f"{t.source} {t.trust_score:.2f}" for t in trust.data),
                       data_label=trust.label.value,
                       help="C1 source_trust_score of the latest scored C1 alert per source (0–1)."))
    elif trust.ok:
        out.append(Kpi("Source trust", "No C1 score", context="No scored C1 alert in the API lookback",
                       status="unknown", status_text="NO DATA",
                       help="Missing trust is not 0: the API only reports trust from C1 alert evidence."))
    else:
        out.append(_na(trust, "Source trust", "GET /sources/trust"))
    # 5. Freshness: worst latest last_live_trade_age_seconds in the window
    if fresh.ok:
        latest = tf.latest_per_series(tf.metrics_frame(fresh.data or [], ctx.tz))
        measured = latest[latest["status"] == "ok"] if not latest.empty else latest
        if not measured.empty:
            worst = measured.loc[measured["value"].idxmax()]
            out.append(Kpi("Data freshness (worst)", humanize_seconds(worst["value"]), context=worst["series"],
                           status="warn" if worst["value"] > 180 else "ok",
                           status_text="> RULE 180 s" if worst["value"] > 180 else "WITHIN RULE",
                           help="Latest last_live_trade_age_seconds per source/symbol; rule threshold 180 s "
                                "(config/detectors.yaml)."))
        else:
            statuses = ", ".join(f"{k} {v}" for k, v in latest["status"].value_counts().items()) if not latest.empty \
                else "no rows"
            out.append(Kpi("Data freshness", "No measurement", context=f"Window: {statuses}", status="unknown",
                           status_text="NO DATA", help="last_live_trade_age_seconds had no status=ok sample."))
    else:
        out.append(_na(fresh, "Data freshness", "GET /metrics?metric=last_live_trade_age_seconds"))
    # 6. Throughput: Bronze rows by event_ts in the window
    if layers.ok:
        frame = tf.layer_pivot(layers.data or [])
        if not frame.empty:
            bronze = float(frame["bronze"].fillna(0).sum())
            silver = float(frame["silver"].fillna(0).sum())
            out.append(Kpi("Throughput (Bronze)", fmt_num(bronze / ctx.window.minutes, 1), "rows/min",
                           context=f"{fmt_num(bronze)} Bronze · {fmt_num(silver)} Silver rows in window",
                           data_label=layers.label.value,
                           help="Rows counted by event_ts via GET /layers/stats (Trino) divided by window length."))
        else:
            out.append(Kpi("Throughput (Bronze)", "0", "rows", context="No rows in window", status="unknown",
                           status_text="EMPTY", help="GET /layers/stats returned no rows for the window."))
    else:
        out.append(_na(layers, "Throughput", "GET /layers/stats"))
    # 7. Data quality alerts (no composite score: the project defines none)
    if alerts.ok:
        rows = [a for a in alerts.data or [] if a.metric in QUALITY_METRICS]
        parts = pd.Series([QUALITY_METRICS[a.metric] for a in rows]).value_counts()
        out.append(Kpi("Data-quality alerts", fmt_num(len(rows)), context=" · ".join(f"{k} {v}" for k, v in
                                                                                       parts.items()) or "none in window",
                       status="warn" if rows else None, status_text="ALERTS" if rows else "",
                       help="Rule alerts on contract violations, trade-ID gaps, duplicates and ordering."))
    else:
        out.append(_na(alerts, "Data-quality alerts", "GET /alerts"))
    # 8. SLO
    if slo.ok:
        out.append(Kpi("SLO compliance", "Not measured", context=f"{len(slo.data)} SLOs configured; the API "
                       "exposes targets only", status="unknown", status_text="CONFIG ONLY",
                       help="GET /slo returns name, target, window. No measured compliance endpoint exists."))
    else:
        out.append(_na(slo, "SLO compliance", "GET /slo"))
    return out


def timeline(ctx: PageContext, alerts: Result, bundle) -> None:
    st.markdown("### Alert & incident timeline")
    fig = go.Figure()
    has_any = False
    if alerts.ok and alerts.data:
        frame = tf.alerts_frame(alerts.data, ctx.tz)
        frame["minute"] = pd.to_datetime(frame["ts"]).dt.floor("min")
        counts = frame.groupby(["minute", "severity"]).size().reset_index(name="alerts")
        for sev in SEVERITY_ORDER + sorted(set(counts["severity"]) - set(SEVERITY_ORDER)):
            part = counts[counts["severity"] == sev]
            if not part.empty:
                fig.add_bar(x=part["minute"], y=part["alerts"], name=sev, marker_color=severity_color(sev),
                            hovertemplate="%{x}<br>" + sev + ": %{y} alerts<extra></extra>")
                has_any = True
    if bundle.listing.ok and bundle.listing.data:
        xs = [to_tz(s.detected_at, ctx.tz) for s in bundle.listing.data]
        fig.add_scatter(x=xs, y=[0] * len(xs), mode="markers", name="incident start",
                        marker=dict(symbol="diamond", size=11, color="#d8dee9", line=dict(color="#0f1217", width=1)),
                        text=[s.id for s in bundle.listing.data],
                        hovertemplate="%{text}<br>%{x}<extra>incident</extra>")
        has_any = True
    if not has_any:
        if alerts.label == DataLabel.UNAVAILABLE:
            st.info(f"Alert history unavailable in this mode. {alerts.note or ''}", icon=":material/block:")
        elif alerts.error:
            guard(alerts, "Alert history", ctx.tz)
        else:
            st.info("No alerts or incidents in the selected window. This is not, by itself, evidence of health.",
                    icon=":material/inbox:")
        return
    styled(fig, 290, barmode="stack", yaxis_title="alerts / minute", xaxis_title=f"time ({ctx.tz})")
    show(fig, key="ov_timeline")
    if alerts.ok:
        provenance(alerts, ctx.tz)


def source_comparison(ctx: PageContext, trust: Result, alerts: Result) -> None:
    st.markdown("### Source comparison")
    if trust.ok and trust.data:
        fig = go.Figure(go.Bar(x=[t.trust_score for t in trust.data], y=[t.source for t in trust.data],
                               orientation="h", marker_color=[source_color(t.source) for t in trust.data],
                               text=[f"{t.trust_score:.3f}" for t in trust.data], textposition="auto",
                               hovertemplate="%{y}: %{x:.3f}<extra>trust score</extra>"))
        styled(fig, 150, xaxis_range=[0, 1], xaxis_title="C1 trust score (0–1)", margin=dict(l=80, r=16, t=10, b=36))
        show(fig, key="ov_trust")
        provenance(trust, ctx.tz)
    else:
        guard(trust, "Source trust", ctx.tz, empty_message="No C1 trust score in the API lookback — shown as "
              "missing, not as 0.")
    if alerts.ok and alerts.data:
        frame = tf.alerts_frame(alerts.data, ctx.tz)
        counts = frame.groupby(["source", "severity"]).size().reset_index(name="alerts")
        fig = go.Figure()
        for sev in SEVERITY_ORDER:
            part = counts[counts["severity"] == sev]
            if not part.empty:
                fig.add_bar(y=part["source"], x=part["alerts"], name=sev, orientation="h",
                            marker_color=severity_color(sev))
        styled(fig, 170, barmode="stack", xaxis_title="alerts in window", margin=dict(l=80, r=16, t=28, b=36))
        show(fig, key="ov_alerts_by_source")


def pipeline_strip(ctx: PageContext, health, gauges, layers, fresh, bundle) -> None:
    st.markdown("### Pipeline status")
    states = measure(gauges.data if gauges.ok else None,
                     trino_ok=None if layers.label == DataLabel.UNAVAILABLE else layers.ok,
                     metric_store_ok=None if fresh.label == DataLabel.UNAVAILABLE else fresh.ok,
                     incidents_ok=bundle.listing.ok if ctx.mode != "historical" else None,
                     api_ok=health.ok if ctx.mode != "historical" else None)
    cols = st.columns(len(STRIP), gap="small")
    for col, node in zip(cols, STRIP):
        state = states[node]
        color, text = STATE_STYLE[state.state]
        name = NODES[node][0].split("\n")[0]
        col.markdown(f'<div class="fo-card" style="min-height:74px" title="{state.detail}">'
                     f'<div class="fo-card-label"><span>{name}</span></div>'
                     f'<div style="margin-top:.35rem">{badge_html(text, color)}</div></div>',
                     unsafe_allow_html=True)
    st.caption("Measured state only: Prometheus `up` (GET /pipeline/health) or a successful query through Trino / "
               "the metric store. NOT MEASURED means no probe exists for this component in this mode.")
    if ctx.mode == "historical":
        st.caption("Historical mode reads stored evidence, so it probes no running component. Service health "
                   "recorded during E2E-2 is on the Pipeline page.")


def recent_incidents(ctx: PageContext, bundle) -> None:
    st.markdown("### Recent incidents")
    if not guard(bundle.listing, "Incidents", ctx.tz, show_provenance=False,
                 empty_message="No incident in the API lookback window. Empty is not the same as healthy: check "
                               "freshness and pipeline status above."):
        return
    frame = tf.incidents_frame(bundle.listing.data, bundle.details, ctx.tz)
    event = st.dataframe(frame, hide_index=True, on_select="rerun", selection_mode="single-row", key="ov_inc_table",
                         height=min(38 + 35 * len(frame), 260),
                         column_config={"detected_at": st.column_config.DatetimeColumn("detected", format="YYYY-MM-DD HH:mm:ss"),
                                        "top_score": st.column_config.NumberColumn("top score", format="%.4f",
                                                                                    help="Hybrid rank-fusion score; not a probability."),
                                        "alerts": st.column_config.NumberColumn("alerts")})
    rows = event.selection.rows if event and event.selection else []
    selected = frame.iloc[rows[0]]["id"] if rows else None
    c1, c2, c3 = st.columns([1, 1, 3])
    if c1.button("Open incident", disabled=selected is None, icon=":material/open_in_new:", key="ov_open"):
        st.session_state["selected_incident"] = selected
        navigation.go("incidents")
    if c2.button("Analyze root cause", disabled=selected is None, icon=":material/troubleshoot:", key="ov_rca"):
        st.session_state["selected_incident"] = selected
        navigation.go("root_cause")
    c3.caption("Select a row, then open it. " + (f"{bundle.skipped} older incidents not expanded." if bundle.skipped
                                                  else ""))
    provenance(bundle.listing, ctx.tz)


def critical_issues(ctx: PageContext, alerts: Result, results: dict[str, Result]) -> None:
    st.markdown("### Critical issues")
    down = [f"**{name}** — {r.label.value}: {r.error.describe() if r.error else r.note}"
            for name, r in results.items() if r.label == DataLabel.DISCONNECTED]
    for line in down:
        st.error(line, icon=":material/cloud_off:")
    if alerts.ok and alerts.data:
        frame = tf.alerts_frame(alerts.data, ctx.tz)
        frame = frame[frame["severity"].isin(["critical", "high"])]
        if frame.empty:
            st.caption("No critical or high alert in the window.")
            return
        grouped = (frame.groupby(["severity", "detector", "metric", "source"])
                   .agg(alerts=("alert_id", "count"), symbols=("symbol", lambda s: ", ".join(sorted(set(s)))[:60]),
                        last_seen=("ts", "max")).reset_index())
        grouped["sev_order"] = grouped["severity"].map({s: i for i, s in enumerate(SEVERITY_ORDER)})
        grouped = grouped.sort_values(["sev_order", "alerts"], ascending=[True, False]).drop(columns="sev_order")
        st.dataframe(grouped.head(10), hide_index=True, height=min(38 + 35 * min(len(grouped), 10), 320),
                     column_config={"last_seen": st.column_config.DatetimeColumn("last seen",
                                                                                 format="YYYY-MM-DD HH:mm")})
    elif not down:
        st.caption("No alert data for the window in this mode.")


def render(ctx: PageContext) -> None:
    st.markdown("## Overview")
    st.caption("Is the pipeline running, which source is failing, and where to look next. Each block states "
               "its data source.")
    p = ctx.provider
    with st.spinner("Loading overview…"):
        health = p.health()
        bundle = load_incidents(p, k=5)
        trust = p.trust()
        slo = p.slo()
        alerts = p.alerts(ctx.window)
        gauges = p.pipeline_health()
        layers = p.layer_stats(ctx.window)
        fresh = p.metrics(ctx.window, metric="last_live_trade_age_seconds")
    cards = kpis(ctx, health, bundle, trust, alerts, gauges, layers, fresh, slo)
    kpi_row(cards[:4])
    st.write("")
    kpi_row(cards[4:])
    pipeline_strip(ctx, health, gauges, layers, fresh, bundle)
    left, right = st.columns([2, 1], gap="medium")
    with left:
        timeline(ctx, alerts, bundle)
    with right:
        source_comparison(ctx, trust, alerts)
    left, right = st.columns([3, 2], gap="medium")
    with left:
        recent_incidents(ctx, bundle)
    with right:
        critical_issues(ctx, alerts, {"API /health": health, "Incidents": bundle.listing, "Alerts": alerts,
                                      "Pipeline health": gauges, "Layer stats": layers, "Metrics": fresh})


if __name__ == "__main__":
    render(get_ctx())
