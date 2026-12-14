"""SLO & Reliability: configured objectives (GET /slo) + SLI evidence; no invented compliance."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.charts import show, styled
from streamlit_app.components.status import badge_html, guard, provenance
from streamlit_app.components.theme import source_color
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.utils import transform as tf


def slo_table(ctx: PageContext, result) -> pd.DataFrame:
    details = {row["name"]: row for row in tf.slo_config()}
    rows = []
    for s in result.data:
        d = details.get(s.name, {})
        sli = d.get("sli", {})
        allowance_min = (1 - s.target) * s.window_days * 24 * 60
        rows.append({
            "slo": s.name, "target": s.target, "actual": "Not measured", "window_days": s.window_days,
            "sli": f"{sli.get('metric_name')} {sli.get('comparator')} {sli.get('threshold')}" if sli else None,
            "budget_allowance_min": allowance_min, "pillar": d.get("pillar"),
            "schedule": d.get("trading_schedule"), "owner": d.get("owner"),
            "burn_rate_windows": ", ".join(
                f"{w['name']} {w['short_window']}/{w['long_window']} ×{w['burn_rate_threshold']}"
                for w in d.get("burn_rate_windows", [])),
            "description": d.get("description"),
        })
    return pd.DataFrame(rows)


def sli_evidence(ctx: PageContext, frame: pd.DataFrame) -> None:
    st.markdown("### SLI observations in the window")
    st.caption("Raw measurements of the metric behind each SLO, with the SLO threshold drawn for reference. This "
               "is evidence, not compliance: the SLO engine (burn rates over 14 days) is not exposed by the API.")
    caps = ctx.provider.capabilities()
    if caps.get("metrics"):
        st.info(f"Metric series unavailable in this mode. {caps['metrics']}", icon=":material/block:")
        return
    options = [r for r in frame.itertuples() if r.sli]
    choice = st.selectbox("SLO", [r.slo for r in options], key="slo_pick")
    row = next(r for r in options if r.slo == choice)
    sli = next(d for d in tf.slo_config() if d["name"] == choice)["sli"]
    result = ctx.provider.metrics(ctx.window, metric=sli["metric_name"])
    if not guard(result, f"{sli['metric_name']} observations", ctx.tz):
        return
    data = tf.metrics_frame(result.data, ctx.tz)
    ok = data[data["status"] == "ok"]
    fig = go.Figure()
    for i, (key, g) in enumerate(ok.assign(series=ok.apply(tf.series_key, axis=1)).groupby("series")):
        fig.add_scatter(x=g["observed_at"], y=g["value"], mode="lines", name=key,
                        line=dict(width=1.4, color=source_color(str(g["source"].iloc[0]), i)))
    fig.add_hline(y=float(sli["threshold"]), line_dash="dash", line_color="#e0b400",
                  annotation_text=f"SLO threshold {sli['comparator']} {sli['threshold']}",
                  annotation_font_color="#e0b400")
    styled(fig, 320, yaxis_title=f"{sli['metric_name']} ({ok['unit'].iloc[0] if not ok.empty else ''})",
           xaxis_title=f"time ({ctx.tz})")
    show(fig, key="slo_sli")
    counts = data["status"].value_counts().to_dict()
    st.caption(f"{len(data)} observations · status: " + ", ".join(f"{k} {v}" for k, v in counts.items())
               + f" · target {row.target:.3%} over {row.window_days} days")


def render(ctx: PageContext) -> None:
    st.markdown("## SLO & Reliability")
    st.markdown(badge_html("TARGETS = CONFIGURATION", "#e0b400", "!") + " " +
                badge_html("COMPLIANCE NOT MEASURED", "#8b949e", "○"), unsafe_allow_html=True)
    st.caption("GET /slo returns name, target and window only. Targets are objectives, never results. Error budget "
               "below is the allowance implied by the target, not budget consumed.")
    result = ctx.provider.slo()
    if not guard(result, "SLO configuration", ctx.tz, show_provenance=False):
        return
    provenance(result, ctx.tz)
    frame = slo_table(ctx, result)
    st.dataframe(frame, hide_index=True, height=38 + 35 * len(frame),
                 column_config={
                     "target": st.column_config.NumberColumn("target", format="percent",
                                                             help="Objective from configuration (e.g. 0.995 = 99.5%)."),
                     "window_days": st.column_config.NumberColumn("window (d)"),
                     "budget_allowance_min": st.column_config.NumberColumn(
                         "budget allowance (min)", format="%.1f",
                         help="(1 − target) × window, in minutes. Derived from configuration only."),
                     "actual": st.column_config.TextColumn("actual", help="No measured SLI/SLO endpoint exists yet."),
                     "description": st.column_config.TextColumn("description", width="large"),
                 })
    st.caption("SLI definitions, schedules and burn-rate windows: observability/slo/slos.yaml (the same file the "
               "API reads). Compliance history needs a backend endpoint — see docs/streamlit/api-requirements.md.")
    st.divider()
    sli_evidence(ctx, frame)


if __name__ == "__main__":
    render(get_ctx())
