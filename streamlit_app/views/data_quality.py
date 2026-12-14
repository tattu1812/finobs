"""Data Quality: per-dimension metric series (GET /metrics) with thresholds, statuses and alerts."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.charts import styled
from streamlit_app.components.status import badge_html, guard
from streamlit_app.components.theme import SERIES, STATUS_COLORS, severity_color, source_color
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils import transform as tf
from streamlit_app.utils.timefmt import zone

ALERT_METRIC_ALIASES = {"close_price_1m": {"close_price_1m", "close_price"}}
STATUS_TEXT = {"ok": "measured", "no_data": "no data", "source_unavailable": "source unavailable",
               "insufficient_data": "insufficient data", "error": "error"}


def series_chart(ctx, frame: pd.DataFrame, metric: str, alerts) -> list[str]:
    ok = frame[frame["status"] == "ok"].assign(series=lambda f: f.apply(tf.series_key, axis=1))
    unit = ok["unit"].dropna().iloc[0] if not ok.empty and ok["unit"].notna().any() else ""
    fig = go.Figure()
    keys = sorted(ok["series"].unique())
    for i, key in enumerate(keys):
        g = ok[ok["series"] == key].sort_values("observed_at")
        src = str(g["source"].iloc[0]) if g["source"].notna().any() else ""
        color = source_color(src, i) if src in ("binance", "coinbase", "kraken", "vnstock") and len(
            ok["source"].dropna().unique()) == len(keys) else SERIES[i % len(SERIES)]
        fig.add_scatter(x=g["observed_at"], y=g["value"], mode="lines+markers", name=key,
                        line=dict(width=1.4, color=color), marker=dict(size=4),
                        hovertemplate="%{x}<br>%{y:.4g} " + unit + "<extra>" + key + "</extra>")
    rule = tf.rule_thresholds().get(metric)
    if rule:
        fig.add_hline(y=rule["threshold"], line_dash="dash", line_color="#e0b400",
                      annotation_text=f"rule {rule['op']} {rule['threshold']:g} ({rule['severity']})",
                      annotation_font_color="#e0b400")
    if alerts is not None and alerts.ok and alerts.data:
        names = ALERT_METRIC_ALIASES.get(metric, {metric})
        hits = [a for a in alerts.data if a.metric in names]
        if hits:
            af = tf.alerts_frame(hits, ctx.tz)
            fig.add_scatter(x=af["ts"], y=af["observed"], mode="markers", name="alert (observed)",
                            marker=dict(symbol="x", size=10, color=[severity_color(s) for s in af["severity"]],
                                        line=dict(width=1)),
                            text=af["detector"] + " · " + af["source"] + " " + af["symbol"],
                            hovertemplate="%{x}<br>%{text}<br>observed %{y}<extra>alert</extra>")
    styled(fig, 360, yaxis_title=f"{metric} ({unit})" if unit else metric, xaxis_title=f"time ({ctx.tz})")
    fig.update_layout(dragmode="zoom")
    event = st.plotly_chart(fig, width="stretch", theme=None, key="dq_series", on_select="rerun",
                            selection_mode=("box",), config={"displaylogo": False})
    xs = []
    if event and getattr(event, "selection", None):
        xs = [p.get("x") for p in event.selection.get("points", []) if p.get("x") is not None]
    return xs


def status_chart(frame: pd.DataFrame) -> None:
    counts = frame.assign(series=frame.apply(tf.series_key, axis=1)).groupby(["series", "status"]).size() \
        .reset_index(name="n")
    fig = go.Figure()
    palette = {"ok": STATUS_COLORS["ok"], "no_data": "#8b949e", "source_unavailable": STATUS_COLORS["warn"],
               "insufficient_data": "#5794f2", "error": STATUS_COLORS["error"]}
    for status, g in counts.groupby("status"):
        fig.add_bar(y=g["series"], x=g["n"], name=STATUS_TEXT.get(status, status), orientation="h",
                    marker_color=palette.get(status, "#8b949e"))
    styled(fig, max(160, 26 * counts["series"].nunique() + 80), barmode="stack", xaxis_title="observations",
           margin=dict(l=170, r=16, t=28, b=36))
    st.plotly_chart(fig, width="stretch", theme=None, key="dq_status", config={"displaylogo": False})


def render(ctx: PageContext) -> None:
    st.markdown("## Data Quality")
    st.caption("Dimensions map to metrics of observability/metric_catalog.yaml. No overall quality score is shown: "
               "the project does not define one. `null` values (no data, source unavailable) are kept apart from 0.")
    caps = ctx.provider.capabilities()
    if caps.get("metrics"):
        st.info(f"Metric series unavailable in this mode. {caps['metrics']}", icon=":material/block:")
        if ctx.mode == "historical":
            st.caption("E2E-2 recorded metric counts per status; see Experiments & Validation → E2E runs.")
        return
    c1, c2, c3, c4 = st.columns([1.6, 1.6, 1, 1])
    dimension = c1.selectbox("Dimension", list(tf.DIMENSIONS), key="dq_dim",
                             help="\n".join(f"{k}: {v['help']}" for k, v in tf.DIMENSIONS.items()))
    metric = c2.selectbox("Metric", tf.DIMENSIONS[dimension]["metrics"], key=f"dq_metric_{dimension}")
    source = c3.selectbox("Source", [None, "binance", "coinbase", "kraken", "vnstock"], key="dq_source",
                          format_func=lambda v: v or "all")
    symbol = c4.text_input("Symbol (exact)", key="dq_symbol", placeholder="BTC-USDT").strip() or None
    cat = tf.metric_catalog().get(metric, {})
    dets = tf.detectors_for_metric(metric)
    st.markdown(f"{badge_html(cat.get('pillar', 'n/a'), '#8b949e')} **{metric}** — {cat.get('description', '')} "
                f"· unit `{cat.get('unit', 'n/a')}` · detectors: "
                + (", ".join(f"`{d}`" for d in dets) or "none configured"), unsafe_allow_html=True)
    result = ctx.provider.metrics(ctx.window, metric=metric, source=source, symbol=symbol)
    if not guard(result, f"{metric}", ctx.tz):
        return
    frame = tf.metrics_frame(result.data, ctx.tz)
    alerts = ctx.provider.alerts(ctx.window, source=source) if not caps.get("alerts") else None
    ok_count = int((frame["status"] == "ok").sum())
    k = st.columns(4)
    k[0].metric("Observations", f"{len(frame):,}")
    k[1].metric("Measured (status ok)", f"{ok_count:,}")
    k[2].metric("Null (no data / unavailable)", f"{len(frame) - ok_count:,}",
                help="Kept as missing, never plotted as 0.")
    k[3].metric("Series", frame.apply(tf.series_key, axis=1).nunique())
    if ok_count:
        selected = series_chart(ctx, frame, metric, alerts)
    else:
        st.info("No status=ok observation: nothing to plot. See the status breakdown below.",
                icon=":material/inbox:")
        selected = []
    if alerts is not None and not alerts.ok and alerts.label != DataLabel.UNAVAILABLE:
        guard(alerts, "Alert markers", ctx.tz)
    left, right = st.columns([1, 1], gap="medium")
    with left:
        st.markdown("**Status breakdown per series**")
        status_chart(frame)
    with right:
        st.markdown("**Latest value per series (cross-source comparison)**")
        latest = tf.latest_per_series(frame)
        st.dataframe(latest[["series", "value", "unit", "status", "observed_at"]], hide_index=True,
                     height=min(38 + 35 * len(latest), 320),
                     column_config={"observed_at": st.column_config.DatetimeColumn("observed",
                                                                                   format="YYYY-MM-DD HH:mm")})
    st.markdown("**Detail**" + (" — filtered to the box selection" if selected else
                                " (drag a box on the chart to drill down)"))
    detail = frame
    if selected:
        sel = pd.to_datetime(pd.Series(selected), errors="coerce").dropna()
        if not sel.empty:
            if sel.dt.tz is not None:  # plotly may send offsets; compare wall-clock time in the display zone
                sel = sel.dt.tz_convert(zone(ctx.tz)).dt.tz_localize(None)
            obs = pd.to_datetime(detail["observed_at"]).dt.tz_localize(None)
            detail = detail[(obs >= sel.min()) & (obs <= sel.max())]
    st.dataframe(detail.sort_values("observed_at", ascending=False), hide_index=True, height=320,
                 column_config={"observed_at": st.column_config.DatetimeColumn("observed",
                                                                               format="YYYY-MM-DD HH:mm:ss"),
                                "value": st.column_config.NumberColumn("value", format="%.6g")})
    st.download_button("Export CSV", detail.to_csv(index=False).encode("utf-8"), f"finobs-{metric}.csv", "text/csv",
                       key="dq_export")


if __name__ == "__main__":
    render(get_ctx())
