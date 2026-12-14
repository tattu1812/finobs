"""Source Trust: C1 trust score per source (GET /sources/trust) and the related C1 evidence."""
from __future__ import annotations

import json

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.charts import show, styled
from streamlit_app.components.status import badge_html, guard, provenance
from streamlit_app.components.theme import source_color
from streamlit_app.config import REPO_ROOT
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.utils import transform as tf
from streamlit_app.utils.timefmt import fmt_ts, to_tz

FORMULA = ("trust = clamp(0.7 × agreement + 0.3 × stability), agreement = 1 / (1 + |robust_z| / 8), stability = "
           "1 − BOCPD change probability (observability/detectors/cross_source.py `_source_trust`). Range 0–1; the "
           "dashboard applies no extra thresholds or trust levels.")


def configured_sources() -> list[str]:
    data = json.loads((REPO_ROOT / "config/symbols.json").read_text(encoding="utf-8"))
    return [k for k in data if not k.startswith("_")]


def current_trust(ctx: PageContext) -> None:
    result = ctx.provider.trust()
    st.markdown("### Current trust score per source")
    if not guard(result, "Source trust", ctx.tz, show_provenance=False,
                 empty_message="No source has a C1 trust score in the API lookback. Missing trust is shown as "
                               "missing — it is not 0 and not 'untrusted'."):
        if result.ok:
            provenance(result, ctx.tz)
        return
    provenance(result, ctx.tz)
    scored = {t.source: t for t in result.data}
    expected = configured_sources()
    rows = []
    for source in sorted(set(expected) | set(scored)):
        t = scored.get(source)
        rows.append({"source": source, "trust_score": t.trust_score if t else None,
                     "as_of": to_tz(t.ts, ctx.tz) if t else None,
                     "state": "scored" if t else "no C1 evidence"})
    frame = pd.DataFrame(rows)
    cols = st.columns(max(1, len(scored)), gap="small")
    for col, (source, t) in zip(cols, scored.items()):
        with col:
            fig = go.Figure(go.Indicator(mode="gauge+number", value=t.trust_score,
                                         number=dict(valueformat=".3f"),
                                         gauge=dict(axis=dict(range=[0, 1]), bar=dict(color=source_color(source)),
                                                    bgcolor="#1c222b", borderwidth=0),
                                         title=dict(text=f"{source}<br><span style='font-size:11px'>as of "
                                                         f"{fmt_ts(t.ts, ctx.tz)}</span>")))
            styled(fig, 210, margin=dict(l=24, r=24, t=60, b=10))
            show(fig, key=f"tr_gauge_{source}")
    st.dataframe(frame, hide_index=True, height=38 + 35 * len(frame),
                 column_config={"trust_score": st.column_config.ProgressColumn("trust score", min_value=0,
                                                                               max_value=1, format="%.3f"),
                                "as_of": st.column_config.DatetimeColumn("as of", format="YYYY-MM-DD HH:mm:ss")})
    missing = [r["source"] for r in rows if r["state"] != "scored"]
    if missing:
        st.caption("No C1 evidence for: " + ", ".join(missing) + " (configured in config/symbols.json). Not "
                   "treated as 0.")
    if "binance" in scored and "coinbase" in scored:
        b, c = scored["binance"].trust_score, scored["coinbase"].trust_score
        st.markdown(f"**Binance vs Coinbase:** {b:.3f} vs {c:.3f} (difference {b - c:+.3f}). Scores can come from "
                    f"different C1 alerts ({fmt_ts(scored['binance'].ts, ctx.tz)} vs "
                    f"{fmt_ts(scored['coinbase'].ts, ctx.tz)}).")
    if ctx.mode == "snapshot":
        st.caption("Snapshot: a score of 0.0 is a computed value for the drifting source in the replay, not a "
                   "missing value.")


def trend(ctx: PageContext) -> None:
    st.markdown("### Trust trend")
    caps = ctx.provider.capabilities()
    if caps.get("historical"):
        st.info("A trust history needs stored pilot reports (/historical) or the live API; not available in this "
                "mode. /sources/trust returns one point per source only.", icon=":material/block:")
        return
    pilots = ctx.provider.pilots()
    if not pilots.ok:
        guard(pilots, "Pilot reports", ctx.tz)
        return
    if not pilots.data:
        provenance(pilots, ctx.tz)
        st.info("No stored pilot report yet (GET /pilots is empty), so there is no trust series. /sources/trust "
                "gives only the latest score per source.", icon=":material/inbox:")
        return
    names = [p.pilot for p in pilots.data]
    pilot = st.selectbox("Pilot report", names, key="tr_pilot")
    series = ctx.provider.historical(pilot=pilot, metric="source_trust_score")
    if not guard(series, "Historical trust", ctx.tz, empty_message="This pilot has no source_trust_score series."):
        return
    frame = pd.DataFrame([{"ts": to_tz(p.ts, ctx.tz), "source": p.source, "scenario": p.scenario, "value": p.value}
                          for p in series.data])
    scenario = st.selectbox("Scenario", sorted(frame["scenario"].unique()), key="tr_scenario")
    part = frame[frame["scenario"] == scenario]
    fig = go.Figure()
    for i, (source, g) in enumerate(part.groupby("source")):
        fig.add_scatter(x=g["ts"], y=g["value"], mode="lines+markers", name=source, line_color=source_color(source, i))
    styled(fig, 300, yaxis_range=[0, 1.02], yaxis_title="trust score", xaxis_title=f"time ({ctx.tz})")
    show(fig, key="tr_trend")


def c1_evidence(ctx: PageContext) -> None:
    st.markdown("### Related C1 alerts in the window")
    result = ctx.provider.alerts(ctx.window, detector="cross_source_c1")
    if not guard(result, "C1 alerts", ctx.tz,
                 empty_message="No cross_source_c1 alert in the selected window."):
        return
    frame = tf.alerts_frame(result.data, ctx.tz)
    fig = go.Figure()
    for i, (source, g) in enumerate(frame.groupby("source")):
        fig.add_scatter(x=g["ts"], y=g["score"], mode="markers", name=source,
                        marker=dict(size=9, color=source_color(source, i), symbol="diamond"),
                        text=g["symbol"], hovertemplate="%{x}<br>%{text}<br>score %{y}<extra>" + source + "</extra>")
    styled(fig, 240, yaxis_title="C1 alert score", xaxis_title=f"time ({ctx.tz})")
    show(fig, key="tr_c1")
    st.caption("C1 alert score = largest excess_ratio (deviation ÷ detector threshold), capped at 999 "
               "(observability/detectors/cross_source.py). It is not the trust score and not a probability.")
    st.dataframe(frame, hide_index=True, height=min(38 + 35 * len(frame), 300),
                 column_config={"ts": st.column_config.DatetimeColumn("anomaly ts", format="YYYY-MM-DD HH:mm")})


def render(ctx: PageContext) -> None:
    st.markdown("## Source Trust")
    st.markdown(badge_html("C1 cross-source detector", "#5794f2", "▣") + " " +
                badge_html("score 0–1, no extra levels", "#8b949e"), unsafe_allow_html=True)
    st.caption(FORMULA)
    current_trust(ctx)
    st.divider()
    left, right = st.columns([1, 1], gap="medium")
    with left:
        trend(ctx)
    with right:
        if ctx.provider.capabilities().get("alerts"):
            st.markdown("### Related C1 alerts")
            st.info("Alert history is not available in this mode.", icon=":material/block:")
        else:
            c1_evidence(ctx)
    if ctx.mode == "live":
        st.caption("Live: the API keeps the latest scored C1 alert per source within its 180-minute lookback; "
                   "the score disappears when no C1 alert is in that window.")


if __name__ == "__main__":
    render(get_ctx())
