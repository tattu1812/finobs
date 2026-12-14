"""Root Cause Analysis: ranked candidates (algorithm), raw evidence, lineage, template explanation."""
from __future__ import annotations

import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.charts import show, styled
from streamlit_app.components.data import static_lineage_edges
from streamlit_app.components.pipeline_model import lineage_dot
from streamlit_app.components.status import badge_html, guard, label_badge
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils import transform as tf
from streamlit_app.utils.explain import detector_info, explain
from streamlit_app.utils.timefmt import fmt_ts

HYBRID_HELP = ("Hybrid score = Σ over methods of 1/(60 + rank) — reciprocal-rank fusion of the lineage heuristic, "
               "BARO and RCD (observability/rca/methods.py). Ties share a rank. It orders candidates; it is not a "
               "probability.")


def pick_incident(ctx: PageContext) -> str | None:
    listing = ctx.provider.incidents()
    if not guard(listing, "Incidents", ctx.tz, show_provenance=False,
                 empty_message="No incident to analyse in the API lookback. RCA runs only on incidents."):
        return None
    ids = [s.id for s in sorted(listing.data, key=lambda s: s.detected_at, reverse=True)]
    by_id = {s.id: s for s in listing.data}
    current = st.session_state.get("selected_incident")
    if current not in ids:
        if current:
            st.warning(f"Previously selected incident `{current}` is not in the current list.")
        current = ids[0]
    c1, c2 = st.columns([2, 1])
    choice = c1.selectbox("Incident", ids, index=ids.index(current),
                          format_func=lambda i: f"{i} · {fmt_ts(by_id[i].detected_at, ctx.tz)} · {by_id[i].detector}")
    c2.slider("Top-K candidates", 1, 50, key="rca_k", help="Sent as ?k= to /incidents/{id} (API limit 1–50).")
    st.session_state["selected_incident"] = choice
    return choice


def candidates_block(ctx, inc) -> None:
    st.markdown("### 1 · Algorithm output — ranked candidates " + badge_html("ALGORITHM", "#5794f2", "▣"),
                unsafe_allow_html=True)
    if not inc.candidates:
        st.info("The RCA returned no candidate for this incident.")
        return
    frame = tf.candidates_frame(inc.candidates)
    left, right = st.columns([3, 2], gap="medium")
    with left:
        ordered = frame.iloc[::-1]
        colors = ["#f2495c" if r == 1 else "#ff9830" if r == 2 else "#5794f2" for r in ordered["rank"]]
        fig = go.Figure(go.Bar(x=ordered["score"], y=[f"#{r} {c}" for r, c in zip(ordered["rank"], ordered["candidate"])],
                               orientation="h", marker_color=colors, text=[f"{s:.4f}" for s in ordered["score"]],
                               textposition="auto", hovertemplate="%{y}<br>score %{x:.6f}<extra></extra>"))
        styled(fig, max(180, 34 * len(frame) + 70), xaxis_title="hybrid score (ranking, not probability)",
               margin=dict(l=190, r=16, t=16, b=40))
        show(fig, key="rca_scores")
    with right:
        methods = [m for m in tf.RCA_METHODS if frame[f"{m}_rank"].notna().any()]
        if methods:
            z = [[row[f"{m}_rank"] for m in methods] for _, row in frame.iterrows()]
            fig = go.Figure(go.Heatmap(z=z, x=methods, y=[f"#{r} {c}" for r, c in zip(frame["rank"], frame["candidate"])],
                                       colorscale=[[0, "#3fb950"], [1, "#1c222b"]], reversescale=False,
                                       text=[[("" if v != v or v is None else f"{int(v)}") for v in row] for row in z],
                                       texttemplate="%{text}", showscale=False,
                                       hovertemplate="%{y}<br>%{x} rank %{z}<extra></extra>"))
            styled(fig, max(180, 34 * len(frame) + 70), title="Rank per method (blank = not ranked)",
                   margin=dict(l=190, r=16, t=36, b=40), yaxis_autorange="reversed")
            show(fig, key="rca_methods")
    st.dataframe(frame.drop(columns=["node"]), hide_index=True, height=min(38 + 35 * len(frame), 360),
                 column_config={"score": st.column_config.NumberColumn("score", format="%.6f", help=HYBRID_HELP),
                                "methods_agreeing": st.column_config.NumberColumn("methods", help="Methods that ranked it")})
    st.caption(HYBRID_HELP)


def evidence_block(ctx, inc) -> None:
    st.markdown("### 2 · Raw evidence " + badge_html("EVIDENCE", "#8b949e", "◆"), unsafe_allow_html=True)
    ev = inc.alert_evidence or {}
    first = ev.get("first_alert") if isinstance(ev.get("first_alert"), dict) else None
    left, right = st.columns([1, 1], gap="medium")
    with left:
        st.markdown("**Detectors involved**")
        for det in tf.split_detectors(inc.detector):
            st.markdown(f"- `{det}` — {detector_info(det)}")
        if first:
            st.markdown("**First alert**")
            st.json(first, expanded=1)
    with right:
        st.markdown("**Detector evidence (JSON)**")
        st.json((ev.get("evidence") if first else ev) or {}, expanded=2)
        if ev.get("grouping_reasons"):
            st.markdown("**Grouping reasons:** " + ", ".join(f"`{r}`" for r in ev["grouping_reasons"]))


def lineage_block(ctx, inc, edges) -> None:
    st.markdown("### 3 · Lineage context " + badge_html("STATIC TOPOLOGY", "#8b949e", "○"), unsafe_allow_html=True)
    ev = inc.alert_evidence or {}
    first = ev.get("first_alert") if isinstance(ev.get("first_alert"), dict) else {}
    ctx_ev = getattr(inc, "evidence_context", None) or {}
    affected = set(ctx_ev.get("affected_assets") or ([first["asset"]] if first.get("asset") else []))
    impacted = set(ctx_ev.get("impacted_downstream") or [])
    ranks = {c.candidate_node: c.rank for c in inc.candidates[:5]}
    st.graphviz_chart(lineage_dot(edges, ranks, impacted, affected), width="stretch")
    st.caption(f"Edges: observability/rca/live_rca.STATIC_JOBS (real job/dataset names). The incident reports "
               f"lineage_source = `{ev.get('lineage_source') or 'not reported'}`. Red = rank 1, orange = other top-5 "
               "candidates; labels state the role, so color is not the only cue."
               + (" Impacted downstream comes from the evidence file." if impacted else ""))


def interpretation_block(ctx, inc, edges) -> None:
    st.markdown("### 4 · Interpretation " + badge_html("TEMPLATE · NOT LLM", "#e0b400", "△"), unsafe_allow_html=True)
    st.caption("Generated by a fixed template from the fields above (streamlit_app/utils/explain.py). No language "
               "model was called.")
    for line in explain(inc, edges):
        st.markdown(f"- {line}")
    with st.expander("LLM explanation"):
        st.markdown(badge_html("NOT RUN", "#8b949e", "○"), unsafe_allow_html=True)
        st.write("The ReAct agent (agent/) needs an LLM API key, which is not configured. In E2E-2 the agent ran "
                 "with a scripted fake LLM (status SIMULATED); see Experiments & Validation. No LLM text is shown "
                 "here so that generated prose is never mistaken for evidence.")


def render(ctx: PageContext) -> None:
    st.markdown("## Root Cause Analysis")
    st.caption("Algorithm output, raw evidence and interpretation are kept separate. Candidates are lineage nodes "
               "ranked by heuristic + BARO + RCD fusion (observability/rca).")
    incident_id = pick_incident(ctx)
    if not incident_id:
        return
    k = st.session_state.get("rca_k", 5)
    result = ctx.provider.incident(incident_id, k)
    if not guard(result, f"Incident {incident_id}", ctx.tz):
        return
    if result.label == DataLabel.SYNTHETIC:
        st.caption(label_badge(DataLabel.SYNTHETIC) + " deterministic replay incident (api/replay.py).",
                   unsafe_allow_html=True)
    inc = result.data
    edges = static_lineage_edges()
    candidates_block(ctx, inc)
    st.divider()
    evidence_block(ctx, inc)
    st.divider()
    lineage_block(ctx, inc, edges)
    st.divider()
    interpretation_block(ctx, inc, edges)


if __name__ == "__main__":
    render(get_ctx())
