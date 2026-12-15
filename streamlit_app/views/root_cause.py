"""Root Cause Analysis: ranked candidates (algorithm), raw evidence, lineage, template explanation."""
from __future__ import annotations

import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.charts import show, styled
from streamlit_app.components.data import dataframe, static_lineage_edges
from streamlit_app.components.pipeline_model import lineage_dot
from streamlit_app.components.status import badge_html, guard, label_badge
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils import transform as tf
from streamlit_app.utils.explain import detector_info, explain
from streamlit_app.utils.vi import label
from streamlit_app.utils.timefmt import fmt_ts

HYBRID_HELP = ("Hybrid cộng điểm 1/(60 + thứ hạng) từ quy tắc liên kết dữ liệu, BARO và RCD. "
               "Các ứng viên đồng hạng nhận điểm bằng nhau. Điểm chỉ dùng để xếp thứ tự.")
ARCHIVE_HELP = ("Trong kho 12 ngày, hệ thống xếp hạng theo quy tắc dựa trên cảnh báo và sơ đồ luồng dữ liệu. "
                "Thứ hạng giúp ưu tiên điều tra. Nguyên nhân thực tế cần được kiểm chứng riêng.")


def pick_incident(ctx: PageContext) -> str | None:
    listing = ctx.provider.incidents()
    if not guard(listing, "Sự cố", ctx.tz, show_provenance=False,
                 empty_message="Chưa có sự cố để phân tích trong khoảng này."):
        return None
    ids = [s.id for s in sorted(listing.data, key=lambda s: s.detected_at, reverse=True)]
    by_id = {s.id: s for s in listing.data}
    current = st.session_state.get("selected_incident")
    if current not in ids:
        if current:
            st.warning(f"Sự cố đã chọn `{current}` không còn trong danh sách.")
        current = ids[0]
    c1, c2 = st.columns([2, 1])
    choice = c1.selectbox("Sự cố", ids, index=ids.index(current),
                          format_func=lambda i: f"{i} · {fmt_ts(by_id[i].detected_at, ctx.tz)} · {label(by_id[i].detector)}")
    c2.slider("Số ứng viên tối đa", 1, 50, key="rca_k", help="Chọn từ 1 đến 50 ứng viên.")
    st.session_state["selected_incident"] = choice
    return choice


def candidates_block(ctx, inc) -> None:
    st.markdown("### 1 · Xếp hạng nguyên nhân " + badge_html("THEO QUY TẮC" if ctx.is_archive else "HYBRID", "#5794f2", "▣"),
                unsafe_allow_html=True)
    if not inc.candidates:
        st.info("Chưa xếp hạng được nguyên nhân cho sự cố này.")
        return
    frame = tf.candidates_frame(inc.candidates)
    left, right = st.columns([3, 2], gap="medium")
    with left:
        ordered = frame.iloc[::-1]
        colors = ["#f2495c" if r == 1 else "#ff9830" if r == 2 else "#5794f2" for r in ordered["rank"]]
        fig = go.Figure(go.Bar(x=ordered["score"], y=[f"#{r} {c}" for r, c in zip(ordered["rank"], ordered["candidate"])],
                               orientation="h", marker_color=colors, text=[f"{s:.4f}" for s in ordered["score"]],
                               textposition="auto", hovertemplate="%{y}<br>Điểm %{x:.6f}<extra></extra>"))
        styled(fig, max(180, 34 * len(frame) + 70), xaxis_title="Điểm xếp hạng",
               margin=dict(l=190, r=16, t=16, b=40))
        show(fig, key="rca_scores")
    with right:
        methods = [m for m in tf.RCA_METHODS if frame[f"{m}_rank"].notna().any()]
        if methods:
            z = [[row[f"{m}_rank"] for m in methods] for _, row in frame.iterrows()]
            fig = go.Figure(go.Heatmap(z=z, x=[label(m) for m in methods], y=[f"#{r} {c}" for r, c in zip(frame["rank"], frame["candidate"])],
                                       colorscale=[[0, "#3fb950"], [1, "#1c222b"]], reversescale=False,
                                       text=[[("" if v != v or v is None else f"{int(v)}") for v in row] for row in z],
                                       texttemplate="%{text}", showscale=False,
                                       hovertemplate="%{y}<br>%{x} · hạng %{z}<extra></extra>"))
            styled(fig, max(180, 34 * len(frame) + 70), title="Hạng theo phương pháp",
                   margin=dict(l=190, r=16, t=36, b=40), yaxis_autorange="reversed")
            show(fig, key="rca_methods")
        else:
            st.caption(ARCHIVE_HELP if ctx.is_archive else HYBRID_HELP)
    dataframe(frame.drop(columns=["node"]), hide_index=True, height=min(38 + 35 * len(frame), 360),
                 column_config={"score": st.column_config.NumberColumn("Điểm", format="%.6f",
                                                                       help=ARCHIVE_HELP if ctx.is_archive else HYBRID_HELP),
                                "methods_agreeing": st.column_config.NumberColumn("Số phương pháp", help="Số phương pháp đã xếp hạng")})


def evidence_block(ctx, inc) -> None:
    st.markdown("### 2 · Bằng chứng gốc " + badge_html("DỮ LIỆU", "#8b949e", "◆"), unsafe_allow_html=True)
    ev = inc.alert_evidence or {}
    first = ev.get("first_alert") if isinstance(ev.get("first_alert"), dict) else None
    left, right = st.columns([1, 1], gap="medium")
    with left:
        st.markdown("**Bộ phát hiện liên quan**")
        for det in tf.split_detectors(inc.detector):
            st.markdown(f"- {label(det)} · {detector_info(det)}")
        if first:
            st.markdown("**Cảnh báo đầu tiên**")
            st.json(first, expanded=1)
    with right:
        st.markdown("**Bằng chứng từ bộ phát hiện (JSON)**")
        st.json((ev.get("evidence") if first else ev) or {}, expanded=2)
        if ev.get("grouping_reasons"):
            st.markdown("**Lý do nhóm** " + ", ".join(label(r) for r in ev["grouping_reasons"]))


def lineage_block(ctx, inc, edges) -> None:
    st.markdown("### 3 · Quan hệ giữa các tầng dữ liệu " + badge_html("SƠ ĐỒ CẤU HÌNH", "#8b949e", "○"), unsafe_allow_html=True)
    ev = inc.alert_evidence or {}
    first = ev.get("first_alert") if isinstance(ev.get("first_alert"), dict) else {}
    ctx_ev = getattr(inc, "evidence_context", None) or {}
    affected = set(ctx_ev.get("affected_assets") or ([first["asset"]] if first.get("asset") else []))
    impacted = set(ctx_ev.get("impacted_downstream") or [])
    ranks = {c.candidate_node: c.rank for c in inc.candidates[:5]}
    st.graphviz_chart(lineage_dot(edges, ranks, impacted, affected), width="stretch")
    st.caption(f"Nguồn sơ đồ · {label(ev.get('lineage_source'))}. Màu đỏ đánh dấu hạng nhất, "
               "màu cam đánh dấu các ứng viên còn lại trong năm hạng đầu."
               + (" Các bảng chịu ảnh hưởng lấy từ hồ sơ kiểm thử." if impacted else ""))


def interpretation_block(ctx, inc, edges) -> None:
    st.markdown("### 4 · Nhận định " + badge_html("DIỄN GIẢI THEO MẪU", "#e0b400", "△"), unsafe_allow_html=True)
    st.caption("Phần này tổng hợp bằng chứng và thứ hạng theo mẫu cố định.")
    for line in explain(inc, edges, ctx.tz):
        st.markdown(f"- {line}")
    with st.expander("Điều tra bằng mô hình ngôn ngữ"):
        st.markdown(badge_html("CHƯA CHẠY", "#8b949e", "○"), unsafe_allow_html=True)
        st.caption("Trang này chưa gọi mô hình cho sự cố đang xem. Mở mục Điều tra AI để xem các trường hợp "
                   "được hỗ trợ hoặc xem kết quả Groq trong thực nghiệm C3.")
        st.link_button("Điều tra AI", "/?view=ai", icon=":material/open_in_new:")
        st.link_button("Xem thực nghiệm C3", "/?view=c3", icon=":material/open_in_new:")


def render(ctx: PageContext) -> None:
    st.markdown("## Phân tích nguyên nhân")
    st.caption(ARCHIVE_HELP if ctx.is_archive else HYBRID_HELP)
    incident_id = pick_incident(ctx)
    if not incident_id:
        return
    k = st.session_state.get("rca_k", 5)
    result = ctx.provider.incident(incident_id, k)
    if not guard(result, f"Sự cố {incident_id}", ctx.tz):
        return
    if result.label == DataLabel.SYNTHETIC:
        st.caption(label_badge(DataLabel.SYNTHETIC) + " Sự cố phát lại từ kịch bản mô phỏng.",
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
