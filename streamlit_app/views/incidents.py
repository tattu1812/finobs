"""Incident Explorer: /incidents + /incidents/{id}; alert history from /alerts."""
from __future__ import annotations

import math

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app import navigation
from streamlit_app.components.charts import show, styled
from streamlit_app.components.data import dataframe, load_incidents
from streamlit_app.components.status import badge_html, guard, label_badge, provenance
from streamlit_app.components.theme import SEVERITY_ORDER, severity_color
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils import transform as tf
from streamlit_app.utils.vi import label
from streamlit_app.utils.timefmt import fmt_ts, to_tz

SORTS = {"Mới nhất": ("detected_at", False), "Cũ nhất": ("detected_at", True),
         "Nhiều cảnh báo nhất": ("alerts", False), "Điểm cao nhất": ("top_score", False)}
PAGE_SIZES = [10, 25, 50]


def _filter_incidents(ctx: PageContext, frame: pd.DataFrame, bundle) -> pd.DataFrame:
    c1, c2, c3, c4 = st.columns([2.2, 1.6, 1.4, 1.2])
    query = c1.text_input("Tìm kiếm", key="inc_search", placeholder="Mã sự cố, nguồn, tài sản, chỉ số…")
    detectors = sorted({d for s in bundle.listing.data for d in tf.split_detectors(s.detector)})
    chosen = c2.multiselect("Bộ phát hiện", detectors, key="inc_detectors", format_func=label, placeholder="Tất cả")
    sources = sorted({s for s in frame["first_source"].dropna().unique()})
    src = c3.multiselect("Nguồn đầu tiên", sources, key="inc_sources",
                         format_func=label, placeholder="Tất cả",
                         help="Nguồn ghi nhận cảnh báo đầu tiên trong nhóm.")
    sort = c4.selectbox("Sắp xếp", list(SORTS), key="inc_sort")
    in_window = not ctx.is_archive and st.checkbox(
        "Chỉ hiển thị sự cố bắt đầu trong khoảng đã chọn", key="inc_in_window",
        help="API giám sát trả về danh sách 180 phút gần nhất trước khi lọc.")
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
    st.caption(f"{len(filtered)} / {len(frame)} sự cố · trang {page}/{pages}")
    event = dataframe(
        chunk, hide_index=True, on_select="rerun", selection_mode="single-row", key=f"inc_table_{page}",
        height=min(38 + 35 * max(len(chunk), 1), 420),
        column_config={
            "detected_at": st.column_config.DatetimeColumn("Phát hiện lúc", format="YYYY-MM-DD HH:mm:ss"),
            "first_severity": st.column_config.TextColumn("Mức độ ban đầu",
                                                          help="Mức độ của cảnh báo đầu tiên trong nhóm."),
            "top_score": st.column_config.NumberColumn("Điểm cao nhất", format="%.4f",
                                                       help="Điểm theo quy tắc liên kết dữ liệu." if ctx.is_archive else "Điểm tổng hợp Hybrid."),
        })
    c1, c2, _ = st.columns([1, 1, 3])
    c1.selectbox("Số dòng mỗi trang", PAGE_SIZES, key="inc_page_size")
    c2.number_input("Trang", min_value=1, max_value=pages, key="inc_page")
    rows = event.selection.rows if event and event.selection else []
    if rows and rows[0] < len(chunk):
        st.session_state["selected_incident"] = chunk.iloc[rows[0]]["id"]
    return st.session_state.get("selected_incident")


def kv_table(data: dict) -> pd.DataFrame:
    return pd.DataFrame([{"field": k, "value": "—" if v is None else str(v)} for k, v in data.items()])


def incident_detail(ctx: PageContext, incident_id: str, known_ids: set[str]) -> None:
    p = ctx.provider
    k = st.session_state.get("rca_k", 5)
    result = p.incident(incident_id, k)
    st.markdown(f"### Sự cố `{incident_id}`")
    if incident_id not in known_ids and result.ok:
        st.caption("Sự cố đã chọn nằm ngoài danh sách đang hiển thị.")
    if not guard(result, f"Sự cố {incident_id}", ctx.tz):
        if st.button("Bỏ chọn", key="inc_clear"):
            st.session_state["selected_incident"] = None
            st.rerun()
        return
    inc = result.data
    ev = inc.alert_evidence or {}
    first = ev.get("first_alert") if isinstance(ev.get("first_alert"), dict) else None
    chips = " ".join(badge_html(label(d), "#aca1ff") for d in tf.split_detectors(inc.detector))
    sev = first.get("severity") if first else None
    sev_chip = badge_html(f"Cảnh báo đầu · {label(sev)}", severity_color(sev), "▲") if sev else ""
    st.markdown(f"{chips} {sev_chip} {label_badge(result.label)}", unsafe_allow_html=True)
    c = st.columns(4)
    stamp = fmt_ts(inc.detected_at, ctx.tz)
    day, _, clock = stamp.partition(" ")
    c[0].metric(f"Phát hiện ngày {day}" if clock else "Phát hiện lúc", clock or stamp,
                help=f"Cảnh báo đầu tiên lúc {stamp}")
    c[1].metric("Số cảnh báo", ev.get("alert_count", "—"))
    c[2].metric("Sơ đồ dữ liệu", label(ev.get("lineage_source")),
                help="Sơ đồ cấu hình sẵn hoặc đồ thị OpenLineage từ Marquez.")
    c[3].metric("Ứng viên (tối đa %d)" % k, len(inc.candidates))
    reasons = ev.get("grouping_reasons") or []
    if reasons:
        st.markdown("**Lý do nhóm** " + " ".join(badge_html(label(r), "#8b949e") for r in reasons),
                    unsafe_allow_html=True)
    left, right = st.columns([1, 1], gap="medium")
    with left:
        st.markdown("**Cảnh báo đầu tiên**")
        if first:
            dataframe(kv_table(first), hide_index=True, height=min(38 + 35 * len(first), 460))
        else:
            st.caption("API chưa trả về nội dung cảnh báo đầu tiên.")
    with right:
        st.markdown("**Bằng chứng từ bộ phát hiện**")
        detail = ev.get("evidence") if first else ev
        st.json(detail or {}, expanded=2)
    st.markdown("**Các nguyên nhân khả dĩ**")
    if inc.candidates:
        cf = tf.candidates_frame(inc.candidates)
        dataframe(cf.drop(columns=["node"]), hide_index=True, height=min(38 + 35 * len(cf), 300),
                     column_config={"score": st.column_config.NumberColumn("Điểm", format="%.6f",
                                                                           help="Điểm dùng để xếp thứ hạng.")})
    else:
        st.caption("Chưa có nguyên nhân được xếp hạng.")
    ctx_ev = getattr(inc, "evidence_context", None)
    if ctx_ev:
        with st.expander("Thông tin bổ sung từ hồ sơ kiểm thử"):
            st.markdown(f"{label_badge(DataLabel.HISTORICAL)} Mức độ cả nhóm · **{label(ctx_ev.get('severity'))}** · "
                        f"Kết thúc lúc {fmt_ts(ctx_ev.get('ended_at'), ctx.tz)}", unsafe_allow_html=True)
            st.write({"Nguồn": ctx_ev.get("sources"), "Mã": ctx_ev.get("symbols"),
                      "Tài sản liên quan": ctx_ev.get("affected_assets"),
                      "Dữ liệu chịu ảnh hưởng": ctx_ev.get("impacted_downstream")})
    with st.expander("Phản hồi JSON gốc"):
        st.json(inc.model_dump(), expanded=False)
    if st.button("Phân tích nguyên nhân", icon=":material/troubleshoot:", type="primary", key="inc_to_rca"):
        navigation.go("root_cause")


def alert_history(ctx: PageContext) -> None:
    p = ctx.provider
    st.caption(f"Thời điểm bất thường từ {fmt_ts(ctx.window.start, ctx.tz)} đến trước "
               f"{fmt_ts(ctx.window.end, ctx.tz)}.")
    c1, c2, c3, c4, c5 = st.columns([1.3, 1, 1.6, 1, 1])

    def option(value):
        return label(value) if value else "Tất cả"

    severity = c1.selectbox("Mức độ", [None, *SEVERITY_ORDER], key="al_sev", format_func=option)
    statuses = ["historical"] if ctx.is_archive else ["open", "resolved"]
    status = c2.selectbox("Trạng thái", [None, *statuses], key=f"al_status_{ctx.is_archive}", format_func=option)
    detector = c3.selectbox("Bộ phát hiện", [None, "rule_threshold", "zscore_single", "historical_bounds",
                                                "cross_source_c1"], key="al_det", format_func=option)
    source = c4.text_input("Nguồn", key="al_src", placeholder="Binance").strip().lower() or None
    symbol = c5.text_input("Mã giao dịch", key="al_sym", placeholder="BTC-USDT").strip().upper() or None
    result = p.alerts(ctx.window, detector=detector, source=source, symbol=symbol, severity=severity, status=status)
    if not guard(result, "Lịch sử cảnh báo", ctx.tz):
        return
    frame = tf.alerts_frame(result.data, ctx.tz)
    counts = frame.groupby(["detector", "severity"]).size().reset_index(name="alerts")
    fig = go.Figure()
    for sev in SEVERITY_ORDER:
        part = counts[counts["severity"] == sev]
        if not part.empty:
            fig.add_bar(x=part["detector"].map(label), y=part["alerts"], name=label(sev), marker_color=severity_color(sev))
    styled(fig, 220, barmode="stack", yaxis_title="Số cảnh báo", margin=dict(l=48, r=16, t=28, b=60))
    show(fig, key="al_by_detector")
    dataframe(frame, hide_index=True, height=360,
                 column_config={"ts": st.column_config.DatetimeColumn("Thời điểm bất thường", format="YYYY-MM-DD HH:mm:ss"),
                                "observed": st.column_config.NumberColumn(format="%.4g"),
                                "baseline": st.column_config.NumberColumn(format="%.4g"),
                                "score": st.column_config.NumberColumn(format="%.4g",
                                                                       help="Thang điểm tùy theo bộ phát hiện.")})
    st.download_button("Tải CSV", frame.to_csv(index=False).encode("utf-8"), "finobs-alerts.csv", "text/csv",
                       key="al_export")


def render(ctx: PageContext) -> None:
    st.markdown("## Tra cứu sự cố")
    st.caption("Các cảnh báo liên quan được nhóm trong khoảng 10 phút. Mức độ hiển thị dựa trên cảnh báo đầu tiên.")
    tab_inc, tab_alerts = st.tabs(["Sự cố", "Lịch sử cảnh báo"])
    with tab_inc:
        bundle = load_incidents(ctx.provider, k=5)
        if guard(bundle.listing, "Sự cố", ctx.tz, show_provenance=False,
                 empty_message="Không tìm thấy sự cố. Bạn có thể đổi khoảng thời gian hoặc xem lịch sử cảnh báo."):
            provenance(bundle.listing, ctx.tz)
            selected = incident_list(ctx, bundle)
            for iid, _ in list(bundle.detail_errors.items())[:3]:
                st.warning(f"Chưa tải được chi tiết sự cố {iid}. Hãy thử làm mới.")
            st.divider()
            ids = {s.id for s in bundle.listing.data}
            if selected:
                incident_detail(ctx, selected, ids)
            else:
                st.info("Chọn một sự cố trong bảng để xem bằng chứng và các nguyên nhân được xếp hạng.",
                        icon=":material/touch_app:")
        elif st.session_state.get("selected_incident"):
            st.divider()
            incident_detail(ctx, st.session_state["selected_incident"], set())
    with tab_alerts:
        alert_history(ctx)


if __name__ == "__main__":
    render(get_ctx())
