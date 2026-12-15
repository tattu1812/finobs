"""Overview: is the pipeline working, what is failing, where to look next."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app import navigation
from streamlit_app.components.cards import Kpi, fmt_num, kpi_row
from streamlit_app.components.charts import show, styled
from streamlit_app.components.data import dataframe, load_incidents
from streamlit_app.components.pipeline_model import NODES, STATE_STYLE, measure
from streamlit_app.components.status import badge_html, guard, provenance
from streamlit_app.components.theme import SEVERITY_ORDER, severity_color, source_color
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services.data_provider import DataLabel, Result
from streamlit_app.utils import transform as tf
from streamlit_app.utils.vi import label
from streamlit_app.utils.timefmt import humanize_seconds, to_tz

QUALITY_METRICS = {"contract_violation_count_1m": "Sai cấu trúc", "trade_id_gap_missing_1m": "Thiếu ID",
                   "trade_id_duplicate_count_1m": "Trùng ID", "trade_id_out_of_order_count_1m": "Sai thứ tự"}
STRIP = ["producer", "bronze_job", "silver_job", "trino", "metric_store", "detector", "rca", "api"]


def _na(result: Result, title: str) -> Kpi:
    if result.label == DataLabel.UNAVAILABLE:
        return Kpi(title, "—", context="Không có trong chế độ này", status="unknown", status_text="Chưa đo")
    return Kpi(title, "—", context="Kiểm tra kết nối API", status="error", status_text="Lỗi truy vấn")


def kpis(ctx: PageContext, health, bundle, trust, alerts, gauges, layers, fresh, slo) -> list[Kpi]:
    out = []
    if not health.ok:
        out.append(_na(health, "Kết nối hệ thống"))
    else:
        targets = tf.scrape_targets(gauges.data or []) if gauges and gauges.ok else []
        if targets:
            down = [t for t in targets if t["up"] is False]
            out.append(Kpi("Dịch vụ", f"{len(targets) - len(down)}/{len(targets)}", "phản hồi",
                           context="Gián đoạn · " + ", ".join(t["job"] for t in down) if down else "Đủ tín hiệu",
                           status="warn" if down else "ok", status_text="Cần kiểm tra" if down else "Ổn định",
                           help="Số dịch vụ phản hồi theo Prometheus."))
        else:
            out.append(Kpi("Kết nối API", label(health.data.status), context=(health.data.backend or "")[:60],
                           data_label=health.label.value, help="Tình trạng kết nối với API đang chọn."))
    if bundle.listing.ok:
        scope = "Khoảng đang xem" if ctx.is_archive else {
            "live": "180 phút gần nhất", "historical": "Lần kiểm thử E2E-2", "snapshot": "Mô phỏng"}[ctx.mode]
        out.append(Kpi("Sự cố", fmt_num(len(bundle.listing.data)), context=scope,
                       data_label=bundle.listing.label.value, help="Các cảnh báo liên quan được nhóm thành sự cố."))
    else:
        out.append(_na(bundle.listing, "Sự cố"))
    if alerts.ok:
        rows = alerts.data or []
        prefix = "≥" if alerts.truncated else ""
        if ctx.is_archive or ctx.mode == "historical":
            severe = sum(a.severity in ("critical", "high") for a in rows)
            out.append(Kpi("Cảnh báo", prefix + fmt_num(len(rows)), context=f"{fmt_num(severe)} mức cao hoặc nghiêm trọng",
                           data_label=alerts.label.value, help="Tất cả cảnh báo ghi nhận trong khoảng đang xem."))
        else:
            open_n = sum(a.status == "open" for a in rows)
            out.append(Kpi("Cảnh báo chưa xử lý", prefix + fmt_num(open_n), context=f"Tổng cộng {fmt_num(len(rows))}",
                           status="warn" if open_n else None, status_text="Đang mở" if open_n else "",
                           data_label=alerts.label.value))
    else:
        out.append(_na(alerts, "Cảnh báo"))
    if trust.ok and trust.data:
        worst = min(trust.data, key=lambda t: t.trust_score)
        out.append(Kpi("Độ tin cậy thấp nhất", fmt_num(worst.trust_score, 2), f"/ 1 · {label(worst.source)}",
                       context=" · ".join(f"{label(t.source)} {fmt_num(t.trust_score, 2)}" for t in trust.data),
                       data_label=trust.label.value, help="Điểm mới nhất của từng nguồn trong các cảnh báo C1."))
    elif trust.ok:
        out.append(Kpi("Độ tin cậy", "—", context="Chưa có cảnh báo C1 kèm điểm", status="unknown",
                       status_text="Chưa đo"))
    else:
        out.append(_na(trust, "Độ tin cậy"))
    if fresh.ok:
        latest = tf.latest_per_series(tf.metrics_frame(fresh.data or [], ctx.tz))
        measured = latest[(latest["status"] == "ok") & latest["value"].notna()] if not latest.empty else latest
        if not measured.empty:
            worst = measured.loc[measured["value"].idxmax()]
            out.append(Kpi("Độ trễ lớn nhất", humanize_seconds(worst["value"]), context=label(worst["series"]),
                           status="warn" if worst["value"] > 180 else "ok",
                           status_text="Quá 180 giây" if worst["value"] > 180 else "Trong ngưỡng",
                           help="Tuổi lớn nhất trong các giao dịch gần nhất của từng nguồn và mã ở cuối khoảng đo."))
        else:
            out.append(Kpi("Độ mới", "—", context="Chưa có mẫu hợp lệ", status="unknown", status_text="Chưa đo"))
    else:
        out.append(_na(fresh, "Độ mới"))
    if layers.ok:
        frame = tf.layer_pivot(layers.data or [])
        if not frame.empty:
            bronze = float(frame["bronze"].fillna(0).sum())
            silver = float(frame["silver"].fillna(0).sum())
            out.append(Kpi("Thông lượng Bronze", fmt_num(bronze / ctx.window.minutes, 1), "dòng/phút",
                           context=f"{fmt_num(bronze)} Bronze · {fmt_num(silver)} Silver",
                           data_label=layers.label.value,
                           help="Tổng dòng Bronze theo thời điểm sự kiện chia cho số phút đã chọn."))
        else:
            out.append(Kpi("Thông lượng", "—", context="Chưa có bản ghi", status="unknown", status_text="Trống"))
    else:
        out.append(_na(layers, "Thông lượng"))
    if alerts.ok:
        if ctx.is_archive:
            c1 = sum(a.detector == "cross_source_c1" for a in alerts.data or [])
            out.append(Kpi("Cảnh báo liên sàn", prefix + fmt_num(c1), context="So sánh giá Binance và Coinbase",
                           data_label=alerts.label.value))
        else:
            parts = pd.Series([QUALITY_METRICS[a.metric] for a in alerts.data or []
                               if a.metric in QUALITY_METRICS]).value_counts()
            out.append(Kpi("Cảnh báo chất lượng", prefix + fmt_num(parts.sum()),
                           context=" · ".join(f"{k} {v}" for k, v in parts.items()) or "Không có trong khoảng này",
                           status="warn" if not parts.empty else None, status_text="Lưu ý"))
    else:
        out.append(_na(alerts, "Cảnh báo chất lượng"))
    if ctx.is_archive:
        result = ctx.provider.archive_quality()
        if result.ok and result.data.days:
            q = result.data
            out.append(Kpi("Độ mới toàn kho", fmt_num(100 * q.share("fresh"), 2) + "%",
                           context=f"Tỷ lệ mẫu có tuổi giao dịch ≤ {q.age_limit:g} giây",
                           status="info", status_text=f"{q.day_count} ngày",
                           help="Tính trên mọi phút giữa giao dịch đầu và cuối của từng mã trên mỗi sàn."))
        else:
            out.append(_na(result, "Độ mới toàn kho"))
    elif slo.ok:
        out.append(Kpi("Tuân thủ SLO", "Chưa đo", context=f"{len(slo.data)} mục tiêu đã cấu hình",
                       status="unknown", status_text="Toàn kỳ",
                       help="Xem tỷ lệ mẫu đạt ngưỡng trong mục Mục tiêu độ tin cậy."))
    else:
        out.append(_na(slo, "Tuân thủ SLO"))
    return out


def timeline(ctx: PageContext, alerts: Result, bundle) -> None:
    st.markdown("### Diễn biến cảnh báo và sự cố")
    fig = go.Figure()
    has_any = False
    if alerts.ok and alerts.data:
        frame = tf.alerts_frame(alerts.data, ctx.tz)
        frame["minute"] = pd.to_datetime(frame["ts"]).dt.floor("min")
        counts = frame.groupby(["minute", "severity"]).size().reset_index(name="alerts")
        for sev in SEVERITY_ORDER + sorted(set(counts["severity"]) - set(SEVERITY_ORDER)):
            part = counts[counts["severity"] == sev]
            if not part.empty:
                fig.add_bar(x=part["minute"], y=part["alerts"], name=label(sev), marker_color=severity_color(sev),
                            hovertemplate="%{x}<br>" + label(sev) + " · %{y} cảnh báo<extra></extra>")
                has_any = True
    if bundle.listing.ok and bundle.listing.data:
        xs = [to_tz(s.detected_at, ctx.tz) for s in bundle.listing.data]
        fig.add_scatter(x=xs, y=[0] * len(xs), mode="markers", name="Bắt đầu sự cố",
                        marker=dict(symbol="diamond", size=11, color="#d8dee9", line=dict(color="#0f1217", width=1)),
                        text=[s.id for s in bundle.listing.data],
                        hovertemplate="%{text}<br>%{x}<extra>Sự cố</extra>")
        has_any = True
    if not has_any:
        if alerts.label == DataLabel.UNAVAILABLE:
            st.info("Chế độ này chưa có lịch sử cảnh báo.", icon=":material/block:")
        elif alerts.error:
            guard(alerts, "Lịch sử cảnh báo", ctx.tz)
        else:
            st.info("Không ghi nhận cảnh báo hoặc sự cố trong khoảng đã chọn.",
                    icon=":material/inbox:")
        return
    styled(fig, 290, barmode="stack", yaxis_title="Cảnh báo/phút", xaxis_title="Giờ Việt Nam (UTC+7)" if ctx.tz == "Asia/Ho_Chi_Minh" else "Giờ UTC")
    show(fig, key="ov_timeline")
    if alerts.ok:
        provenance(alerts, ctx.tz)


def source_comparison(ctx: PageContext, trust: Result, alerts: Result) -> None:
    st.markdown("### So sánh nguồn")
    if trust.ok and trust.data:
        fig = go.Figure(go.Bar(x=[t.trust_score for t in trust.data], y=[label(t.source) for t in trust.data],
                               orientation="h", marker_color=[source_color(t.source) for t in trust.data],
                               text=[f"{t.trust_score:.3f}" for t in trust.data], textposition="auto",
                               hovertemplate="%{y}: %{x:.3f}<extra>Điểm tin cậy</extra>"))
        styled(fig, 150, xaxis_range=[0, 1], xaxis_title="Độ tin cậy C1 (0–1)", margin=dict(l=80, r=16, t=10, b=36))
        show(fig, key="ov_trust")
        provenance(trust, ctx.tz)
    else:
        guard(trust, "Độ tin cậy", ctx.tz, empty_message="Chưa có điểm C1 từ cảnh báo của nguồn.")
    if alerts.ok and alerts.data:
        frame = tf.alerts_frame(alerts.data, ctx.tz)
        counts = frame.groupby(["source", "severity"]).size().reset_index(name="alerts")
        fig = go.Figure()
        for sev in SEVERITY_ORDER:
            part = counts[counts["severity"] == sev]
            if not part.empty:
                fig.add_bar(y=part["source"].map(label), x=part["alerts"], name=label(sev), orientation="h",
                            marker_color=severity_color(sev))
        styled(fig, 170, barmode="stack", xaxis_title="Số cảnh báo", margin=dict(l=80, r=16, t=28, b=36))
        show(fig, key="ov_alerts_by_source")


def pipeline_strip(ctx: PageContext, health, gauges, layers, fresh, bundle) -> None:
    st.markdown("### Luồng xử lý")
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
    st.caption("Mỗi trạng thái dựa trên phản hồi Prometheus hoặc kết quả truy vấn trực tiếp. "
               "Mục chưa đo không có tín hiệu kiểm tra tương ứng.")
    if ctx.mode == "historical":
        st.caption("Xem trạng thái dịch vụ tại thời điểm kiểm thử E2E-2 trong mục Luồng xử lý.")


def recent_incidents(ctx: PageContext, bundle) -> None:
    st.markdown("### Sự cố gần nhất")
    if not guard(bundle.listing, "Sự cố", ctx.tz, show_provenance=False,
                 empty_message="Không ghi nhận sự cố trong khoảng này."):
        return
    frame = tf.incidents_frame(bundle.listing.data, bundle.details, ctx.tz)
    event = dataframe(frame, hide_index=True, on_select="rerun", selection_mode="single-row", key="ov_inc_table",
                         height=min(38 + 35 * len(frame), 260),
                         column_config={"detected_at": st.column_config.DatetimeColumn("Phát hiện", format="YYYY-MM-DD HH:mm:ss"),
                                        "top_score": st.column_config.NumberColumn("Điểm cao nhất", format="%.4f",
                                                                                    help="Điểm theo quy tắc liên kết dữ liệu." if ctx.is_archive else "Điểm tổng hợp Hybrid."),
                                        "alerts": st.column_config.NumberColumn("Cảnh báo")})
    rows = event.selection.rows if event and event.selection else []
    selected = frame.iloc[rows[0]]["id"] if rows and rows[0] < len(frame) else None
    c1, c2, c3 = st.columns([1, 1.8, 2])
    if c1.button("Chi tiết", disabled=selected is None, icon=":material/open_in_new:", key="ov_open"):
        st.session_state["selected_incident"] = selected
        navigation.go("incidents")
    if c2.button("Phân tích nguyên nhân", disabled=selected is None, icon=":material/troubleshoot:", key="ov_rca"):
        st.session_state["selected_incident"] = selected
        navigation.go("root_cause")
    c3.caption("Chọn một dòng để điều tra. " + (f"{bundle.skipped} sự cố cũ chưa tải chi tiết." if bundle.skipped
                                                  else ""))
    provenance(bundle.listing, ctx.tz)


def critical_issues(ctx: PageContext, alerts: Result, results: dict[str, Result]) -> None:
    st.markdown("### Cảnh báo ưu tiên")
    down = [name for name, result in results.items() if result and result.label == DataLabel.DISCONNECTED]
    if down:
        st.warning("Chưa tải được " + ", ".join(down) + ". Hãy thử làm mới ở thanh bên.")
    if alerts.ok and alerts.data:
        frame = tf.alerts_frame(alerts.data, ctx.tz)
        frame = frame[frame["severity"].isin(["critical", "high"])]
        if frame.empty:
            st.caption("Không có cảnh báo mức cao hoặc nghiêm trọng.")
            return
        grouped = (frame.groupby(["severity", "detector", "metric", "source"])
                   .agg(alerts=("alert_id", "count"), symbols=("symbol", lambda s: ", ".join(sorted(set(s)))[:60]),
                        last_seen=("ts", "max")).reset_index())
        grouped["sev_order"] = grouped["severity"].map({s: i for i, s in enumerate(SEVERITY_ORDER)})
        grouped = grouped.sort_values(["sev_order", "alerts"], ascending=[True, False]).drop(columns="sev_order")
        dataframe(grouped[["source", "metric", "alerts", "severity", "last_seen", "symbols", "detector"]].head(10), hide_index=True, height=min(38 + 35 * min(len(grouped), 10), 320),
                     column_config={"last_seen": st.column_config.DatetimeColumn("Gần nhất",
                                                                                 format="YYYY-MM-DD HH:mm")})
    elif not down:
        st.caption("Chưa có dữ liệu cảnh báo trong khoảng này.")


def render(ctx: PageContext) -> None:
    st.markdown("## Tổng quan giám sát")
    if ctx.is_archive:
        st.caption("Kho 12 ngày · Binance và Coinbase · Điểm tin cậy lấy từ cảnh báo C1 cuối cùng trong kho. "
                   "Thẻ độ mới toàn kho dùng cả 12 ngày. Các thẻ khác tính theo khoảng đã chọn.")
    else:
        st.caption("Theo dõi độ mới, luồng xử lý và các cảnh báo cần điều tra.")
    p = ctx.provider
    with st.spinner("Đang tải tổng quan…"):
        health = p.health()
        bundle = load_incidents(p, k=5)
        trust = p.trust()
        slo = p.slo()
        alerts = p.alerts(ctx.window)
        gauges = None if ctx.is_archive else p.pipeline_health()
        layers = p.layer_stats(ctx.window)
        fresh = p.metrics(ctx.window, metric="last_live_trade_age_seconds")
    cards = kpis(ctx, health, bundle, trust, alerts, gauges, layers, fresh, slo)
    kpi_row(cards[:4])
    st.write("")
    kpi_row(cards[4:])
    if not ctx.is_archive:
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
        critical_issues(ctx, alerts, {"API": health, "sự cố": bundle.listing, "cảnh báo": alerts,
                                      "trạng thái dịch vụ": gauges, "số liệu từng tầng": layers, "chỉ số": fresh})


if __name__ == "__main__":
    render(get_ctx())
