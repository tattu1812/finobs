"""Display service objectives and their observations without inferring SLO compliance."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.cards import fmt_num
from streamlit_app.components.charts import select_series, show, styled
from streamlit_app.components.data import dataframe
from streamlit_app.components.status import guard, provenance
from streamlit_app.components.theme import SERIES
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.utils import transform as tf
from streamlit_app.utils.vi import label

COMPARATORS = {"lte": "≤", "gte": "≥"}
SCHEDULES = {"24x7": "Liên tục", "hose_vn30": "Giờ giao dịch HOSE"}
BURN_LABELS = {"fast_page": "Cảnh báo nhanh", "slow_ticket": "Theo dõi dài hạn", "daily_check": "Kiểm tra hằng ngày"}


def slo_table(ctx: PageContext, result) -> pd.DataFrame:
    details = {row["name"]: row for row in tf.slo_config()}
    rows = []
    for s in result.data:
        d = details.get(s.name, {})
        sli = d.get("sli", {})
        threshold = f"{COMPARATORS.get(sli.get('comparator'), '')} {sli.get('threshold')}"
        rows.append({
            "slo": s.name, "target": s.target, "actual": "Chưa đo", "window_days": s.window_days,
            "sli": f"{label(sli['metric_name'])} {threshold}" if sli else None,
            "budget_allowance_min": (1 - s.target) * s.window_days * 24 * 60, "pillar": label(d.get("pillar")),
            "schedule": SCHEDULES.get(d.get("trading_schedule"), "—"), "owner": d.get("owner"),
            "burn_rate_windows": ", ".join(
                f"{BURN_LABELS.get(w['name'], w['name'])} {w['short_window']}/{w['long_window']} "
                f"×{w['burn_rate_threshold']}" for w in d.get("burn_rate_windows", [])),
            "description": d.get("description"),
        })
    return pd.DataFrame(rows)


def sli_evidence(ctx: PageContext, frame: pd.DataFrame) -> None:
    st.markdown("### Chỉ số thực đo trong khoảng đã chọn")
    st.caption("Tỷ lệ dưới đây chỉ tính các mẫu đã đo của những chuỗi bạn chọn. "
               "Việc đánh giá toàn kỳ còn phụ thuộc vào thời gian quan sát và lịch giao dịch.")
    if ctx.provider.capabilities().get("metrics"):
        st.info("Chế độ này chỉ có cấu hình mục tiêu.", icon=":material/block:")
        return
    options = [r.slo for r in frame.itertuples() if r.sli]
    if not options:
        st.info("Chưa có chỉ số tương ứng với các mục tiêu này.")
        return
    choice = st.selectbox("Mục tiêu cần kiểm tra", options, key="slo_pick",
                          format_func=label)
    sli = next(d for d in tf.slo_config() if d["name"] == choice)["sli"]
    metric = sli["metric_name"]
    if ctx.is_archive and choice not in {"live_freshness_crypto", "ingest_volume_availability"}:
        if choice in {"daily_reconciliation_coverage", "trade_id_completeness"}:
            st.caption("C2 đối chiếu mã giao dịch và tỷ lệ khớp của 10 ngày BTCUSDT trọn vẹn.")
            st.link_button("Xem đối soát C2", "/?view=c2", icon=":material/open_in_new:")
        elif choice == "live_freshness_vnstock":
            st.info("Kho 12 ngày chỉ có Binance và Coinbase. Xem VNStock ở bảng giá bốn nguồn.")
            st.link_button("Mở bảng giá", "/?view=live", icon=":material/open_in_new:")
        else:
            st.info("Kho 12 ngày chưa lưu chỉ số này. Bạn có thể xem độ mới hoặc số giao dịch mỗi phút.")
        return
    source = "vnstock" if choice == "live_freshness_vnstock" else None
    result = ctx.provider.metrics(ctx.window, metric=metric, source=source)
    if not guard(result, label(metric), ctx.tz):
        return
    data = tf.metrics_frame(result.data, ctx.tz)
    if choice == "live_freshness_crypto":
        data = data[data["source"].isin(["binance", "coinbase", "kraken"])]
    if data.empty:
        st.info("Không có mẫu từ nguồn phù hợp với mục tiêu này.")
        return
    data = select_series(data, key=f"slo_series_{choice}")
    if data.empty:
        st.info("Chọn ít nhất một chuỗi để xem số liệu.")
        return
    ok = data[(data["status"] == "ok") & data["value"].notna()].sort_values("observed_at")
    if ok.empty:
        st.info("Không có giá trị hợp lệ để so với ngưỡng trong khoảng đã chọn.")
        return
    threshold = float(sli["threshold"])
    op = sli["comparator"]
    k = st.columns(4)
    k[0].metric("Mẫu đã đo", fmt_num(len(ok)))
    k[1].metric("Mẫu thiếu", fmt_num(len(data) - len(ok)))
    k[2].metric("Ngưỡng tham chiếu", f"{COMPARATORS.get(op, op)} {threshold:g} {label(ok['unit'].iloc[0])}")
    if op in COMPARATORS:
        meets = ok["value"].le(threshold) if op == "lte" else ok["value"].ge(threshold)
        k[3].metric("Mẫu đạt ngưỡng", f"{fmt_num(100 * meets.mean(), 2)}%")
    fig = go.Figure()
    for i, (key, g) in enumerate(ok.assign(series=ok.apply(tf.series_key, axis=1)).groupby("series")):
        fig.add_scatter(x=g["observed_at"], y=g["value"], mode="lines+markers", name=label(key),
                        marker=dict(size=4), line=dict(width=2, color=SERIES[i % len(SERIES)]))
    far = threshold > 4 * ok["value"].max() >= 0
    if not far or st.checkbox("Mở rộng trục để xem ngưỡng tham chiếu", key=f"slo_rule_{choice}"):
        fig.add_hline(y=threshold, line_dash="dash", line_color="#f0b76a")
    styled(fig, 340, yaxis_title=f"{label(metric)} ({label(ok['unit'].iloc[0])})",
           xaxis_title="Giờ Việt Nam (UTC+7)" if ctx.tz == "Asia/Ho_Chi_Minh" else "Giờ UTC")
    show(fig, key="slo_sli")
    st.caption("Chỉ các mẫu có giá trị đo được dùng để tính tỷ lệ đạt ngưỡng.")


def archive_summary(ctx: PageContext) -> None:
    result = ctx.provider.archive_quality()
    if not guard(result, "Chất lượng toàn kho", ctx.tz, show_provenance=False) or not result.data.days:
        return
    q = result.data
    st.markdown(f"### Toàn bộ {q.day_count} ngày đã thu")
    cols = st.columns(3)
    cols[0].metric("Tổng số mẫu mã–phút", fmt_num(sum(r.minutes for r in q.days)))
    cols[1].metric(f"Giao dịch gần nhất ≤ {q.age_limit:g} giây", fmt_num(100 * q.share("fresh"), 2) + "%")
    cols[2].metric(f"Phút có từ {q.min_trades} giao dịch", fmt_num(100 * q.share("active"), 2) + "%")
    st.caption("Binance và Coinbase · Mỗi mẫu ứng với một mã tại một sàn trong một phút. "
               "Tính từ phút đầu đến phút cuối nhận lệnh của từng mã, gồm cả phút trống. "
               "Ngày đầu và cuối chỉ có dữ liệu một phần.")
    with st.expander("Xem từng ngày và từng sàn"):
        rows = [{"Ngày UTC": r.day, "Sàn": label(r.source), "Số mẫu": r.minutes,
                 "Mẫu đạt độ mới": r.fresh, "Phút có lệnh": r.active,
                 "Tỷ lệ đạt độ mới": fmt_num(100 * r.fresh / r.minutes, 2) + "%",
                 "Tỷ lệ có lệnh": fmt_num(100 * r.active / r.minutes, 2) + "%"} for r in q.days]
        st.dataframe(rows, hide_index=True, width="stretch")


def render(ctx: PageContext) -> None:
    st.markdown("## Mục tiêu độ tin cậy")
    if ctx.is_archive:
        archive_summary(ctx)
    else:
        st.caption("Đối chiếu các chỉ số đo được với ngưỡng trong cấu hình SLO.")
    result = ctx.provider.slo()
    if not guard(result, "Cấu hình SLO", ctx.tz, show_provenance=False):
        return
    frame = slo_table(ctx, result)
    sli_evidence(ctx, frame)
    with st.expander("Cấu hình SLO gốc và kỳ đánh giá tham chiếu", expanded=not ctx.is_archive):
        configuration(ctx, frame, result)


def configuration(ctx: PageContext, frame: pd.DataFrame, result) -> None:
    provenance(result, ctx.tz)
    display = frame.assign(slo=frame["slo"].map(label))
    dataframe(display, hide_index=True, height=38 + 35 * len(frame),
              column_config={
                  "slo": st.column_config.TextColumn("Mục tiêu", width="large"),
                  "target": st.column_config.NumberColumn("Tỷ lệ yêu cầu", format="percent"),
                  "window_days": st.column_config.NumberColumn("Kỳ gốc (ngày)"),
                  "budget_allowance_min": st.column_config.NumberColumn("Thời gian cho phép (phút)", format="%.1f"),
                  "actual": "Kết quả toàn kỳ", "sli": "Điều kiện", "description": "Diễn giải",
                  "pillar": "Nhóm", "schedule": "Lịch theo dõi", "owner": "Phụ trách",
                  "burn_rate_windows": "Chu kỳ cảnh báo",
              })
    st.caption("Thời gian cho phép được quy đổi từ tỷ lệ mục tiêu và độ dài kỳ. "
               "Tỷ lệ trên 12 ngày là số liệu quan sát, chưa đánh giá mức tuân thủ kỳ 14 ngày gốc."
               if ctx.is_archive else "API chưa cung cấp mức tuân thủ toàn kỳ.")


if __name__ == "__main__":
    render(get_ctx())
