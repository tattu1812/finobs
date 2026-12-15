"""Data Quality: per-dimension metric series (GET /metrics) with thresholds, statuses and alerts."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.cards import fmt_num
from streamlit_app.components.charts import select_series, styled
from streamlit_app.components.data import dataframe
from streamlit_app.components.status import badge_html, guard
from streamlit_app.components.theme import SERIES, STATUS_COLORS, severity_color, source_color
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils import transform as tf
from streamlit_app.utils.vi import label
from streamlit_app.utils.timefmt import zone

ALERT_METRIC_ALIASES = {"close_price_1m": {"close_price_1m", "close_price"}}
STATUS_TEXT = {"ok": "Đã đo", "no_data": "Thiếu dữ liệu", "source_unavailable": "Nguồn gián đoạn",
               "insufficient_data": "Chưa đủ mẫu", "error": "Lỗi"}
# Supported dimensions in api.history.SERIES. Other indicators belong to the live metric store.
ARCHIVE_METRICS = {"last_live_trade_age_seconds", "ingest_delay_p95_ms", "trade_count_1m",
                   "close_price_1m", "cross_source_spread_bps"}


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
        fig.add_scatter(x=g["observed_at"], y=g["value"], mode="lines+markers", name=label(key),
                        line=dict(width=1.4, color=color), marker=dict(size=4),
                        hovertemplate="%{x}<br>%{y:.4g} " + label(unit) + "<extra>" + label(key) + "</extra>")
    rule = tf.rule_thresholds().get(metric)
    if rule:
        threshold = rule["threshold"]
        st.caption(f"Cảnh báo mức {label(rule['severity']).lower()} khi chỉ số {rule['op']} {threshold:g} {label(unit)}.")
        far = threshold > 4 * ok["value"].max() >= 0
        if not far or st.checkbox("Mở rộng trục để xem ngưỡng cảnh báo", key=f"dq_rule_{metric}"):
            fig.add_hline(y=threshold, line_dash="dash", line_color="#f0b76a")
    if alerts is not None and alerts.ok and alerts.data:
        names = ALERT_METRIC_ALIASES.get(metric, {metric})
        # Trade metrics use the native pair. Close prices carry standardized pair names.
        pairs = {(src, sym) for src, sym in zip(frame["source"], frame["symbol"])}
        hits = [a for a in alerts.data if a.metric in names and (a.source, a.symbol) in pairs]
        if hits:
            af = tf.alerts_frame(hits, ctx.tz)
            fig.add_scatter(x=af["ts"], y=af["observed"], mode="markers", name="Cảnh báo",
                            marker=dict(symbol="diamond-open", size=7, color=[severity_color(s) for s in af["severity"]],
                                        line=dict(width=1)),
                            text=af["detector"].map(label) + " · " + af["source"].map(label) + " " + af["symbol"],
                            hovertemplate="%{x}<br>%{text}<br>Giá trị %{y}<extra>Cảnh báo</extra>")
    styled(fig, 360, yaxis_title=f"{label(metric)} ({label(unit)})" if unit else label(metric),
           xaxis_title="Giờ Việt Nam (UTC+7)" if ctx.tz == "Asia/Ho_Chi_Minh" else "Giờ UTC")
    fig.update_layout(dragmode="select")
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
        fig.add_bar(y=g["series"].map(label), x=g["n"], name=STATUS_TEXT.get(status, status), orientation="h",
                    marker_color=palette.get(status, "#8b949e"))
    styled(fig, max(160, 26 * counts["series"].nunique() + 80), barmode="stack", xaxis_title="Số mẫu",
           margin=dict(l=170, r=16, t=28, b=36))
    st.plotly_chart(fig, width="stretch", theme=None, key="dq_status", config={"displaylogo": False})


def render(ctx: PageContext) -> None:
    st.markdown("## Chất lượng dữ liệu")
    st.caption("Chọn chỉ số và nguồn để so sánh các mã theo thời gian. Khoảng thiếu được giữ trống.")
    caps = ctx.provider.capabilities()
    if caps.get("metrics"):
        st.info("Chế độ này chưa có các phép đo theo thời gian.", icon=":material/block:")
        if ctx.mode == "historical":
            st.caption("Xem thống kê kiểm thử E2E-2 trong mục Thực nghiệm và kiểm chứng.")
        return
    dims = {k: [m for m in d["metrics"] if not ctx.is_archive or m in ARCHIVE_METRICS]
            for k, d in tf.DIMENSIONS.items()}
    c1, c2, c3, c4 = st.columns([1.5, 2.1, 1.2, 1.2])
    dimension = c1.selectbox("Nhóm chỉ số", [k for k in dims if dims[k]], key="dq_dim", format_func=label)
    metric = c2.selectbox("Chỉ số", dims[dimension], key=f"dq_metric_{dimension}", format_func=label)
    cross = metric == "cross_source_spread_bps"
    sources = ["binance", "coinbase"] if ctx.is_archive else ["binance", "coinbase", "kraken", "vnstock"]
    source = c3.selectbox("Nguồn", [None] if cross else [None, *sources], key=f"dq_source_{cross}",
                          disabled=cross, format_func=lambda v: label(v) if v else "Tất cả")
    std = metric in {"cross_source_spread_bps", "close_price_1m"}
    symbol = c4.text_input("Mã giao dịch", key=f"dq_symbol_{std}",
                           placeholder="BTC/USD" if std else "BTC-USDT").strip().upper() or None
    cat = tf.metric_catalog().get(metric, {})
    dets = tf.detectors_for_metric(metric)
    desc = cat.get("description", "").replace("trade live", "giao dịch").replace("trade ", "giao dịch ")
    st.markdown(f"{badge_html(label(cat.get('pillar')), '#aca1ff')} {desc}", unsafe_allow_html=True)
    if dets:
        st.caption("Bộ phát hiện áp dụng · " + " · ".join(label(d) for d in dets))
    result = ctx.provider.metrics(ctx.window, metric=metric, source=source, symbol=symbol)
    if not guard(result, label(metric), ctx.tz):
        return
    frame = tf.metrics_frame(result.data, ctx.tz)
    alerts = ctx.provider.alerts(ctx.window, source=source) if not caps.get("alerts") else None
    ok_count = int((frame["status"] == "ok").sum())
    k = st.columns(4)
    k[0].metric("Tổng số mẫu", fmt_num(len(frame)))
    k[1].metric("Đo thành công", fmt_num(ok_count))
    k[2].metric("Thiếu giá trị", fmt_num(len(frame) - ok_count),
                help="Giữ trống các phép đo thiếu.")
    k[3].metric("Chuỗi dữ liệu", frame.apply(tf.series_key, axis=1).nunique())
    plot = select_series(frame, key=f"dq_plot_{metric}_{source}_{symbol}")
    if not plot.empty and (plot["status"] == "ok").any():
        selected = series_chart(ctx, plot, metric, alerts)
    else:
        st.info("Hãy chọn chuỗi có giá trị đo được để xem biểu đồ.",
                icon=":material/inbox:")
        selected = []
    if alerts is not None and not alerts.ok and alerts.label != DataLabel.UNAVAILABLE:
        guard(alerts, "Điểm cảnh báo", ctx.tz)
    left, right = st.columns([1, 1], gap="medium")
    with left:
        st.markdown("**Trạng thái của từng chuỗi**")
        status_chart(frame)
    with right:
        st.markdown("**Giá trị gần nhất của từng chuỗi**")
        latest = tf.latest_per_series(frame)
        dataframe(latest[["series", "value", "unit", "status", "observed_at"]], hide_index=True,
                     height=min(38 + 35 * len(latest), 320),
                     column_config={"observed_at": st.column_config.DatetimeColumn("Thời điểm",
                                                                                   format="YYYY-MM-DD HH:mm")})
    st.markdown("**Chi tiết vùng đã chọn**" if selected else "**Chi tiết** · Kéo trên biểu đồ để chọn khoảng thời gian.")
    detail = plot if selected else frame
    if selected:
        sel = pd.to_datetime(pd.Series(selected), errors="coerce").dropna()
        if not sel.empty:
            if sel.dt.tz is not None:  # plotly may send offsets; compare wall-clock time in the display zone
                sel = sel.dt.tz_convert(zone(ctx.tz)).dt.tz_localize(None)
            obs = pd.to_datetime(detail["observed_at"]).dt.tz_localize(None)
            detail = detail[(obs >= sel.min()) & (obs <= sel.max())]
    dataframe(detail.sort_values("observed_at", ascending=False), hide_index=True, height=320,
                 column_config={"observed_at": st.column_config.DatetimeColumn("Thời điểm",
                                                                               format="YYYY-MM-DD HH:mm:ss"),
                                "value": st.column_config.NumberColumn("Giá trị", format="%.6g")})
    st.download_button("Tải CSV", detail.to_csv(index=False).encode("utf-8"), f"finobs-{metric}.csv", "text/csv",
                       key="dq_export")


if __name__ == "__main__":
    render(get_ctx())
