"""Market Data: Gold 1-minute OHLCV per source (GET /ohlcv), divergence, gaps and Cảnh báo C1s."""
from __future__ import annotations

import pandas as pd
import streamlit as st
from plotly.subplots import make_subplots

from streamlit_app.components.cards import fmt_num
from streamlit_app.components.charts import show, styled
from streamlit_app.components.data import dataframe
from streamlit_app.components.status import guard
from streamlit_app.components.theme import source_color
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils import transform as tf
from streamlit_app.utils.vi import label

SYMBOLS = ["BTC/USD", "ETH/USD", "SOL/USD", "XRP/USD"]


def _shade_gaps(fig, gaps: pd.DataFrame, rows: int = 1) -> None:
    for g in gaps.itertuples():
        for r in range(1, rows + 1):
            fig.add_vrect(x0=g.gap_start, x1=g.gap_end + pd.Timedelta(minutes=1), fillcolor="#f2495c",
                          opacity=0.08, line_width=0, row=r, col=1)


def candles(ctx, frame: pd.DataFrame, gaps: pd.DataFrame, source: str) -> None:
    part = frame[frame["source"] == source]
    has_volume = part["volume"].notna().any()
    fig = make_subplots(rows=2 if has_volume else 1, cols=1, shared_xaxes=True, vertical_spacing=0.04,
                        row_heights=[0.72, 0.28] if has_volume else [1.0])
    hints = [f"{r.minute:%d/%m · %H:%M}<br>Mở cửa {r.open}<br>Cao nhất {r.high}"
             f"<br>Thấp nhất {r.low}<br>Đóng cửa {r.close}" for r in part.itertuples()]
    fig.add_candlestick(hoverinfo="text", text=hints, x=part["minute"], open=part["open"], high=part["high"], low=part["low"], close=part["close"],
                        name=source, increasing_line_color="#39dab0", decreasing_line_color="#ff7189", row=1, col=1)
    if has_volume:
        fig.add_bar(x=part["minute"], y=part["volume"], name="Khối lượng tài sản cơ sở", marker_color="#5794f2",
                    row=2, col=1)
    _shade_gaps(fig, gaps[gaps["source"] == source], 2 if has_volume else 1)
    styled(fig, 420 if has_volume else 330, showlegend=False, xaxis_rangeslider_visible=False)
    fig.update_yaxes(title_text=f"Giá ({part['symbol_canonical'].iloc[0]})", row=1, col=1)
    if has_volume:
        fig.update_yaxes(title_text="Khối lượng", row=2, col=1)
    show(fig, key=f"md_candle_{source}")
    if not has_volume:
        st.caption("Tập dữ liệu này không ghi nhận khối lượng.")


def render(ctx: PageContext) -> None:
    st.markdown("## Dữ liệu thị trường")
    if ctx.is_archive:
        st.caption("Nến một phút từ tầng Gold của kho 12 ngày. So sánh Binance và Coinbase theo cùng một tài sản.")
        st.link_button("Xem giá trực tiếp của bốn nguồn", "/?view=live", icon=":material/open_in_new:")
    elif ctx.mode == "snapshot":
        st.caption("Nến một phút tổng hợp từ giao dịch mô phỏng theo kịch bản kiểm thử.")
    else:
        st.caption("Nến một phút từ tầng Gold. Các bảng thử nghiệm có thể chứa cả bản ghi đã phát lại và dữ liệu mô phỏng.")
    caps = ctx.provider.capabilities()
    if caps.get("ohlcv"):
        st.info("Chế độ này không cung cấp dữ liệu nến.", icon=":material/block:")
        return
    c1, c2 = st.columns([1, 2])
    symbol = c1.selectbox("Tài sản", SYMBOLS + (["ADA/USD", "ALGO/USD", "DOGE/USD"] if ctx.is_archive else []), key="md_symbol",
                          help="BTCUSDT trên Binance và BTC-USD trên Coinbase được ghép theo mã chuẩn BTC/USD.")
    result = ctx.provider.ohlcv(ctx.window, symbol_std=symbol)
    if not guard(result, f"OHLCV {symbol}", ctx.tz,
                 empty_message=f"Không có nến {symbol} trong khoảng đã chọn. Hãy đổi thời gian hoặc mã."):
        return
    frame = tf.ohlcv_frame(result.data, ctx.tz)
    sources = sorted(frame["source"].unique())
    chosen = c2.multiselect("Nguồn", sources, format_func=label, placeholder="Chọn sàn", default=sources, key=f"md_sources_{symbol}")
    frame = frame[frame["source"].isin(chosen)]
    if frame.empty:
        st.info("Hãy chọn ít nhất một nguồn.")
        return
    gaps = tf.missing_minutes(frame, ctx.window.start, ctx.window.end)
    k = st.columns(4)
    k[0].metric("Số nến", fmt_num(len(frame)))
    k[1].metric("Số nguồn", len(chosen))
    k[2].metric("Tổng giao dịch", fmt_num(frame["trade_count"].sum()))
    k[3].metric("Phút thiếu nến", int(gaps["minutes"].sum()) if not gaps.empty else 0,
                help="Cộng số phút thiếu giữa nến đầu và nến cuối của từng nguồn.")
    tabs = st.tabs([f"Nến · {label(s)}" for s in chosen])
    for tab, source in zip(tabs, chosen):
        with tab:
            candles(ctx, frame, gaps, source)

    st.markdown("### So sánh giá và độ lệch giữa các sàn")
    div = tf.divergence_bps(frame)
    fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.06, row_heights=[0.55, 0.45],
                        subplot_titles=("Giá đóng cửa theo nguồn", "Độ lệch so với trung vị liên sàn (bps)"))
    for i, source in enumerate(chosen):
        part = frame[frame["source"] == source]
        fig.add_scatter(x=part["minute"], y=part["close"], mode="lines", name=source,
                        line=dict(color=source_color(source, i), width=1.6), row=1, col=1, legendgroup=source)
        dpart = div[div["source"] == source]
        fig.add_scatter(x=dpart["minute"], y=dpart["divergence_bps"], mode="lines", name=f"Độ lệch {label(source)}",
                        line=dict(color=source_color(source, i), width=1.2, dash="dot"), row=2, col=1,
                        legendgroup=source, showlegend=False)
    alerts = ctx.provider.alerts(ctx.window, detector="cross_source_c1")
    base = symbol.split("/")[0]
    if alerts.ok and alerts.data:
        hits = [a for a in alerts.data if base in a.symbol and a.source in chosen]
        if hits:
            af = tf.alerts_frame(hits, ctx.tz)
            fig.add_scatter(x=af["ts"], y=[0] * len(af), mode="markers", name="Cảnh báo C1", row=2, col=1,
                            marker=dict(symbol="x", size=11, color="#f2495c"), text=af["source"],
                            hovertemplate="%{x}<br>Cảnh báo C1 trên %{text}<extra></extra>")
    _shade_gaps(fig, gaps, 2)
    styled(fig, 520)
    fig.update_yaxes(title_text="Giá đóng cửa", row=1, col=1)
    fig.update_yaxes(title_text="bps", row=2, col=1)
    show(fig, key="md_divergence")
    st.caption("Khi giá trên hai sàn cùng biến động, độ lệch so với trung vị thường nhỏ. "
               "C1 tìm các sàn có giá lệch bất thường. Giá USDT và USD được giữ nguyên đơn vị gốc. "
               "Vùng đỏ đánh dấu các phút thiếu nến.")
    if not alerts.ok and alerts.label != DataLabel.UNAVAILABLE:
        guard(alerts, "Điểm cảnh báo C1", ctx.tz)
    if not gaps.empty:
        with st.expander(f"Khoảng thiếu nến ({len(gaps)})"):
            dataframe(gaps, hide_index=True)
    with st.expander("Bảng nến và xuất dữ liệu"):
        dataframe(frame, hide_index=True, height=300,
                     column_config={"minute": st.column_config.DatetimeColumn("Phút", format="YYYY-MM-DD HH:mm")})
        st.download_button("Tải CSV", frame.to_csv(index=False).encode("utf-8"),
                           f"finobs-ohlcv-{base}.csv", "text/csv", key="md_export")


if __name__ == "__main__":
    render(get_ctx())
