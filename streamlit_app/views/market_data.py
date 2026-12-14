"""Market Data: Gold 1-minute OHLCV per source (GET /ohlcv), divergence, gaps and C1 alerts."""
from __future__ import annotations

import pandas as pd
import streamlit as st
from plotly.subplots import make_subplots

from streamlit_app.components.charts import show, styled
from streamlit_app.components.status import guard
from streamlit_app.components.theme import source_color
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils import transform as tf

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
    fig.add_candlestick(x=part["minute"], open=part["open"], high=part["high"], low=part["low"], close=part["close"],
                        name=source, increasing_line_color="#3fb950", decreasing_line_color="#f2495c", row=1, col=1)
    if has_volume:
        fig.add_bar(x=part["minute"], y=part["volume"], name="volume (base asset)", marker_color="#5794f2",
                    row=2, col=1)
    _shade_gaps(fig, gaps[gaps["source"] == source], 2 if has_volume else 1)
    styled(fig, 420 if has_volume else 330, showlegend=False, xaxis_rangeslider_visible=False)
    fig.update_yaxes(title_text=f"price ({part['symbol_canonical'].iloc[0]})", row=1, col=1)
    if has_volume:
        fig.update_yaxes(title_text="volume", row=2, col=1)
    show(fig, key=f"md_candle_{source}")
    if not has_volume:
        st.caption("No volume in this data (the synthetic replay fixture has no trade size).")


def render(ctx: PageContext) -> None:
    st.markdown("## Market Data")
    if ctx.mode == "snapshot":
        st.caption("Snapshot mode: 1-minute bars aggregated by the dashboard from the API's synthetic replay "
                   "trades (api/replay.py). Not market data.")
    else:
        st.caption("Gold `ohlcv_1m` read through Trino. Tables may hold replayed history and synthetic test runs "
                   "(contract): the label shows the query mode, not the origin of the trades.")
    caps = ctx.provider.capabilities()
    if caps.get("ohlcv"):
        st.info(f"OHLCV unavailable in this mode. {caps['ohlcv']}", icon=":material/block:")
        return
    c1, c2 = st.columns([1, 2])
    symbol = c1.selectbox("Asset (symbol_std)", SYMBOLS, key="md_symbol",
                          help="Contract: Binance BTCUSDT and Coinbase BTC-USD share symbol_std BTC/USD.")
    result = ctx.provider.ohlcv(ctx.window, symbol_std=symbol)
    if not guard(result, f"OHLCV {symbol}", ctx.tz,
                 empty_message=f"No Gold candle for {symbol} in the selected window. Live mode: try the E2E-2 "
                               "window button in the sidebar."):
        return
    frame = tf.ohlcv_frame(result.data, ctx.tz)
    sources = sorted(frame["source"].unique())
    chosen = c2.multiselect("Sources", sources, default=sources, key=f"md_sources_{symbol}")
    frame = frame[frame["source"].isin(chosen)]
    if frame.empty:
        st.info("Select at least one source.")
        return
    gaps = tf.missing_minutes(frame, ctx.window.start, ctx.window.end)
    k = st.columns(4)
    k[0].metric("Candles", f"{len(frame):,}")
    k[1].metric("Sources", len(chosen))
    k[2].metric("Trades in candles", f"{int(frame['trade_count'].sum()):,}")
    k[3].metric("Missing minutes", int(gaps["minutes"].sum()) if not gaps.empty else 0,
                help="Minutes without a candle between a source's first and last candle in the window.")
    tabs = st.tabs([f"Candles · {s}" for s in chosen])
    for tab, source in zip(tabs, chosen):
        with tab:
            candles(ctx, frame, gaps, source)

    st.markdown("### Source comparison and divergence")
    div = tf.divergence_bps(frame)
    fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.06, row_heights=[0.55, 0.45],
                        subplot_titles=("Close by source", "Deviation from the cross-source median close (bps)"))
    for i, source in enumerate(chosen):
        part = frame[frame["source"] == source]
        fig.add_scatter(x=part["minute"], y=part["close"], mode="lines", name=source,
                        line=dict(color=source_color(source, i), width=1.6), row=1, col=1, legendgroup=source)
        dpart = div[div["source"] == source]
        fig.add_scatter(x=dpart["minute"], y=dpart["divergence_bps"], mode="lines", name=f"{source} deviation",
                        line=dict(color=source_color(source, i), width=1.2, dash="dot"), row=2, col=1,
                        legendgroup=source, showlegend=False)
    alerts = ctx.provider.alerts(ctx.window, detector="cross_source_c1")
    base = symbol.split("/")[0]
    if alerts.ok and alerts.data:
        hits = [a for a in alerts.data if base in a.symbol and a.source in chosen]
        if hits:
            af = tf.alerts_frame(hits, ctx.tz)
            fig.add_scatter(x=af["ts"], y=[0] * len(af), mode="markers", name="C1 alert", row=2, col=1,
                            marker=dict(symbol="x", size=11, color="#f2495c"), text=af["source"],
                            hovertemplate="%{x}<br>C1 alert on %{text}<extra></extra>")
    _shade_gaps(fig, gaps, 2)
    styled(fig, 520)
    fig.update_yaxes(title_text="close", row=1, col=1)
    fig.update_yaxes(title_text="bps", row=2, col=1)
    show(fig, key="md_divergence")
    st.caption("Market move vs data error: a move that all sources share shifts the median and leaves deviations "
               "near zero; a single source drifting away from the median is what C1 checks (with a market-event "
               "filter). Quote currencies are compared as stored — Binance USDT vs USD venues include the USDT/USD "
               "basis; no conversion is applied. Red bands = minutes with no candle.")
    if not alerts.ok and alerts.label != DataLabel.UNAVAILABLE:
        guard(alerts, "C1 alert markers", ctx.tz)
    if not gaps.empty:
        with st.expander(f"Missing-minute ranges ({len(gaps)})"):
            st.dataframe(gaps, hide_index=True)
    with st.expander("Candle table / export"):
        st.dataframe(frame, hide_index=True, height=300,
                     column_config={"minute": st.column_config.DatetimeColumn("minute", format="YYYY-MM-DD HH:mm")})
        st.download_button("Export CSV", frame.to_csv(index=False).encode("utf-8"),
                           f"finobs-ohlcv-{base}.csv", "text/csv", key="md_export")


if __name__ == "__main__":
    render(get_ctx())
