"""Plotly defaults and the shared time series picker for the classic dashboard."""
from __future__ import annotations

from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.theme import ACCENT, BORDER, MUTED, PANEL, PANEL_2, SERIES, SOURCE_COLORS, TEXT
from streamlit_app.utils.transform import series_key
from streamlit_app.utils.vi import label

BASE_LAYOUT = dict(
    paper_bgcolor=PANEL, plot_bgcolor=PANEL, colorway=SERIES, separators=",.",
    font=dict(color=TEXT, size=12, family="Segoe UI, Inter, sans-serif"),
    margin=dict(l=40, r=24, t=38, b=38),
    legend=dict(orientation="h", yanchor="bottom", y=1.04, xanchor="left", x=0,
                font=dict(size=12), bgcolor="rgba(0,0,0,0)", maxheight=0.25),
    hoverlabel=dict(bgcolor=PANEL_2, bordercolor=BORDER, font=dict(color=TEXT), namelength=-1),
    title=dict(font=dict(size=14, color=TEXT), x=0, xanchor="left"),
)
AXIS = dict(gridcolor=BORDER, zerolinecolor=BORDER, linecolor=BORDER, automargin=True,
            tickfont=dict(color=MUTED, size=11), title_font=dict(color=MUTED, size=12), title_standoff=10)


def select_series(frame: pd.DataFrame, key: str) -> pd.DataFrame:
    """Pick comparable BTC pairs first. Keep every observation in each selected series, including gaps."""
    if frame.empty:
        return frame
    series = frame.apply(series_key, axis=1)
    names = sorted(series.unique())
    if len(names) <= 1:
        return frame
    available = sorted(series[frame["status"] == "ok"].unique()) or names
    btc = [s for s in available if any(p in ("BTC", "BTC/USD", "BTC-USD", "BTC-USDT", "BTCUSDT")
                                      for p in s.split(" · "))]
    # Streamlit preserves keyed multi-selects across reruns. Drop obsolete choices after a filter change.
    prior = st.session_state.get(key)
    if prior and any(s not in names for s in prior):
        st.session_state.pop(key)
    choices = st.multiselect(
        "Chuỗi hiển thị trên biểu đồ", names, default=btc or available[:4], key=key, format_func=label,
        placeholder="Chọn một hoặc nhiều chuỗi",
        help="Có thể so sánh nhiều sàn hoặc mã. Chọn ít chuỗi để dễ đọc từng đường.",
    )
    return frame[series.isin(choices)]


def styled(fig: go.Figure, height: int = 300, title: str | None = None, **layout) -> go.Figure:
    fig.update_layout(**BASE_LAYOUT)
    fig.update_layout(height=height, **({"title_text": title} if title else {}), **layout)
    fig.update_xaxes(**AXIS)
    fig.update_yaxes(**AXIS)
    # Match the market dashboard when comparing exchanges. For multiple assets
    # on one exchange, preserve the distinct series colors assigned by the view.
    lines = [trace for trace in fig.data if trace.type == "scatter" and "lines" in (trace.mode or "") and trace.name]
    sources = [trace.name.partition(" · ")[0].lower() for trace in lines]
    if len(set(sources)) == len(sources):
        for trace, source in zip(lines, sources):
            if source in SOURCE_COLORS:
                trace.line.color = SOURCE_COLORS[source]
    for trace in fig.data:
        if trace.name:
            trace.name = label(trace.name)
        if trace.type == "candlestick" and not trace.hovertemplate:
            trace.hovertemplate = ("Mở cửa %{open}<br>Cao nhất %{high}<br>Thấp nhất %{low}<br>"
                                   "Đóng cửa %{close}<extra>%{fullData.name}</extra>")
    for axis in fig.select_xaxes():
        if axis.title.text:
            axis.title.text = axis.title.text.replace("Asia/Ho_Chi_Minh", "giờ Việt Nam")
    for trace in fig.data:
        x = getattr(trace, "x", None)
        if x is None or not len(x):
            continue
        if isinstance(x[0], datetime) or getattr(getattr(x, "dtype", None), "kind", "") == "M":
            fig.update_xaxes(tickformat="%H:%M\n%d/%m", hoverformat="%d/%m/%Y · %H:%M:%S", nticks=8)
            fig.update_layout(hovermode="closest" if len(lines) > 6 else "x unified", hoverdistance=24)
            fig.update_xaxes(spikecolor=ACCENT, spikethickness=1)
            break
    return fig


def show(fig: go.Figure, key: str | None = None) -> None:
    st.plotly_chart(fig, width="stretch", theme=None, config={"displaylogo": False, "responsive": True}, key=key)
