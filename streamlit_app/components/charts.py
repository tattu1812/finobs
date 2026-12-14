"""Plotly defaults for the dark theme (thin grid, readable ticks, unified hover)."""
from __future__ import annotations

import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.theme import BORDER, MUTED, PANEL, TEXT

BASE_LAYOUT = dict(
    paper_bgcolor=PANEL, plot_bgcolor=PANEL,
    font=dict(color=TEXT, size=12, family="Inter, Segoe UI, sans-serif"),
    margin=dict(l=48, r=16, t=36, b=36),
    xaxis=dict(gridcolor=BORDER, zerolinecolor=BORDER, linecolor=BORDER, tickfont=dict(color=MUTED)),
    yaxis=dict(gridcolor=BORDER, zerolinecolor=BORDER, linecolor=BORDER, tickfont=dict(color=MUTED)),
    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1, font=dict(size=11),
                bgcolor="rgba(0,0,0,0)"),
    hoverlabel=dict(bgcolor="#1c222b", bordercolor=BORDER, font=dict(color=TEXT)),
    title=dict(font=dict(size=13, color=TEXT), x=0, xanchor="left"),
)


def styled(fig: go.Figure, height: int = 300, title: str | None = None, **layout) -> go.Figure:
    fig.update_layout(**BASE_LAYOUT)
    fig.update_layout(height=height, **({"title_text": title} if title else {}), **layout)
    fig.update_xaxes(gridcolor=BORDER, zerolinecolor=BORDER, linecolor=BORDER, automargin=True)
    fig.update_yaxes(gridcolor=BORDER, zerolinecolor=BORDER, linecolor=BORDER, automargin=True)
    return fig


def show(fig: go.Figure, key: str | None = None) -> None:
    st.plotly_chart(fig, width="stretch", theme=None, config={"displaylogo": False, "responsive": True}, key=key)
