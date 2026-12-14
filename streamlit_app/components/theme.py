"""Colors and CSS. Severity/status colors are always paired with text (never color alone)."""
from __future__ import annotations

import streamlit as st

BG = "#0f1217"
PANEL = "#161b22"
PANEL_2 = "#1c222b"
BORDER = "#2a313c"
TEXT = "#d8dee9"
MUTED = "#8b949e"
ACCENT = "#3d8bfd"

SEVERITY_COLORS = {"critical": "#f2495c", "high": "#ff9830", "medium": "#e0b400", "low": "#5794f2",
                   "info": "#8b949e", None: "#8b949e"}
SEVERITY_ORDER = ["critical", "high", "medium", "low"]
STATUS_COLORS = {"ok": "#3fb950", "warn": "#e0b400", "error": "#f2495c", "unknown": "#8b949e", "info": "#5794f2"}
LABEL_COLORS = {"LIVE": "#3fb950", "HISTORICAL": "#a371f7", "SYNTHETIC": "#39c5cf", "SNAPSHOT": "#39c5cf",
                "SIMULATED": "#d2a8ff", "STALE": "#e0b400", "DISCONNECTED": "#f2495c", "UNAVAILABLE": "#8b949e"}
# Categorical series colors (sources first: Binance / Coinbase / Kraken / VNStock stay stable everywhere).
SOURCE_COLORS = {"binance": "#f0b90b", "coinbase": "#3d8bfd", "kraken": "#a371f7", "vnstock": "#3fb950"}
SERIES = ["#3d8bfd", "#f0b90b", "#a371f7", "#3fb950", "#39c5cf", "#ff9830", "#f2495c", "#8b949e"]

CSS = f"""
<style>
  .block-container {{ padding-top: 2.6rem; padding-bottom: 2rem; max-width: 1680px; }}
  [data-testid="stSidebar"] {{ min-width: 250px; max-width: 280px; }}
  [data-testid="stSidebar"] .block-container {{ padding-top: 1rem; }}
  h1, h2, h3 {{ letter-spacing: -0.01em; }}
  h2 {{ font-size: 1.35rem !important; }}
  h3 {{ font-size: 1.08rem !important; }}
  .fo-header {{ display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:.5rem;
               border-bottom:1px solid {BORDER}; padding-bottom:.55rem; margin-bottom:.8rem; }}
  .fo-title {{ font-size:1.25rem; font-weight:650; color:{TEXT}; }}
  .fo-sub {{ color:{MUTED}; font-size:.85rem; margin-left:.5rem; }}
  .fo-meta {{ display:flex; gap:.45rem; align-items:center; flex-wrap:wrap; color:{MUTED}; font-size:.8rem; }}
  .fo-badge {{ display:inline-flex; align-items:center; gap:.3rem; border-radius:4px; padding:.08rem .45rem;
              font-size:.72rem; font-weight:650; letter-spacing:.03em; border:1px solid; white-space:nowrap; }}
  .fo-card {{ background:{PANEL}; border:1px solid {BORDER}; border-radius:6px; padding:.65rem .8rem;
             height:100%; min-height:104px; }}
  .fo-card-label {{ color:{MUTED}; font-size:.75rem; text-transform:uppercase; letter-spacing:.05em;
                   display:flex; justify-content:space-between; gap:.4rem; }}
  .fo-card-value {{ color:{TEXT}; font-size:1.45rem; font-weight:650; line-height:1.25; margin-top:.2rem;
                   overflow-wrap:anywhere; }}
  .fo-card-unit {{ color:{MUTED}; font-size:.8rem; font-weight:500; margin-left:.25rem; }}
  .fo-card-ctx {{ color:{MUTED}; font-size:.75rem; margin-top:.25rem; line-height:1.3; }}
  .fo-provenance {{ color:{MUTED}; font-size:.74rem; margin:-.2rem 0 .5rem 0; overflow-wrap:anywhere; }}
  .fo-node {{ font-size:.82rem; }}
  .fo-muted {{ color:{MUTED}; }}
  div[data-testid="stMetricValue"] {{ font-size: 1.4rem; }}
  [data-testid="stDataFrame"] {{ border:1px solid {BORDER}; border-radius:6px; }}
</style>
"""


def apply_theme() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def severity_color(severity: str | None) -> str:
    return SEVERITY_COLORS.get((severity or "").lower(), SEVERITY_COLORS[None])


def source_color(source: str, index: int = 0) -> str:
    return SOURCE_COLORS.get(source, SERIES[index % len(SERIES)])
