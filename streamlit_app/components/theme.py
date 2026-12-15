"""Colors and CSS. Severity/status colors are always paired with text (never color alone)."""
from __future__ import annotations

import streamlit as st

BG = "#0a0e16"
PANEL = "#111722"
PANEL_2 = "#1c222b"
BORDER = "#242c3c"
TEXT = "#f1f4fb"
MUTED = "#9caac0"
ACCENT = "#aca1ff"

SEVERITY_COLORS = {"critical": "#f2495c", "high": "#ff9830", "medium": "#e0b400", "low": "#5794f2",
                   "info": "#9caac0", None: "#9caac0"}
SEVERITY_ORDER = ["critical", "high", "medium", "low"]
STATUS_COLORS = {"ok": "#39dab0", "warn": "#e0b400", "error": "#f2495c", "unknown": "#9caac0", "info": "#5794f2"}
LABEL_COLORS = {"LIVE": "#39dab0", "HISTORICAL": "#ac83ff", "SYNTHETIC": "#39c5cf", "SNAPSHOT": "#39c5cf",
                "SIMULATED": "#d2a8ff", "STALE": "#e0b400", "DISCONNECTED": "#f2495c", "UNAVAILABLE": "#9caac0"}
# Categorical series colors (sources first: Binance / Coinbase / Kraken / VNStock stay stable everywhere).
SOURCE_COLORS = {"binance": "#f8bc28", "coinbase": "#548aff", "kraken": "#ac83ff", "vnstock": "#39dab0"}
SERIES = ["#548aff", "#f8bc28", "#ac83ff", "#39dab0", "#39c5cf", "#ff9830", "#f2495c", "#9caac0"]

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
  .stApp, [data-testid="stAppViewContainer"] {{ background:{BG}; color:{TEXT}; }}
  [data-testid="stSidebar"] {{ background:#0d131d; border-right:1px solid {BORDER}; }}
  [data-testid="stHeader"] {{ background:transparent; height:2.5rem; }}
  [data-testid="stToolbarActions"],[data-testid="stDecoration"],#MainMenu,footer {{display:none}}
  [data-testid="stSidebarNavLink"] {{border-radius:.65rem;padding:.38rem .7rem}}
  [data-testid="stSidebarNavLink"][aria-current="page"] {{background:#23243d;border-left:3px solid {ACCENT};}}
  [data-testid="stSidebarNavLink"][aria-current="page"] span {{color:#c4bcff}}
  a.fo-link {{color:#c1b9ff;text-decoration:none;display:inline-flex;gap:.4rem;align-items:center;
              font-weight:550;padding:.35rem .55rem;border-radius:8px}}
  .fo-link:hover {{background:#222a3c}}
  .fo-nav {{display:flex;gap:6px;flex-wrap:wrap;align-items:center}}
  .fo-logo {{display:flex;align-items:center;gap:9px}}
  .fo-logo b {{color:#aca1ff;font-weight:700}}
  .fo-live {{width:7px;height:7px;background:#39dab0;border-radius:50%}}
  .fo-header {{padding-top:4px;gap:12px}}
  .fo-meta {{width:100%;padding:12px 0 4px;gap:10px;line-height:1.6}}
  .fo-badge {{border-radius:7px;padding:3px 9px;letter-spacing:0;font-size:12px}}
  .fo-card {{border-radius:14px;padding:14px;min-height:132px}}
  .fo-card .fo-badge {{font-size:11px;padding:2px 6px;align-self:flex-start}}
  .fo-card-label {{min-height:32px}}
  [data-testid="stMainBlockContainer"] {{padding:2rem 3.2% 3rem}}
  [data-testid="stSidebarNav"] ul {{padding-top:1.2rem}}
  [data-testid="stSidebarNavLink"] {{padding-block:4px}}
  [data-testid="stSidebarNav"] {{padding-top:0}}
  @media(min-width:721px) and (max-width:1190px) {{.fo-card-label .fo-badge {{display:none}}}}
  .fo-card-label {{text-transform:none;letter-spacing:0;font-size:14px}}
  [data-testid="stMetric"] {{border:1px solid {BORDER};border-radius:13px;background:{PANEL};padding:12px 16px}}
  [data-testid="stMetricLabel"] p {{color:{MUTED};font-size:13px}}
  [data-testid="stDataFrame"], [data-testid="stPlotlyChart"] {{border-radius:13px;overflow:hidden}}
  [data-testid="stPlotlyChart"] {{background:{PANEL};border:1px solid {BORDER}}}
  [data-testid="stCaptionContainer"] {{color:{MUTED}}}
  .fo-provenance {{font-size:12px;color:{MUTED};margin-top:0}}
  .stApp {{font-family:"Segoe UI",system-ui,sans-serif}}
  .stApp button {{border-radius:9px}}
  @media(max-width:720px) {{
    .fo-sub {{display:none}}
    .fo-header {{gap:6px;margin-bottom:4px}}
    .fo-meta {{font-size:12px;gap:6px;padding:0}}
    .fo-nav {{gap:0;font-size:13px}}
    a.fo-link {{padding:5px 8px}}
    .block-container {{padding:3rem 14px 1rem}}
    .fo-card {{min-height:108px}}
  }}
</style>
"""


def apply_theme() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def severity_color(severity: str | None) -> str:
    return SEVERITY_COLORS.get((severity or "").lower(), SEVERITY_COLORS[None])


def source_color(source: str, index: int = 0) -> str:
    return SOURCE_COLORS.get(source, SERIES[index % len(SERIES)])
