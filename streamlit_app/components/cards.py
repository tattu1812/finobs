"""KPI cards: value + unit + context line + optional state badge; tooltip explains the metric."""
from __future__ import annotations

from dataclasses import dataclass
from html import escape

import streamlit as st

from streamlit_app.components.status import label_badge, status_badge
from streamlit_app.utils.vi import label


@dataclass
class Kpi:
    label: str
    value: str
    unit: str = ""
    context: str = ""
    status: str | None = None        # ok | warn | error | unknown | info
    status_text: str = ""
    data_label: str | None = None    # LIVE / HISTORICAL / ...
    help: str = ""


def kpi_html(k: Kpi) -> str:
    badge = ""
    if k.status:
        badge = status_badge(k.status, label(k.status_text or k.status))
    elif k.data_label:
        badge = label_badge(k.data_label)
    unit = f'<span class="fo-card-unit">{escape(label(k.unit))}</span>' if k.unit else ""
    title = f' title="{escape(k.help)}"' if k.help else ""
    return (f'<div class="fo-card"{title}><div class="fo-card-label"><span>{escape(label(k.label))}</span>{badge}</div>'
            f'<div class="fo-card-value">{escape(label(k.value))}{unit}</div>'
            f'<div class="fo-card-ctx">{escape(label(k.context))}</div></div>')


def kpi_row(kpis: list[Kpi], columns: int | None = None) -> None:
    cols = st.columns(columns or len(kpis), gap="small")
    for col, k in zip(cols, kpis):
        with col:
            st.markdown(kpi_html(k), unsafe_allow_html=True)


def fmt_num(value, digits: int = 0, dash: str = "—") -> str:
    if value is None:
        return dash
    try:
        number = float(value)
    except (TypeError, ValueError):
        return str(value)
    if digits == 0 and number.is_integer():
        return f"{int(number):,}".replace(",", ".")
    return f"{number:,.{digits}f}".translate(str.maketrans(".,", ",."))
