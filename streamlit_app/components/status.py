"""Nhãn hiển thị và trạng thái truy vấn. Luôn phân biệt dữ liệu cũ và luồng hiện tại."""
from __future__ import annotations

from html import escape

import streamlit as st

from streamlit_app.components.theme import LABEL_COLORS, STATUS_COLORS
from streamlit_app.services.api_client import ErrorKind
from streamlit_app.services.data_provider import LABEL_HELP, DataLabel, Result
from streamlit_app.utils.timefmt import fmt_ts

LABEL_GLYPH = {"LIVE": "●", "HISTORICAL": "◆", "SYNTHETIC": "◇", "SNAPSHOT": "◇", "SIMULATED": "△",
               "STALE": "◐", "DISCONNECTED": "✕", "UNAVAILABLE": "○"}
LABELS = {"LIVE": "Trực tiếp", "HISTORICAL": "Lịch sử", "SYNTHETIC": "Dữ liệu mô phỏng", "SNAPSHOT": "Bản lưu",
          "SIMULATED": "Mô phỏng", "STALE": "Chậm cập nhật", "DISCONNECTED": "Mất kết nối", "UNAVAILABLE": "Chưa có"}
STATUS_GLYPH = {"ok": "✓", "warn": "!", "error": "✕", "unknown": "?", "info": "i"}


def badge_html(text: str, color: str, glyph: str = "", title: str = "") -> str:
    t = f' title="{escape(title)}"' if title else ""
    return (f'<span class="fo-badge" style="color:{color};border-color:{color}66;background:{color}14"{t}>'
            f'{escape(glyph)} {escape(text)}</span>')


def label_badge(label: DataLabel | str, suffix: str = "") -> str:
    value = label.value if isinstance(label, DataLabel) else str(label)
    help_text = LABEL_HELP.get(DataLabel(value), "") if value in DataLabel.__members__ else ""
    if suffix.lower() in ("live", "historical", "synthetic_replay", "simulated", "snapshot"):
        suffix = ""
    return badge_html(LABELS.get(value, value) + (f" · {suffix}" if suffix else ""),
                      LABEL_COLORS.get(value, "#8b949e"), LABEL_GLYPH.get(value, ""), help_text)


def status_badge(status: str, text: str) -> str:
    return badge_html(text, STATUS_COLORS.get(status, STATUS_COLORS["unknown"]), STATUS_GLYPH.get(status, ""))


def provenance(result: Result, tz: str = "UTC") -> None:
    parts = [label_badge(result.label)]
    if result.backend:
        engine = {"duckdb": "DuckDB", "trino": "Trino", "report": "Báo cáo", "evidence": "Báo cáo kiểm thử",
                  "config": "Cấu hình", "fixture": "Mẫu", "metric_store": "Kho chỉ số", "prometheus": "Prometheus"}
        parts.append(escape(engine.get(result.backend, str(result.backend))))
    if result.newest_ts:
        parts.append(f"Bản ghi cuối {fmt_ts(result.newest_ts, tz)}")
    if result.latency_ms is not None:
        parts.append(f"{result.latency_ms:.0f} ms")
    st.markdown(f'<div class="fo-provenance" title="{escape(result.origin)}">{" · ".join(parts)}</div>',
                unsafe_allow_html=True)


def guard(result: Result, what: str, tz: str = "UTC", *, empty_message: str | None = None,
          show_provenance: bool = True) -> bool:
    if result.label == DataLabel.UNAVAILABLE:
        st.info(f"**{what}** · {result.note or 'Chưa có dữ liệu trong chế độ đã chọn.'}", icon=":material/info:")
        return False
    if result.error is not None:
        err = result.error
        messages = {
            ErrorKind.NOT_FOUND: "Không tìm thấy bản ghi. Hãy kiểm tra lại khoảng thời gian.",
            ErrorKind.VALIDATION: "Tham số chưa hợp lệ. Hãy kiểm tra bộ lọc và khoảng thời gian.",
            ErrorKind.BAD_PAYLOAD: "Dữ liệu trả về sai cấu trúc. Hãy kiểm tra phiên bản API.",
            ErrorKind.TIMEOUT: "Hết thời gian chờ phản hồi. Hãy chọn khoảng ngắn hơn và tải lại.",
            ErrorKind.SERVICE: "Dịch vụ chưa sẵn sàng hoặc chưa có báo cáo cho ngày đã chọn.",
        }
        message = messages.get(err.kind, "Mất kết nối với dịch vụ. Hãy kiểm tra API rồi tải lại.")
        code = f" (HTTP {err.status})" if err.status else ""
        notify = st.warning if err.kind in (ErrorKind.NOT_FOUND, ErrorKind.VALIDATION) else st.error
        notify(f"**{what}** · {message}{code}", icon=":material/info:")
        return False
    if show_provenance:
        provenance(result, tz)
    if not result.data:
        st.info(empty_message or f"**{what}** · Không có bản ghi phù hợp với khoảng thời gian và bộ lọc.",
                icon=":material/inbox:")
        return False
    if result.label == DataLabel.STALE:
        st.warning("Dữ liệu chậm cập nhật. Hãy kiểm tra thời điểm của bản ghi mới nhất.", icon=":material/history:")
    if result.truncated and result.note:
        st.warning(result.note, icon=":material/content_cut:")
    return True


def unavailable_panel(title: str, reason: str, integration: str | None = None) -> None:
    body = f"**{title}** · {reason}"
    if integration:
        body += f"\n\n{integration}"
    st.info(body, icon=":material/info:")
