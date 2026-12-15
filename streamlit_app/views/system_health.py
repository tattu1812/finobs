"""Hệ thống và cài đặt: connection, endpoint availability, cache, versions. No secrets are displayed."""
from __future__ import annotations

import platform
import subprocess
from datetime import timedelta
from functools import lru_cache

import pandas as pd
import plotly
import streamlit as st

from streamlit_app.components.data import dataframe
from streamlit_app.components.status import guard, label_badge
from streamlit_app.config import REPO_ROOT, redact_url
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services import runtime
from streamlit_app.services.api_client import normalize_params
from streamlit_app.services.data_provider import LABEL_HELP, DataLabel
from streamlit_app.utils.vi import label
from streamlit_app.utils.timefmt import fmt_ts

# (path, needs window, description). Probes use limit=1 so they stay cheap.
ENDPOINTS = [
    ("/health", False, "Kết nối API"), ("/incidents", False, "Sự cố trong 180 phút gần nhất"),
    ("/sources/trust", False, "Độ tin cậy C1 theo nguồn"), ("/slo", False, "Cấu hình SLO"),
    ("/metrics", True, "Các điểm đo"), ("/alerts", True, "Lịch sử cảnh báo"),
    ("/layers/stats", True, "Số dòng theo tầng"), ("/ohlcv", True, "Nến giá Gold"),
    ("/pipeline/health", False, "Số liệu Prometheus"), ("/pilots", False, "Báo cáo thử nghiệm"),
    ("/historical", False, "Chuỗi chỉ số lịch sử"), ("/historical/scenarios", False, "Kịch bản kiểm thử đã lưu"),
]


@lru_cache(maxsize=1)
def git_version() -> dict[str, str]:
    def run(*args):
        try:
            return subprocess.run(["git", *args], cwd=REPO_ROOT, capture_output=True, encoding="utf-8", timeout=5,
                                  check=False).stdout.strip() or "—"
        except (OSError, subprocess.SubprocessError):
            return "—"
    return {"commit": run("rev-parse", "--short", "HEAD"), "branch": run("rev-parse", "--abbrev-ref", "HEAD"),
            "describe": run("describe", "--tags", "--always")}


def validate_url(url: str) -> str | None:
    url = url.strip()
    if not url:
        return None
    if not url.startswith(("http://", "https://")):
        return "Dùng địa chỉ bắt đầu bằng http:// hoặc https://."
    if "@" in url.split("//", 1)[1].split("/", 1)[0]:
        return "Vui lòng bỏ thông tin đăng nhập khỏi địa chỉ."
    return None


def probe(ctx: PageContext) -> pd.DataFrame:
    fetcher = getattr(ctx.provider, "fetcher", None) or getattr(getattr(ctx.provider, "reports_api", None),
                                                                 "fetcher", None)
    rows = []
    window = {"start": ctx.window.start, "end": min(ctx.window.end, ctx.window.start + timedelta(hours=24))}
    for path, windowed, what in ENDPOINTS:
        if ctx.is_archive:
            if path == "/pipeline/health":
                rows.append({"endpoint": path, "purpose": what, "result": "Chỉ dùng khi giám sát trực tiếp",
                             "detail": "Kho lịch sử không lưu trạng thái tiến trình."})
                continue
            if path == "/incidents":
                windowed, what = True, "Sự cố theo thời gian đã chọn"
        if fetcher is None:
            rows.append({"endpoint": path, "purpose": what, "http": None, "result": "Chưa kiểm tra", "latency_ms": None,
                         "mode": None, "detail": "Chế độ này không có kết nối API"})
            continue
        params = {"limit": 1} if path not in ("/health", "/incidents", "/sources/trust", "/slo") else {}
        if windowed:
            params.update(window)
        if ctx.is_archive and path == "/layers/stats":
            params["rollup"] = True
        resp = fetcher.get(path, normalize_params(params))
        data = resp.data if isinstance(resp.data, dict) else {}
        rows.append({"endpoint": path, "purpose": what, "http": resp.status,
                     "result": "Sẵn sàng" if resp.ok else "Không thành công",
                     "latency_ms": resp.latency_ms, "mode": data.get("mode") or "—",
                     "detail": ("Kiểm tra dịch vụ và khoảng đã chọn" if resp.error else
                                f"{data.get('backend')}" if data.get("backend") else "")})
    return pd.DataFrame(rows)


def render(ctx: PageContext) -> None:
    st.markdown("## Hệ thống và cài đặt")
    s = ctx.settings
    health = ctx.provider.health()
    left, right = st.columns([1, 1], gap="medium")
    with left:
        st.markdown("### Kết nối")
        if guard(health, "Kết nối API", ctx.tz):
            c1, c2 = st.columns(2)
            c1.metric("Trạng thái API", label(health.data.status))
            c2.metric("Thời gian phản hồi", f"{health.latency_ms:.0f} ms" if health.latency_ms is not None else "—")
            st.caption(f"{label(health.data.mode)} · {health.data.backend or '—'} · "
                       f"Cập nhật lúc {fmt_ts(health.fetched_at, ctx.tz)}")
        st.markdown("### Cấu hình hiện tại")
        dataframe(pd.DataFrame([
            {"setting": "Chế độ dữ liệu", "value": label(health.data.mode if health.ok else ctx.mode), "env": "FINOBS_DASHBOARD_MODE"},
            {"setting": "Địa chỉ API", "value": redact_url(st.session_state.get("api_url_override") or s.live_url),
             "env": "Phiên trình duyệt" if st.session_state.get("api_url_override") else "FINOBS_API_URL"},
            {"setting": "Thời gian chờ HTTP", "value": f"{s.timeout_s:g} s", "env": "FINOBS_HTTP_TIMEOUT_S"},
            {"setting": "Số lần thử lại khi lỗi tạm thời", "value": str(s.retries), "env": "FINOBS_HTTP_RETRIES"},
            {"setting": "Thời gian lưu đệm", "value": f"{s.cache_ttl_s} s", "env": "FINOBS_CACHE_TTL_S"},
            {"setting": "Ngưỡng dữ liệu cũ", "value": f"{s.stale_after_s} s", "env": "FINOBS_STALE_AFTER_S"},
            {"setting": "Số dòng tối đa mỗi truy vấn", "value": str(s.max_rows), "env": "FINOBS_MAX_ROWS"},
            {"setting": "Múi giờ hiển thị", "value": ctx.tz, "env": "FINOBS_DASHBOARD_TZ"},
            {"setting": "Thư mục bằng chứng", "value": str(s.evidence_dir.relative_to(REPO_ROOT))
             if s.evidence_dir.is_relative_to(REPO_ROOT) else str(s.evidence_dir), "env": "FINOBS_EVIDENCE_DIR"},
            {"setting": "Khoảng thời gian", "value": f"{ctx.window_label} · {fmt_ts(ctx.window.start, ctx.tz)} → "
                                                f"{fmt_ts(ctx.window.end, ctx.tz)}", "env": "Thanh bên"},
        ]), hide_index=True)
        with st.form("api_url_form", border=False):
            url = st.text_input("Địa chỉ API cho phiên này", value=st.session_state.get("api_url_override") or "",
                                placeholder=redact_url(s.live_url),
                                help="Chỉ nhận địa chỉ HTTP hoặc HTTPS không chứa thông tin đăng nhập.")
            if st.form_submit_button("Áp dụng địa chỉ"):
                error = validate_url(url)
                if error:
                    st.error(error)
                else:
                    st.session_state["api_url_override"] = url.strip().rstrip("/") or None
                    st.session_state["selected_incident"] = None
                    st.rerun()
        c1, c2 = st.columns(2)
        if c1.button("Xóa bộ nhớ đệm API", icon=":material/delete_sweep:"):
            runtime.clear_cache()
            st.success("Đã xóa phản hồi API lưu tạm.")
        auto = st.session_state.get("auto_refresh")
        c2.caption(f"Tự làm mới · {'mỗi ' + str(st.session_state.get('refresh_interval')) + ' giây' if auto else 'tắt'}")
    with right:
        st.markdown("### Phiên bản")
        v = git_version()
        dataframe(pd.DataFrame([
            {"item": "Mã commit", "value": v["commit"]}, {"item": "Nhánh", "value": v["branch"]},
            {"item": "Phiên bản Git", "value": v["describe"]}, {"item": "Streamlit", "value": st.__version__},
            {"item": "Plotly", "value": plotly.__version__}, {"item": "pandas", "value": pd.__version__},
            {"item": "Python", "value": platform.python_version()},
        ]), hide_index=True)
        st.markdown("### Nhãn dữ liệu")
        st.markdown("\n".join(f"- {label_badge(kind)} {LABEL_HELP[kind]}" for kind in DataLabel),
                    unsafe_allow_html=True)
    st.markdown("### Kiểm tra kết nối API")
    st.caption("Kiểm tra theo khoảng thời gian đã chọn. Mỗi truy vấn có phân trang chỉ lấy một dòng.")
    if not st.button("Kiểm tra các kết nối", icon=":material/network_check:", key="sys_probe"):
        return
    frame = probe(ctx)
    dataframe(frame, hide_index=True, height=38 + 35 * len(frame),
                 column_config={"latency_ms": st.column_config.NumberColumn("Độ trễ (ms)", format="%.0f")})


if __name__ == "__main__":
    render(get_ctx())
