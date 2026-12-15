"""Source Trust: C1 trust score per source (GET /sources/trust) and the related C1 evidence."""
from __future__ import annotations

import json

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.charts import show, styled
from streamlit_app.components.data import dataframe
from streamlit_app.components.status import badge_html, guard, provenance
from streamlit_app.components.theme import source_color
from streamlit_app.config import REPO_ROOT
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.utils import transform as tf
from streamlit_app.utils.vi import label
from streamlit_app.utils.timefmt import fmt_ts, to_tz

FORMULA = ("Điểm C1 kết hợp 70% mức đồng thuận và 30% độ ổn định. "
           "Đồng thuận = 1 / (1 + |Z hiệu chỉnh| / 8). Độ ổn định = 1 − xác suất thay đổi theo BOCPD.")


def configured_sources() -> list[str]:
    data = json.loads((REPO_ROOT / "config/symbols.json").read_text(encoding="utf-8"))
    return [k for k in data if not k.startswith("_")]


def current_trust(ctx: PageContext) -> None:
    result = ctx.provider.trust()
    st.markdown("### Điểm tin cậy gần nhất của từng nguồn")
    if not guard(result, "Độ tin cậy", ctx.tz, show_provenance=False,
                 empty_message="Chưa có cảnh báo C1 kèm điểm tin cậy. Nguồn thiếu điểm được để trống."):
        if result.ok:
            provenance(result, ctx.tz)
        return
    provenance(result, ctx.tz)
    scored = {t.source: t for t in result.data}
    expected = configured_sources()
    rows = []
    for source in sorted(set(expected) | set(scored)):
        t = scored.get(source)
        rows.append({"source": source, "trust_score": t.trust_score if t else None,
                     "as_of": to_tz(t.ts, ctx.tz) if t else None,
                     "state": "Đã có điểm" if t else "Chưa có bằng chứng C1"})
    frame = pd.DataFrame(rows)
    cols = st.columns(max(1, len(scored)), gap="small")
    for col, (source, t) in zip(cols, scored.items()):
        with col:
            fig = go.Figure(go.Indicator(mode="gauge+number", value=t.trust_score,
                                         number=dict(valueformat=".3f"),
                                         gauge=dict(axis=dict(range=[0, 1]), bar=dict(color=source_color(source)),
                                                    bgcolor="#1c222b", borderwidth=0),
                                         title=dict(text=f"{label(source)}<br><span style='font-size:11px'>Cập nhật lúc "
                                                         f"{fmt_ts(t.ts, ctx.tz)}</span>")))
            styled(fig, 210, margin=dict(l=24, r=24, t=60, b=10))
            show(fig, key=f"tr_gauge_{source}")
    dataframe(frame, hide_index=True, height=38 + 35 * len(frame),
                 column_config={"trust_score": st.column_config.ProgressColumn("Điểm tin cậy", min_value=0,
                                                                               max_value=1, format="%.3f"),
                                "as_of": st.column_config.DatetimeColumn("Cập nhật lúc", format="YYYY-MM-DD HH:mm:ss")})
    missing = [r["source"] for r in rows if r["state"] != "Đã có điểm"]
    if missing:
        st.caption("Chưa có bằng chứng C1 cho " + ", ".join(map(label, missing)) + ".")
    if "binance" in scored and "coinbase" in scored:
        b, c = scored["binance"].trust_score, scored["coinbase"].trust_score
        st.markdown(f"**Binance và Coinbase** · {b:.3f} và {c:.3f} · Chênh lệch {b - c:+.3f}. "
                    f"Hai điểm lấy từ các cảnh báo lúc {fmt_ts(scored['binance'].ts, ctx.tz)} và "
                    f"{fmt_ts(scored['coinbase'].ts, ctx.tz)}.")
    if ctx.mode == "snapshot":
        st.caption("Trong kịch bản phát lại, một nguồn thực sự có điểm 0 do lệch giá.")


def trend(ctx: PageContext) -> None:
    st.markdown("### Diễn biến trong lần chạy thử")
    caps = ctx.provider.capabilities()
    if caps.get("historical"):
        st.info("Chế độ này chỉ có điểm gần nhất cho từng nguồn.", icon=":material/block:")
        return
    pilots = ctx.provider.pilots()
    if not pilots.ok:
        guard(pilots, "Báo cáo chạy thử", ctx.tz)
        return
    if not pilots.data:
        provenance(pilots, ctx.tz)
        st.info("Chưa có báo cáo thử nghiệm chứa chuỗi điểm tin cậy.", icon=":material/inbox:")
        return
    names = [p.pilot for p in pilots.data]
    pilot = st.selectbox("Báo cáo chạy thử", names, key="tr_pilot")
    series = ctx.provider.historical(pilot=pilot, metric="source_trust_score")
    if not guard(series, "Độ tin cậy lịch sử", ctx.tz, empty_message="Báo cáo này chưa ghi nhận chuỗi điểm tin cậy."):
        return
    frame = pd.DataFrame([{"ts": to_tz(p.ts, ctx.tz), "source": p.source, "scenario": p.scenario, "value": p.value}
                          for p in series.data])
    scenario = st.selectbox("Kịch bản", sorted(frame["scenario"].unique()), format_func=label, key="tr_scenario")
    part = frame[frame["scenario"] == scenario]
    fig = go.Figure()
    for i, (source, g) in enumerate(part.groupby("source")):
        fig.add_scatter(x=g["ts"], y=g["value"], mode="lines+markers", name=source, line_color=source_color(source, i))
    styled(fig, 300, yaxis_range=[0, 1.02], yaxis_title="Điểm tin cậy", xaxis_title="Giờ Việt Nam (UTC+7)" if ctx.tz == "Asia/Ho_Chi_Minh" else "Giờ UTC")
    show(fig, key="tr_trend")


def c1_evidence(ctx: PageContext) -> None:
    st.markdown("### Cảnh báo C1 trong khoảng đã chọn")
    result = ctx.provider.alerts(ctx.window, detector="cross_source_c1")
    if not guard(result, "Cảnh báo C1", ctx.tz,
                 empty_message="Không có cảnh báo C1 trong khoảng đã chọn."):
        return
    frame = tf.alerts_frame(result.data, ctx.tz)
    fig = go.Figure()
    for i, (source, g) in enumerate(frame.groupby("source")):
        fig.add_scatter(x=g["ts"], y=g["score"], mode="markers", name=source,
                        marker=dict(size=9, color=source_color(source, i), symbol="diamond"),
                        text=g["symbol"], hovertemplate="%{x}<br>%{text}<br>Điểm %{y}<extra>" + source + "</extra>")
    styled(fig, 240, yaxis_title="Điểm cảnh báo C1", xaxis_title="Giờ Việt Nam (UTC+7)" if ctx.tz == "Asia/Ho_Chi_Minh" else "Giờ UTC")
    show(fig, key="tr_c1")
    st.caption("Điểm cảnh báo là độ lệch chia cho ngưỡng phát hiện, tối đa 999. "
               "Điểm tin cậy của nguồn dùng công thức riêng ở đầu trang.")
    dataframe(frame, hide_index=True, height=min(38 + 35 * len(frame), 300),
                 column_config={"ts": st.column_config.DatetimeColumn("Thời điểm bất thường", format="YYYY-MM-DD HH:mm")})


def render(ctx: PageContext) -> None:
    st.markdown("## Độ tin cậy của nguồn")
    st.markdown(badge_html("C1 · Đối chiếu liên sàn", "#5794f2", "▣") + " " +
                badge_html("Thang điểm 0–1", "#8b949e"), unsafe_allow_html=True)
    st.caption(FORMULA)
    current_trust(ctx)
    st.divider()
    left, right = st.columns([1, 1], gap="medium")
    with left:
        trend(ctx)
    with right:
        if ctx.provider.capabilities().get("alerts"):
            st.markdown("### Cảnh báo C1 liên quan")
            st.info("Chế độ này không cung cấp lịch sử cảnh báo.", icon=":material/block:")
        else:
            c1_evidence(ctx)
    if ctx.is_archive:
        st.caption("Điểm tin cậy của mỗi sàn lấy từ cảnh báo C1 gần nhất trong toàn bộ kho 12 ngày. "
                   "Biểu đồ cảnh báo chỉ dùng khoảng thời gian đã chọn.")
    elif ctx.mode == "live":
        st.caption("API giám sát tìm điểm C1 gần nhất của từng sàn trong 180 phút vừa qua.")


if __name__ == "__main__":
    render(get_ctx())
