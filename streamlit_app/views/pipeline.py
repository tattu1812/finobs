"""Pipeline Monitoring: static topology, measured component state, stream gauges, layer reconciliation."""
from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.cards import fmt_num
from streamlit_app.components.charts import show, styled
from streamlit_app.components.pipeline_model import NODES, STATE_STYLE, NodeState, measure, topology_dot
from streamlit_app.components.data import dataframe
from streamlit_app.components.status import badge_html, guard, label_badge
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services import evidence
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils import transform as tf
from streamlit_app.utils.timefmt import fmt_ts, humanize_seconds

TIMESTAMP_GAUGES = {"finobs_stream_last_progress_timestamp_seconds": "Cập nhật luồng gần nhất",
                    "finobs_detector_last_run_timestamp_seconds": "Lần phát hiện gần nhất",
                    "finobs_gold_last_minute_timestamp_seconds": "Phút Gold mới nhất"}
STREAM_GAUGES = {"finobs_stream_offsets_behind_latest": "Khoảng cách vị trí đọc Spark",
                 "finobs_stream_batch_duration_ms": "Thời gian xử lý lô (ms)",
                 "finobs_stream_processed_rows_per_second": "Số dòng xử lý/giây"}
# E2E-2 container names -> topology nodes (evidence/service-health.json)
CONTAINER_NODES = {"kafka": "kafka", "iceberg-rest": "iceberg", "trino": "trino", "bronze-stream": "bronze_job",
                   "silver-gold": "silver_job", "metrics-postgres": "metric_store", "metrics-collector": "collector",
                   "detector-runner": "detector", "prometheus": "prometheus", "alertmanager": "alertmanager"}


def live_states(ctx, gauges, layers, metrics, health, incidents) -> dict[str, NodeState]:
    return measure(gauges.data if gauges.ok else None,
                   trino_ok=None if layers.label == DataLabel.UNAVAILABLE else layers.ok,
                   metric_store_ok=None if metrics.label == DataLabel.UNAVAILABLE else metrics.ok,
                   incidents_ok=incidents.ok, api_ok=health.ok if ctx.mode != "historical" else None)


def historical_states() -> dict[str, NodeState]:
    states = {node: NodeState() for node in NODES}
    data = evidence.read("e2e-2/service-health.json")
    for name, info in data.get("services", {}).items():
        node = CONTAINER_NODES.get(name)
        if node:
            states[node] = NodeState("up" if info.get("ok") else "down",
                                     f"Dịch vụ E2E-2 · {name} · {info.get('container')} {info.get('probe', '')}")
    return states


def topology(ctx, states) -> None:
    st.markdown("### Sơ đồ và trạng thái đo được")
    st.graphviz_chart(topology_dot(states), width="stretch")
    legend = " ".join(badge_html(text, color) for color, text in STATE_STYLE.values())
    st.markdown(f"{legend}", unsafe_allow_html=True)
    st.caption("Mũi tên thể hiện đường đi của dữ liệu theo cấu hình. Trạng thái từng thành phần được đo riêng. "
               "Luồng thử nghiệm Kafka sử dụng các chủ đề mô phỏng, độc lập với bảng giá trực tiếp.")
    rows = [{"component": NODES[n][0].replace("\n", " "), "state": STATE_STYLE[s.state][1], "evidence": s.detail}
            for n, s in states.items()]
    with st.expander("Chi tiết từng thành phần"):
        dataframe(pd.DataFrame(rows), hide_index=True, height=38 + 35 * len(rows))


def gauges_block(ctx, gauges) -> None:
    st.markdown("### Giám sát dịch vụ qua Prometheus")
    if not guard(gauges, "Trạng thái xử lý", ctx.tz):
        return
    frame = tf.gauges_frame(gauges.data, ctx.tz)
    now = datetime.now(timezone.utc).timestamp()
    cards = []
    for metric, label in TIMESTAMP_GAUGES.items():
        part = frame[frame["metric"] == metric]
        for r in part.itertuples():
            age = None if r.value is None else now - r.value
            cards.append({"gauge": label, "age": humanize_seconds(age),
                          "time": fmt_ts(datetime.fromtimestamp(r.value, timezone.utc), ctx.tz) if r.value else "—",
                          "job": r.job})
    if cards:
        st.markdown("**Cập nhật thành công gần nhất**")
        dataframe(pd.DataFrame(cards), hide_index=True, height=38 + 35 * len(cards))
    stream = frame[frame["metric"].isin(STREAM_GAUGES)]
    if not stream.empty:
        st.markdown("**Truy vấn luồng** · Theo tiến độ của Spark")
        table = stream.assign(gauge=stream["metric"].map(STREAM_GAUGES))[
            ["gauge", "query", "stat", "value", "instance"]]
        dataframe(table, hide_index=True, height=min(38 + 35 * len(table), 360))
    else:
        st.caption("Chưa có số đo trong lúc Spark chờ dữ liệu mới.")
    up = frame[frame["metric"] == "up"]
    if not up.empty:
        st.markdown("**Dịch vụ được giám sát**")
        up = up.assign(state=up["value"].map(lambda v: "UP" if v == 1 else ("DOWN" if v == 0 else "UNKNOWN")))
        dataframe(up[["job", "instance", "state", "value", "ts"]], hide_index=True, height=38 + 35 * len(up),
                     column_config={"ts": st.column_config.DatetimeColumn("Đo lúc", format="HH:mm:ss")})


def freshness_block(ctx, metrics) -> None:
    st.markdown("### Độ mới của các bảng Iceberg")
    if not guard(metrics, "Độ mới của bảng", ctx.tz):
        return
    latest = tf.latest_per_series(tf.metrics_frame(metrics.data, ctx.tz))
    latest = latest[latest["metric"] == "table_freshness_seconds"]
    if latest.empty:
        st.info("Chưa có số đo độ mới trong khoảng đã chọn.")
        return
    missing = [v is None or v != v for v in latest["value"]]
    statuses = latest["status"] if "status" in latest else [None] * len(latest)
    latest = latest.assign(
        table=[tf.node_label(a or "") + (f" · chưa có giá trị ({s_ or 'thiếu dữ liệu'})" if m else "")
               for a, m, s_ in zip(latest["asset"], missing, statuses)],
        age=["" if m else humanize_seconds(v) for v, m in zip(latest["value"], missing)])
    fig = go.Figure(go.Bar(x=latest["value"], y=latest["table"], orientation="h", marker_color="#5794f2",
                           text=latest["age"], textposition="auto",
                           hovertemplate="%{y}: %{x:.0f} s<extra>Tuổi phiên bản mới nhất</extra>"))
    styled(fig, 60 + 34 * len(latest), xaxis_title="Thời gian từ phiên bản Iceberg gần nhất (giây)",
           margin=dict(l=16, r=16, t=12, b=36))
    show(fig, key="pl_fresh")
    st.caption("Tuổi bảng tính từ lần xác nhận ghi gần nhất. Nếu dữ liệu đầu vào đã cập nhật nhưng "
               "bảng đầu ra vẫn cũ, hãy kiểm tra tác vụ xử lý ở giữa.")


def layers_block(ctx, layers) -> None:
    st.markdown("### Đối soát từng tầng trong khoảng đã chọn")
    if not guard(layers, "Số liệu các tầng", ctx.tz,
                 empty_message="Không có dữ liệu Bronze, Silver hoặc Gold trong khoảng đã chọn."):
        return
    pivot = tf.layer_pivot(layers.data)
    melted = pivot.melt(id_vars=["source", "symbol_canonical"], value_vars=["bronze", "silver", "gold"],
                        var_name="layer", value_name="rows")
    fig = go.Figure()
    colors = {"bronze": "#cd7f32", "silver": "#c0c0c0", "gold": "#f0b90b"}
    for layer in ("bronze", "silver", "gold"):
        part = melted[melted["layer"] == layer]
        fig.add_bar(x=part["source"] + " " + part["symbol_canonical"], y=part["rows"], name=layer.capitalize(),
                    marker_color=colors[layer])
    styled(fig, 300, barmode="group", yaxis_title="Số dòng", yaxis_type="log", margin=dict(l=56, r=56, t=28, b=96))
    show(fig, key="pl_layers")
    dataframe(pivot, hide_index=True, height=min(38 + 35 * len(pivot), 420),
                 column_config={"bronze_minus_silver": st.column_config.NumberColumn(
                     "Bronze − Silver", help="Số bản ghi được loại ở Silver do trùng hoặc đến trễ trên 600 giây.")})
    st.caption("Bronze và Silver đếm giao dịch theo giờ sự kiện. Gold đếm nến một phút. "
               "Độ cao cột dùng thang logarit. Thời gian nhận trong phép thử một giờ có thể khác thời gian sự kiện.")


def historical_block(ctx) -> None:
    st.markdown("### Đối soát bộ dữ liệu kiểm thử chuẩn " + label_badge(DataLabel.HISTORICAL),
                unsafe_allow_html=True)
    runs = [("E2E-1 · Đối chứng", "e2e-1/data-flow-summary.csv", "golden"),
            ("E2E-2 · Đối chứng", "e2e-2/data-flow-summary.csv", "golden"),
            ("E2E-2 · Chạy lại cùng dữ liệu", "e2e-2/data-flow-summary.csv", "golden2"),
            ("golden-1", "golden-1/data-flow-summary.csv", "golden")]
    rows = []
    expected = None
    for name, rel, stage in runs:
        for r in evidence.csv_rows(rel):
            if r.get("stage") == stage:
                exp = evidence.parse_json_cell(r.get("expected"))
                expected = expected or exp
                rows.append({"run": name, "generated": int(r["generated"]), "bronze": int(r["bronze_rows"]),
                             "silver": int(r["silver_rows"]), "gold_ohlcv": int(r["gold_ohlcv_rows"]),
                             "gold_spread": int(r["gold_spread_rows"]),
                             "kafka→bronze wait (s)": float(r["kafka_to_bronze_wait_s"])})
    if expected:
        rows.insert(0, {"run": "Kỳ vọng từ phép tính độc lập", "generated": expected["generated"],
                        "bronze": expected["bronze"], "silver": expected["silver"],
                        "gold_ohlcv": expected["gold_ohlcv_rows"], "gold_spread": expected["gold_spread_rows"],
                        "kafka→bronze wait (s)": None})
    frame = pd.DataFrame(rows)
    if expected:
        keys = ["generated", "bronze", "silver", "gold_ohlcv", "gold_spread"]
        exp_row = frame.iloc[0]
        frame["result"] = ["—"] + ["PASS" if all(r[k] == exp_row[k] for k in keys) else "FAIL"
                                   for _, r in frame.iloc[1:].iterrows()]
    dataframe(frame, hide_index=True, height=38 + 35 * len(frame))
    st.caption("Bộ đối chứng gồm 1.087 bản ghi. Hai dòng sai được tách riêng. "
               "Silver lọc ba dòng trùng và hai dòng đến trễ.")
    perf = evidence.csv_rows("e2e-2/performance.csv")
    lat = [r for r in perf if "latency" in r["metric"] and "(ms)" in r["metric"]]
    if lat:
        frame = pd.DataFrame([{"stage": r["metric"].split(" latency")[0], "pct": r["metric"].split("latency ")[1]
                               .split(" ")[0], "seconds": float(r["value"]) / 1000} for r in lat])
        fig = go.Figure()
        for pct, color in (("p50", "#5794f2"), ("p95", "#ff9830"), ("p99", "#f2495c")):
            part = frame[frame["pct"] == pct]
            fig.add_bar(x=part["stage"], y=part["seconds"], name=pct, marker_color=color,
                        text=[f"{v:.1f}" for v in part["seconds"]], textposition="outside")
        styled(fig, 280, barmode="group", yaxis_title="Giây", title="Độ trễ từng bước · E2E-2 trên máy cá nhân, chu kỳ 10 giây")
        show(fig, key="pl_perf")


def render(ctx: PageContext) -> None:
    st.markdown("## Luồng xử lý")
    p = ctx.provider
    if ctx.is_archive:
        st.caption("Binance và Coinbase · Dữ liệu đã thu → Spark Batch → Iceberg → Trino. "
                   "DuckDB lưu bản đối chiếu và dự phòng.")
        layers = p.layer_stats(ctx.window)
        if layers.ok and layers.data:
            pivot = tf.layer_pivot(layers.data)
            top = st.columns(3)
            for col, key, title in zip(top, ["bronze", "silver", "gold"],
                                       ["Bronze · Giao dịch gốc", "Silver · Sau lọc", "Gold · Nến một phút"]):
                col.metric(title, fmt_num(pivot[key].sum()))
        layers_block(ctx, layers)
        st.caption("Thống kê dùng dữ liệu lịch sử. Kiểm tra các dịch vụ đang chạy từ trang Hệ thống.")
        st.link_button("Mở bảng giá trực tiếp", "/?view=live", icon=":material/open_in_new:")
        with st.expander("Sơ đồ kiến trúc và kết quả thử nghiệm E2E-2 ngày 13/12/2026"):
            topology(ctx, historical_states())
            historical_block(ctx)
        return
    st.caption("Nguồn → Bộ thu → Kafka → Spark → Iceberg → Trino → Kho chỉ số → Bộ phát hiện → Phân tích nguyên nhân → API")
    if ctx.mode == "historical":
        states = historical_states()
        topology(ctx, states)
        st.caption("Trạng thái ghi nhận trong lần kiểm thử E2E-2 ngày 13/12/2026.")
        historical_block(ctx)
        return
    with st.spinner("Đang truy vấn trạng thái xử lý…"):
        health = p.health()
        gauges = p.pipeline_health()
        layers = p.layer_stats(ctx.window)
        metrics = p.metrics(ctx.window, metric="table_freshness_seconds")
        incidents = p.incidents()
    topology(ctx, live_states(ctx, gauges, layers, metrics, health, incidents))
    if ctx.mode == "snapshot":
        st.info("Chế độ mô phỏng chỉ kiểm tra API nội bộ. Mở chế độ giám sát để xem "
                "các chỉ số dịch vụ và số liệu của từng tầng xử lý.",
                icon=":material/block:")
        return
    left, right = st.columns([1, 1], gap="medium")
    with left:
        gauges_block(ctx, gauges)
    with right:
        freshness_block(ctx, metrics)
    layers_block(ctx, layers)
    with st.expander("Kết quả đối soát đã lưu của các lần kiểm thử E2E"):
        historical_block(ctx)


if __name__ == "__main__":
    render(get_ctx())
