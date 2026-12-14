"""Pipeline Monitoring: static topology, measured component state, stream gauges, layer reconciliation."""
from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.charts import show, styled
from streamlit_app.components.pipeline_model import NODES, STATE_STYLE, NodeState, measure, topology_dot
from streamlit_app.components.status import badge_html, guard, label_badge
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services import evidence
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils import transform as tf
from streamlit_app.utils.timefmt import fmt_ts, humanize_seconds

TIMESTAMP_GAUGES = {"finobs_stream_last_progress_timestamp_seconds": "last stream progress",
                    "finobs_detector_last_run_timestamp_seconds": "last detector run",
                    "finobs_gold_last_minute_timestamp_seconds": "newest Gold minute"}
STREAM_GAUGES = {"finobs_stream_offsets_behind_latest": "offsets behind latest (Spark-reported lag)",
                 "finobs_stream_batch_duration_ms": "batch duration (ms)",
                 "finobs_stream_processed_rows_per_second": "processed rows/s"}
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
                                     f"E2E-2 container {name}: {info.get('container')} {info.get('probe', '')}")
    return states


def topology(ctx, states) -> None:
    st.markdown("### Topology and measured state")
    st.graphviz_chart(topology_dot(states), width="stretch")
    legend = " ".join(badge_html(text, color) for color, text in STATE_STYLE.values())
    st.markdown(f"{legend}", unsafe_allow_html=True)
    st.caption("Boxes and arrows are the static architecture (README, live_rca.STATIC_JOBS); the bracketed state is "
               "measured. In finobs-it the Kafka topics are `synth.<source>.trade` and the exchange producers are "
               "disabled on purpose, so `producer` DOWN is expected there.")
    rows = [{"component": NODES[n][0].replace("\n", " "), "state": STATE_STYLE[s.state][1], "evidence": s.detail}
            for n, s in states.items()]
    with st.expander("State per component"):
        st.dataframe(pd.DataFrame(rows), hide_index=True, height=38 + 35 * len(rows))


def gauges_block(ctx, gauges) -> None:
    st.markdown("### Process gauges (Prometheus)")
    if not guard(gauges, "Pipeline health", ctx.tz):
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
        st.markdown("**Last successful update**")
        st.dataframe(pd.DataFrame(cards), hide_index=True, height=38 + 35 * len(cards))
    stream = frame[frame["metric"].isin(STREAM_GAUGES)]
    if not stream.empty:
        st.markdown("**Streaming queries** (Spark-reported; offsets behind ≠ consumer-group commit lag)")
        table = stream.assign(gauge=stream["metric"].map(STREAM_GAUGES))[
            ["gauge", "query", "stat", "value", "instance"]]
        st.dataframe(table, hide_index=True, height=min(38 + 35 * len(table), 360))
    else:
        st.caption("No streaming gauges right now (finobs_stream_* absent: streaming queries report no progress "
                   "while idle).")
    up = frame[frame["metric"] == "up"]
    if not up.empty:
        st.markdown("**Scrape targets**")
        up = up.assign(state=up["value"].map(lambda v: "UP" if v == 1 else ("DOWN" if v == 0 else "UNKNOWN")))
        st.dataframe(up[["job", "instance", "state", "value", "ts"]], hide_index=True, height=38 + 35 * len(up),
                     column_config={"ts": st.column_config.DatetimeColumn("evaluated", format="HH:mm:ss")})


def freshness_block(ctx, metrics) -> None:
    st.markdown("### Iceberg table freshness")
    if not guard(metrics, "table_freshness_seconds", ctx.tz):
        return
    latest = tf.latest_per_series(tf.metrics_frame(metrics.data, ctx.tz))
    latest = latest[latest["metric"] == "table_freshness_seconds"]
    if latest.empty:
        st.info("No table freshness observation in the window.")
        return
    missing = [v is None or v != v for v in latest["value"]]
    statuses = latest["status"] if "status" in latest else [None] * len(latest)
    latest = latest.assign(
        table=[tf.node_label(a or "") + (f" · no value ({s_ or 'no_data'})" if m else "")
               for a, m, s_ in zip(latest["asset"], missing, statuses)],
        age=["" if m else humanize_seconds(v) for v, m in zip(latest["value"], missing)])
    fig = go.Figure(go.Bar(x=latest["value"], y=latest["table"], orientation="h", marker_color="#5794f2",
                           text=latest["age"], textposition="auto",
                           hovertemplate="%{y}: %{x:.0f} s<extra>newest snapshot age</extra>"))
    styled(fig, 60 + 34 * len(latest), xaxis_title="seconds since newest Iceberg snapshot",
           margin=dict(l=16, r=16, t=12, b=36))
    show(fig, key="pl_fresh")
    st.caption("table_freshness_seconds = observed_at − newest snapshot commit (collector via Trino). A downstream "
               "table aging while upstream is fresh points at the job between them.")


def layers_block(ctx, layers) -> None:
    st.markdown("### Layer reconciliation in the window")
    if not guard(layers, "Layer statistics", ctx.tz,
                 empty_message="No Bronze/Silver/Gold rows in the selected window (by event_ts / minute)."):
        return
    pivot = tf.layer_pivot(layers.data)
    melted = pivot.melt(id_vars=["source", "symbol_canonical"], value_vars=["bronze", "silver", "gold"],
                        var_name="layer", value_name="rows")
    fig = go.Figure()
    colors = {"bronze": "#cd7f32", "silver": "#c0c0c0", "gold": "#f0b90b"}
    for layer in ("bronze", "silver", "gold"):
        part = melted[melted["layer"] == layer]
        fig.add_bar(x=part["source"] + " " + part["symbol_canonical"], y=part["rows"], name=layer,
                    marker_color=colors[layer])
    styled(fig, 300, barmode="group", yaxis_title="rows", yaxis_type="log", margin=dict(l=56, r=56, t=28, b=96))
    show(fig, key="pl_layers")
    st.dataframe(pivot, hide_index=True, height=min(38 + 35 * len(pivot), 420),
                 column_config={"bronze_minus_silver": st.column_config.NumberColumn(
                     "bronze − silver", help="Rows removed by Silver rules (dedup, late > 600 s); not data loss.")})
    st.caption("Bronze/Silver count trades by event_ts; Gold counts 1-minute candles, so Gold is not comparable "
               "to trade counts. Pilot windows are chosen by ingest_time, so edges can differ (contract).")


def historical_block(ctx) -> None:
    st.markdown("### Verified reconciliation (E2E golden runs) " + label_badge(DataLabel.HISTORICAL),
                unsafe_allow_html=True)
    runs = [("E2E-1 golden", "e2e-1/data-flow-summary.csv", "golden"),
            ("E2E-2 golden", "e2e-2/data-flow-summary.csv", "golden"),
            ("E2E-2 golden2 (idempotent rerun)", "e2e-2/data-flow-summary.csv", "golden2"),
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
        rows.insert(0, {"run": "Expected (independent Decimal answer)", "generated": expected["generated"],
                        "bronze": expected["bronze"], "silver": expected["silver"],
                        "gold_ohlcv": expected["gold_ohlcv_rows"], "gold_spread": expected["gold_spread_rows"],
                        "kafka→bronze wait (s)": None})
    frame = pd.DataFrame(rows)
    if expected:
        keys = ["generated", "bronze", "silver", "gold_ohlcv", "gold_spread"]
        exp_row = frame.iloc[0]
        frame["result"] = ["—"] + ["PASS" if all(r[k] == exp_row[k] for k in keys) else "FAIL"
                                   for _, r in frame.iloc[1:].iterrows()]
    st.dataframe(frame, hide_index=True, height=38 + 35 * len(frame))
    st.caption("Golden dataset: 1 087 generated, 2 to DLQ (invalid), 3 duplicates and 2 late rows dropped in Silver. "
               "Source: docs/integration/evidence/20261213/*/data-flow-summary.csv.")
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
        styled(fig, 280, barmode="group", yaxis_title="seconds", title="Stage latency, E2E-2 load profile "
               "(trigger 10 s, laptop)")
        show(fig, key="pl_perf")


def render(ctx: PageContext) -> None:
    st.markdown("## Pipeline")
    st.caption("Binance / Coinbase → producer → Kafka → Spark (Bronze → Silver → Gold, Iceberg) → Trino → metric "
               "store → detectors → RCA → API.")
    p = ctx.provider
    if ctx.mode == "historical":
        states = historical_states()
        topology(ctx, states)
        st.caption("State from E2E-2 evidence (e2e-2/service-health.json), not the current stack.")
        historical_block(ctx)
        return
    with st.spinner("Querying pipeline state…"):
        health = p.health()
        gauges = p.pipeline_health()
        layers = p.layer_stats(ctx.window)
        metrics = p.metrics(ctx.window, metric="table_freshness_seconds")
        incidents = p.incidents()
    topology(ctx, live_states(ctx, gauges, layers, metrics, health, incidents))
    if ctx.mode == "snapshot":
        st.info("Snapshot mode measures nothing about a running pipeline: only the in-process API answers. Use "
                "Live mode for gauges and layer counts, or Historical for the verified E2E evidence.",
                icon=":material/block:")
        return
    left, right = st.columns([1, 1], gap="medium")
    with left:
        gauges_block(ctx, gauges)
    with right:
        freshness_block(ctx, metrics)
    layers_block(ctx, layers)
    with st.expander("Verified reconciliation from the E2E runs (historical evidence)"):
        historical_block(ctx)


if __name__ == "__main__":
    render(get_ctx())
