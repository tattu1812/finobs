"""Experiments & Validation: E2E evidence (docs/integration/evidence/20261213) and stored pilot reports.

Each run keeps its own window and seed: tables never merge numbers of different runs.
"""
from __future__ import annotations

import re

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.charts import show, styled
from streamlit_app.components.data import dataframe
from streamlit_app.components.status import badge_html, guard, label_badge
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services import evidence
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils.vi import label
from streamlit_app.utils.timefmt import fmt_ts

STATUS_STYLE = {"PASS": ("#3fb950", "✓"), "FAIL": ("#f2495c", "✕"), "BLOCKED": ("#ff9830", "■"),
                "NOT RUN": ("#8b949e", "○"), "SIMULATED": ("#d2a8ff", "△"), "WARN": ("#e0b400", "!")}
FAULT_RUNS = {"E2E-2 · Mã khởi tạo 31": "e2e-2/fault-injection-results.csv",
              "Lượt 3 · Chấm lại sau BUG-21": "faults-3/rescored-fault-injection-results.csv",
              "Lượt 3 · Chấm trước khi sửa BUG-21": "faults-3/fault-injection-results.csv",
              "E2E-1": "e2e-1/fault-injection-results.csv"}


def status_badge(status: str) -> str:
    color, glyph = STATUS_STYLE.get(status, ("#8b949e", "?"))
    return badge_html(label(status), color, glyph)


def _status_column():
    return st.column_config.TextColumn("Kết quả", help="Đạt, không đạt, bị chặn, chưa chạy hoặc mô phỏng")


RUN_TITLES = {"e2e-1": "E2E-1 · Lần đầu phát hiện BUG-19", "e2e-2": "E2E-2 · Toàn bộ kiểm thử, mã khởi tạo 31"}


def step_label(text: str) -> str:
    names = {
        "preflight": "Kiểm tra đầu vào", "stack test sẵn sàng": "Môi trường kiểm thử sẵn sàng",
        "RCA tất định trên alert/metric/lineage của lần chạy": "Phân tích nguyên nhân từ cảnh báo, chỉ số và sơ đồ",
        "RCA trên cửa sổ không có alert": "Phân tích khi không có cảnh báo",
        "FastAPI live mode (đọc metric store test)": "FastAPI đọc kho chỉ số kiểm thử",
        "FastAPI snapshot mode vẫn giữ nguyên": "FastAPI đọc bản lưu",
        "Agent tools đọc backend live (list_alerts, query_metric)": "Công cụ Agent truy vấn dịch vụ trực tiếp",
        "ReAct Agent (fake LLM) trên backend live": "ReAct Agent chạy với mô hình mô phỏng",
        "Prometheus scrape target của stack test": "Điểm thu thập Prometheus",
        "Prometheus có metric pipeline": "Chỉ số luồng xử lý trên Prometheus",
        "Alert rule -> Alertmanager -> receiver test cục bộ": "Cảnh báo → Alertmanager → Bộ nhận cục bộ",
        "Performance: load qua Kafka -> Bronze -> Silver -> Gold": "Đo tải qua Kafka → Bronze → Silver → Gold",
    }
    if text in names:
        return names[text]
    pairs = {"golden2:": "Chạy lại bộ chuẩn ·", "golden:": "Bộ chuẩn ·", "faults:": "Tiêm lỗi ·",
             "recovery:": "Khôi phục ·", "Recovery:": "Khôi phục ·", " -> ": " → ",
             "producer synthetic": "Bộ thu mô phỏng", "producer": "Bộ thu", "file raw": "tệp thô",
             "schema/payload/metadata": "kiểm tra cấu trúc và nội dung", "cross-exchange spread": "độ lệch liên sàn",
             "collector": "bộ thu chỉ số", "Metric Store có metric": "Kho có các chỉ số",
             "detector": "bộ phát hiện", "restart": "khởi động lại", "checkpoint, exactly-once": "ghi đúng một lần",
             "MERGE idempotent": "ghi lại không trùng", "offset": "vị trí đọc", "chỉ crypto": "chỉ tiền mã hóa"}
    for original, display in pairs.items():
        text = text.replace(original, display)
    return text


def summary_tab(ctx) -> None:
    st.markdown("#### Mức sẵn sàng tại lần kiểm thử ngày 13/12/2026")
    dataframe(pd.DataFrame([
        {"level": "Kiểm thử mô phỏng", "verdict": "Đạt",
         "basis": "Đạt các luồng chính E2E-1 và E2E-2. Còn hạn chế ALG-01 với lỗi lệch đồng hồ FT06."},
        {"level": "Thử nghiệm dữ liệu thật", "verdict": "Đạt có điều kiện",
         "basis": "Công cụ, chỉ mục và quy trình sẵn sàng tại thời điểm kiểm thử."},
        {"level": "Nhập kho toàn bộ", "verdict": "Chưa sẵn sàng khi kiểm thử",
         "basis": "Khi đó cần kiểm chứng một giờ dữ liệu, chọn danh mục và xử lý OBS-03."},
    ]), hide_index=True)
    st.caption("Kết quả này được lưu trước khi kho 12 ngày được xử lý bằng Spark Batch, Iceberg và Trino.")
    cols = st.columns(2)
    for col, run in zip(cols, ("e2e-2", "e2e-1")):
        steps = evidence.run_steps(run)
        counts = pd.Series([s["status"] for s in steps]).value_counts()
        with col:
            st.markdown(f"**{RUN_TITLES[run]}** · {evidence.RUNS[run]['when']}")
            st.markdown(" ".join(status_badge(k) + f" {v}" for k, v in counts.items()), unsafe_allow_html=True)
            fig = go.Figure(go.Bar(x=[label(item) for item in counts.index], y=counts.values, text=counts.values, textposition="auto",
                                   marker_color=[STATUS_STYLE.get(k, ("#8b949e",))[0] for k in counts.index]))
            styled(fig, 200, yaxis_title="Số bước", margin=dict(l=48, r=16, t=12, b=36))
            show(fig, key=f"ex_sum_{run}")
    st.caption("Mỗi lượt được tính riêng.")


def runs_tab(ctx) -> None:
    run = st.radio("Lượt chạy", ["e2e-2", "e2e-1"], format_func=lambda r: RUN_TITLES[r], horizontal=True,
                   key="ex_run")
    steps = evidence.run_steps(run)
    frame = pd.DataFrame([{"step": step_label(s["step"]), "result": s["status"], "note": s.get("note", ""),
                           "at": fmt_ts(s.get("at"), ctx.tz)} for s in steps])
    status = st.multiselect("Kết quả", sorted(frame["result"].unique()), key=f"ex_status_{run}", format_func=label, placeholder="Tất cả")
    if status:
        frame = frame[frame["result"].isin(status)]
    dataframe(frame, hide_index=True, height=min(38 + 35 * len(frame), 560),
                 column_config={"result": _status_column(), "note": st.column_config.TextColumn(width="large")})
    names = [s["step"] for s in steps]
    pick = st.selectbox("Bằng chứng từng bước", names, format_func=step_label, key=f"ex_step_{run}")
    st.json(next(s for s in steps if s["step"] == pick).get("evidence") or {}, expanded=1)


def faults_tab(ctx) -> None:
    run = st.radio("Lượt chạy độc lập", list(FAULT_RUNS), key="ex_fault_run")
    rows = evidence.csv_rows(FAULT_RUNS[run])
    frame = pd.DataFrame(rows)
    frame["detection_latency_s"] = pd.to_numeric(frame["detection_latency_s"], errors="coerce")
    frame["detection_latency_wall_s"] = pd.to_numeric(frame["detection_latency_wall_s"], errors="coerce")
    data_incidents = frame[frame["kind"] == "data_incident"]
    detected = int((data_incidents["result"] == "PASS").sum())
    k = st.columns(4)
    k[0].metric("Lỗi đã phát hiện", f"{detected}/{len(data_incidents)}")
    k[1].metric("Đối chứng thị trường", label(frame.loc[frame["kind"] == "market_event", "result"].iloc[0])
                if (frame["kind"] == "market_event").any() else "—",
                help="Giá SOL giảm 4% trên mọi sàn. Đạt nếu C1 không cảnh báo lỗi dữ liệu.")
    k[2].metric("Trung vị thời gian phát hiện", f"{data_incidents['detection_latency_wall_s'].median():.0f} s"
                if data_incidents["detection_latency_wall_s"].notna().any() else "—",
                help="Tính từ thời điểm tiêm lỗi đến cảnh báo khớp đầu tiên.")
    k[3].metric("Lỗi bị bỏ sót", int(pd.to_numeric(frame["false_negative"], errors="coerce").sum()))
    show_cols = ["scenario_id", "fault_type", "source", "symbol", "expected_detectors", "actual_detectors",
                 "detection_latency_wall_s", "phase", "result"]
    dataframe(frame[show_cols], hide_index=True, height=38 + 35 * len(frame),
                 column_config={"result": _status_column(),
                                "detection_latency_wall_s": st.column_config.NumberColumn("Phát hiện (giây)",
                                                                                          format="%.0f")})
    live = data_incidents.dropna(subset=["detection_latency_wall_s"])
    if not live.empty:
        fig = go.Figure(go.Bar(x=live["fault_type"].map(label), y=live["detection_latency_wall_s"],
                               text=live["actual_detectors"].map(label), marker_color="#5794f2",
                               hovertemplate="%{x}<br>%{y:.0f} s<br>%{text}<extra></extra>"))
        styled(fig, 260, yaxis_title="Giây đến cảnh báo đầu tiên", title=f"Độ trễ phát hiện · {run}",
               margin=dict(l=56, r=16, t=36, b=90))
        show(fig, key="ex_mttd")
    if (frame["result"] == "FAIL").any():
        st.warning("FT06 mô phỏng lệch đồng hồ. Bộ phát hiện bỏ sót do các điểm đã báo trước đó "
                   "làm rộng miền tham chiếu của lịch sử. Xem giới hạn ALG-01.")


def fp_tab(ctx) -> None:
    rows = evidence.read("e2e-2/faults-false-positives.json")
    frame = pd.DataFrame(rows)
    st.markdown(f"**{len(frame)} cảnh báo chưa khớp với nhãn E2E-2** · "
                + ", ".join(f"{label(k)} {v}" for k, v in frame["unmatched_class"].value_counts().items()))
    st.caption("Cảnh báo trước khi chạy liên quan đến độ mới trong lúc hệ thống chờ. "
               "Trong khoảng tiêm lỗi, tất cả cảnh báo đều khớp với nhãn.")
    counts = frame.groupby(["unmatched_class", "detector", "metric", "source"]).size().reset_index(name="alerts")
    dataframe(counts, hide_index=True)
    frame["ts"] = pd.to_datetime(frame["ts"], utc=True)
    by_min = frame.groupby([frame["ts"].dt.floor("min"), "source"]).size().reset_index(name="alerts")
    fig = go.Figure()
    for source, g in by_min.groupby("source"):
        fig.add_bar(x=g["ts"], y=g["alerts"], name=source)
    styled(fig, 240, barmode="stack", yaxis_title="Cảnh báo chưa khớp/phút", xaxis_title="Thời gian (UTC)")
    show(fig, key="ex_fp")


def recovery_tab(ctx) -> None:
    steps = [s for s in evidence.run_steps("e2e-2") if s["step"].lower().startswith("recovery")]
    for s in steps:
        st.markdown(f"{status_badge(s['status'])} **{step_label(s['step'])}**", unsafe_allow_html=True)
        ev = s.get("evidence") or {}
        st.caption(" · ".join(f"{k}: {v}" for k, v in ev.items()))
    st.caption("Nguồn · Nhật ký khôi phục đã lưu của E2E-2.")


def performance_tab(ctx) -> None:
    rows = evidence.csv_rows("e2e-2/performance.csv")
    frame = pd.DataFrame(rows)
    st.caption("E2E-2 sử dụng khoảng 198 nghìn sự kiện mô phỏng, chu kỳ 10 giây, Docker Desktop 4 CPU và 7,8 GB RAM.")
    metrics = frame[~frame["metric"].str.startswith("docker")].copy()
    translations = {"generator+KafkaSink send rate (events/s)": "Tốc độ phát lên Kafka (sự kiện/giây)",
                    "Kafka published (events)": "Sự kiện đã gửi tới Kafka",
                    "Bronze end-to-end throughput (events/s)": "Thông lượng Bronze (sự kiện/giây)",
                    "Bronze catch-up wait (s)": "Thời gian chờ Bronze (giây)",
                    "Silver rows (load run)": "Bản ghi Silver khi đo tải",
                    "Detector suite time (ms, offline, 1 chu kỳ)": "Thời gian chạy bộ phát hiện trong một chu kỳ (ms)"}
    metrics["metric"] = metrics["metric"].replace(translations).str.replace(" latency ", " · độ trễ ", regex=False)
    dataframe(metrics, hide_index=True, height=38 + 35 * len(metrics), column_config={"n": "Cỡ mẫu"})
    docker = frame[frame["metric"].str.startswith("docker")].copy()
    if not docker.empty:
        docker["container"] = docker["metric"].str.replace("docker finobs-it-", "", regex=False)
        docker["cpu_pct"] = docker["value"].str.rstrip("%").astype(float)
        docker = docker.sort_values("cpu_pct")
        fig = go.Figure(go.Bar(x=docker["cpu_pct"], y=docker["container"], orientation="h", marker_color="#5794f2",
                               text=docker["note"], hovertemplate="%{y}: %{x}% CPU<br>%{text}<extra></extra>"))
        styled(fig, 420, xaxis_title="CPU khi đo tải (%)", margin=dict(l=150, r=16, t=12, b=36))
        show(fig, key="ex_cpu")


def catalog_tab(ctx) -> None:
    st.markdown(evidence.read("catalog-ab/ab-summary.md", "text"))
    cols = st.columns(2)
    for col, rel in zip(cols, ("catalog-ab/A-clients1.json", "catalog-ab/A2-clients1-after-restore.json")):
        with col:
            st.caption(rel)
            st.json(evidence.read(rel), expanded=False)


def rca_tab(ctx) -> None:
    data = evidence.read("e2e-2/rca-results.json")
    s = data["summary"]
    k = st.columns(5)
    k[0].metric("AC@1", f"{s['AC@1']:.3f}", help="Tỷ lệ kịch bản xếp đúng nguồn gây lỗi ở hạng đầu.")
    k[1].metric("AC@3", f"{s['AC@3']:.3f}")
    k[2].metric("Avg@5", f"{s['Avg@5']:.3f}")
    k[3].metric("Kịch bản đã chấm", s["evaluated"])
    k[4].metric("Thời gian chẩn đoán", f"{s['diagnosis_latency_ms']:.0f} ms")
    frame = pd.DataFrame(data["per_scenario"])
    frame["top3"] = frame["top3"].apply(lambda xs: " > ".join(x.replace("finobs:", "") for x in xs))
    dataframe(frame, hide_index=True, height=38 + 35 * len(frame))
    st.caption(f"E2E-2 phân tích {s['incidents']} sự cố gồm {s['alerts']} cảnh báo. "
               f"Nguồn sơ đồ · {label(s['lineage_source'])}. Nhiều lỗi được nhóm trong cùng một sự cố, ảnh hưởng AC@1.")
    agent = evidence.step_evidence("e2e-2", "ReAct Agent")
    if agent:
        with st.expander("Thử nghiệm Agent ReAct bằng mô hình mô phỏng"):
            st.markdown(status_badge("SIMULATED"), unsafe_allow_html=True)
            st.json(agent.get("evidence") or {}, expanded=1)


def limits_tab(ctx) -> None:
    st.markdown("#### ALG-01 · Bỏ sót lỗi lệch đồng hồ FT06 khi sự cố lặp lại")
    st.markdown("Bộ phát hiện dùng 180 phút lịch sử, gồm cả bốn điểm đã cảnh báo trước đó. "
                "Khoảng tham chiếu mở rộng từ −5.952 đến 3.066 ms nên lỗi mới −2.942 ms nằm trong khoảng này.")
    with st.expander("Xem kết quả thử lại bằng cấu hình gốc"):
        st.code(evidence.read("e2e-2/alg01-historical-bounds-offline.txt", "text"), language=None)
    st.markdown("Khi loại bốn điểm FT06 cũ, khoảng tham chiếu thu hẹp còn 22–79 ms và bộ phát hiện nhận ra lỗi.")
    dataframe(pd.DataFrame([
        {"id": "ALG-01", "type": "Thuật toán", "status": "Còn mở", "action": "Xem xét loại các điểm đã báo"},
        {"id": "OBS-03", "type": "Luồng dữ liệu", "status": "Còn mở",
         "action": "Dựng lại phần thiếu ở Silver và Gold trước khi khởi động lại"},
        {"id": "Agent", "type": "E2E-2", "status": "Mô phỏng", "action": "Groq được đánh giá riêng ở C3"},
        {"id": "Telegram", "type": "Thông báo", "status": "Chưa chạy", "action": "Dùng bộ nhận cục bộ"},
    ]), hide_index=True)


def pilot_tab(ctx: PageContext) -> None:
    st.markdown("#### Dữ liệu thật · Binance BTCUSDT và Coinbase BTC-USD · 11–12 giờ UTC ngày 05/12/2026")
    provider = ctx.provider
    if provider.capabilities().get("pilots"):
        st.info("Đổi sang API lịch sử để xem báo cáo thử nghiệm đã lưu.", icon=":material/block:")
    else:
        pilots = provider.pilots()
        if guard(pilots, "Báo cáo thử nghiệm", ctx.tz, empty_message="API chưa lưu báo cáo thử nghiệm."):
            for p in pilots.data:
                with st.container(border=True):
                    st.markdown(f"**{p.pilot}** · Hồ sơ `{p.dataset_profile}` · Phiên bản `{p.snapshot_id}` · "
                                f"Đối soát {status_badge(p.reconciliation)} · "
                                f"Kiểm tra {status_badge(p.audit or 'NOT RUN')}", unsafe_allow_html=True)
                    k = st.columns(4)
                    k[0].metric("Bản ghi", f"{p.records:,}")
                    k[1].metric("Sai cấu trúc", p.contract_invalid)
                    k[2].metric("ID sự kiện trùng", p.duplicate_event_ids)
                    k[3].metric("Độ trễ Kafka", "—" if p.kafka_lag is None else p.kafka_lag)
                    st.caption("Khoảng thời gian sự kiện · "
                               + " → ".join(fmt_ts(t, ctx.tz, seconds=False) for t in p.event_time_range))
                    dataframe(pd.DataFrame([c.model_dump() for c in p.rows]), hide_index=True,
                                 column_config={"result": _status_column()})
                    if p.has_historical:
                        scen = provider.scenarios(pilot=p.pilot)
                        if guard(scen, "Kịch bản đã lưu", ctx.tz):
                            frame = pd.DataFrame([{"scenario": s.scenario, "expected": " / ".join(s.expected),
                                                   "changed_records": s.changed_records, "new_alerts": s.new_alerts,
                                                   "matches": s.matches, "ambiguous": s.ambiguous,
                                                   "first_match": fmt_ts(s.first_match, ctx.tz), "result": s.result}
                                                  for s in scen.data])
                            dataframe(frame, hide_index=True, column_config={"result": _status_column()})
    st.markdown("**Kế hoạch ngày 13/12/2026** " + label_badge(DataLabel.HISTORICAL), unsafe_allow_html=True)
    plan = evidence.read("real-data/pilot-plan-20261205T1100Z.json")
    dataframe(pd.DataFrame([
        {"step": "Kiểm tra phiên bản dữ liệu", "result": "PASS",
         "detail": "Phiên bản đã chọn đầy đủ. Phiên bản mới nhất thiếu danh sách tệp nên được loại."},
        {"step": "Kế hoạch thử nghiệm", "result": "PASS",
         "detail": f"{plan['files_selected']} tệp · Binance {plan['records_all_symbols_by_source']['binance']:,} + "
                   f"Coinbase {plan['records_all_symbols_by_source']['coinbase']:,} dòng của tất cả mã"},
        {"step": "Chuyển đổi, kiểm tra, phát lại, đối soát", "result": "NOT RUN",
         "detail": "Chưa chạy ở thời điểm lập kế hoạch. Kết quả các lượt sau nằm trong báo cáo phía trên."},
    ]), hide_index=True, column_config={"result": _status_column()})


def parse_unittest(text: str) -> list[dict]:
    """Every ``Ran N tests`` block of a unittest log with the verdict line that follows it."""
    lines = text.splitlines()
    out = []
    for i, line in enumerate(lines):
        match = re.match(r"Ran (\d+) tests? in ([\d.]+)s", line.strip())
        if match:
            verdict = next((x.strip() for x in lines[i + 1:i + 4] if x.strip().startswith(("OK", "FAILED"))), "?")
            out.append({"tests": int(match[1]), "seconds": float(match[2]), "verdict": verdict})
    return out


def regression_tab(ctx) -> None:
    logs = {"Đơn vị (Ruff và make test-unit)": "regression/regression-final-unit.txt",
            "Tích hợp Spark và Airflow": "regression/regression-final-integration.txt"}
    rows = []
    for name, rel in logs.items():
        for block in parse_unittest(evidence.read(rel, "text")):
            rows.append({"suite": name, **block,
                         "result": "PASS" if block["verdict"].startswith("OK") else "FAIL"})
    dataframe(pd.DataFrame(rows), hide_index=True, column_config={"result": _status_column()})
    st.caption("Tổng hợp từ nhật ký kiểm thử đã làm sạch. Ruff không phát hiện lỗi.")
    for name, rel in logs.items():
        with st.expander(f"Nhật ký · {name}"):
            st.code(evidence.read(rel, "text")[-4000:], language=None)


def ops_tab(ctx) -> None:
    rows = evidence.read("ops/ops-check.json")
    names = {"Grafana health": "Kết nối Grafana", "Grafana datasources": "Nguồn dữ liệu Grafana",
             "Grafana dashboards": "Bảng giám sát Grafana", "Marquez namespaces + jobs (lineage)": "Sơ đồ Marquez",
             "Airflow health (metadb + scheduler)": "Cơ sở dữ liệu và bộ lập lịch Airflow",
             "API container /health": "Trạng thái API", "API container /incidents (live)": "API sự cố trực tiếp"}
    dataframe(pd.DataFrame([{"check": names.get(r["check"], r["check"]), "result": r["status"]} for r in rows]), hide_index=True,
                 column_config={"result": _status_column()})


def render(ctx: PageContext) -> None:
    st.markdown("## Thực nghiệm và kiểm chứng")
    if ctx.is_archive:
        st.caption("Kho dữ liệu thật bao gồm 12 ngày của Binance và Coinbase. C1 dùng 12 ngày giá, "
                   "C2 đối soát 10 ngày BTCUSDT trọn vẹn và C3 tiêm lỗi trên một giờ dữ liệu BTC.")
        for column, (name, study) in zip(st.columns(3), [
            ("C1 · Giá liên sàn", "c1"), ("C2 · Đối soát D+1", "c2"), ("C3 · Xếp hạng nguyên nhân", "c3")
        ]):
            column.link_button(name, f"/?view={study}", icon=":material/open_in_new:", width="stretch")
        st.divider()
    st.markdown("### Kết quả kiểm thử ngày 13/12/2026")
    st.markdown(" ".join(status_badge(s) for s in STATUS_STYLE if s != "WARN") + " " +
                label_badge(DataLabel.HISTORICAL), unsafe_allow_html=True)
    st.caption("Các lần kiểm thử E2E dùng dữ liệu mô phỏng trong môi trường riêng. "
               "Báo cáo một giờ dữ liệu thật nằm trong mục Chạy thử.")
    tabs = st.tabs(["Tóm tắt", "Kiểm thử E2E", "Bộ chuẩn", "Tiêm lỗi", "Báo giả", "Khôi phục",
                    "Hiệu năng", "Danh mục A/B", "RCA", "Giới hạn", "Chạy thử", "Hồi quy", "Vận hành"])
    with tabs[0]:
        summary_tab(ctx)
    with tabs[1]:
        runs_tab(ctx)
    with tabs[2]:
        from streamlit_app.views.pipeline import historical_block

        historical_block(ctx)
    with tabs[3]:
        faults_tab(ctx)
    with tabs[4]:
        fp_tab(ctx)
    with tabs[5]:
        recovery_tab(ctx)
    with tabs[6]:
        performance_tab(ctx)
    with tabs[7]:
        catalog_tab(ctx)
    with tabs[8]:
        rca_tab(ctx)
    with tabs[9]:
        limits_tab(ctx)
    with tabs[10]:
        pilot_tab(ctx)
    with tabs[11]:
        regression_tab(ctx)
    with tabs[12]:
        ops_tab(ctx)


if __name__ == "__main__":
    render(get_ctx())
