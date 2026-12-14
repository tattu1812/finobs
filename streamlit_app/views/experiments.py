"""Experiments & Validation: E2E evidence (docs/integration/evidence/20261213) and stored pilot reports.

Each run keeps its own window and seed: tables never merge numbers of different runs.
"""
from __future__ import annotations

import re

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.components.charts import show, styled
from streamlit_app.components.status import badge_html, guard, label_badge
from streamlit_app.context import PageContext, get_ctx
from streamlit_app.services import evidence
from streamlit_app.services.data_provider import DataLabel
from streamlit_app.utils.timefmt import fmt_ts

STATUS_STYLE = {"PASS": ("#3fb950", "✓"), "FAIL": ("#f2495c", "✕"), "BLOCKED": ("#ff9830", "■"),
                "NOT RUN": ("#8b949e", "○"), "SIMULATED": ("#d2a8ff", "△"), "WARN": ("#e0b400", "!")}
FAULT_RUNS = {"E2E-2 (seed 31)": "e2e-2/fault-injection-results.csv",
              "faults-3 re-scored after BUG-21": "faults-3/rescored-fault-injection-results.csv",
              "faults-3 as first scored (before BUG-21 fix)": "faults-3/fault-injection-results.csv",
              "E2E-1": "e2e-1/fault-injection-results.csv"}


def status_badge(status: str) -> str:
    color, glyph = STATUS_STYLE.get(status, ("#8b949e", "?"))
    return badge_html(status, color, glyph)


def _status_column():
    return st.column_config.TextColumn("result", help="PASS / FAIL / BLOCKED / NOT RUN / SIMULATED")


def summary_tab(ctx) -> None:
    st.markdown("#### Readiness (docs/integration/final-status.md, 2026-12-13)")
    st.dataframe(pd.DataFrame([
        {"level": "Ready for synthetic test", "verdict": "PASS",
         "basis": "E2E-1 + E2E-2 `--suite all`; core flows PASS; only FT06 (algorithm limit ALG-01) fails"},
        {"level": "Ready for real-data pilot", "verdict": "PASS (conditional)",
         "basis": "tooling, index and procedure ready; each step needs the team's go-ahead"},
        {"level": "Ready for full real-data import", "verdict": "NOT YET",
         "basis": "needs a passing pilot, a catalog decision and OBS-03 handled"},
    ]), hide_index=True)
    cols = st.columns(2)
    for col, run in zip(cols, ("e2e-2", "e2e-1")):
        steps = evidence.run_steps(run)
        counts = pd.Series([s["status"] for s in steps]).value_counts()
        with col:
            st.markdown(f"**{evidence.RUNS[run]['title']}** · {evidence.RUNS[run]['when']}")
            st.markdown(" ".join(status_badge(k) + f" {v}" for k, v in counts.items()), unsafe_allow_html=True)
            fig = go.Figure(go.Bar(x=counts.index, y=counts.values, text=counts.values, textposition="auto",
                                   marker_color=[STATUS_STYLE.get(k, ("#8b949e",))[0] for k in counts.index]))
            styled(fig, 200, yaxis_title="steps", margin=dict(l=48, r=16, t=12, b=36))
            show(fig, key=f"ex_sum_{run}")
    st.caption("Counts are per run; the two runs are not added together.")


def runs_tab(ctx) -> None:
    run = st.radio("Run", ["e2e-2", "e2e-1"], format_func=lambda r: evidence.RUNS[r]["title"], horizontal=True,
                   key="ex_run")
    steps = evidence.run_steps(run)
    frame = pd.DataFrame([{"step": s["step"], "result": s["status"], "note": s.get("note", ""),
                           "at": fmt_ts(s.get("at"), ctx.tz)} for s in steps])
    status = st.multiselect("Result", sorted(frame["result"].unique()), key=f"ex_status_{run}")
    if status:
        frame = frame[frame["result"].isin(status)]
    st.dataframe(frame, hide_index=True, height=min(38 + 35 * len(frame), 560),
                 column_config={"result": _status_column(), "note": st.column_config.TextColumn(width="large")})
    names = [s["step"] for s in steps]
    pick = st.selectbox("Step evidence", names, key=f"ex_step_{run}")
    st.json(next(s for s in steps if s["step"] == pick).get("evidence") or {}, expanded=1)


def faults_tab(ctx) -> None:
    run = st.radio("Run (scored separately)", list(FAULT_RUNS), key="ex_fault_run")
    rows = evidence.csv_rows(FAULT_RUNS[run])
    frame = pd.DataFrame(rows)
    frame["detection_latency_s"] = pd.to_numeric(frame["detection_latency_s"], errors="coerce")
    frame["detection_latency_wall_s"] = pd.to_numeric(frame["detection_latency_wall_s"], errors="coerce")
    data_incidents = frame[frame["kind"] == "data_incident"]
    detected = int((data_incidents["result"] == "PASS").sum())
    k = st.columns(4)
    k[0].metric("Faults detected", f"{detected}/{len(data_incidents)}")
    k[1].metric("Market-event control", frame.loc[frame["kind"] == "market_event", "result"].iloc[0]
                if (frame["kind"] == "market_event").any() else "—",
                help="SOL −4% on every exchange: PASS = C1 did not raise a data alert.")
    k[2].metric("Median wall-clock MTTD", f"{data_incidents['detection_latency_wall_s'].median():.0f} s"
                if data_incidents["detection_latency_wall_s"].notna().any() else "—",
                help="detection_latency_wall_s: from fault start to first matching alert, wall clock (live phase).")
    k[3].metric("False negatives", int(pd.to_numeric(frame["false_negative"], errors="coerce").sum()))
    show_cols = ["scenario_id", "fault_type", "source", "symbol", "expected_detectors", "actual_detectors",
                 "detection_latency_wall_s", "phase", "result"]
    st.dataframe(frame[show_cols], hide_index=True, height=38 + 35 * len(frame),
                 column_config={"result": _status_column(),
                                "detection_latency_wall_s": st.column_config.NumberColumn("MTTD wall (s)",
                                                                                          format="%.0f")})
    live = data_incidents.dropna(subset=["detection_latency_wall_s"])
    if not live.empty:
        fig = go.Figure(go.Bar(x=live["fault_type"], y=live["detection_latency_wall_s"],
                               text=live["actual_detectors"], marker_color="#5794f2",
                               hovertemplate="%{x}<br>%{y:.0f} s<br>%{text}<extra></extra>"))
        styled(fig, 260, yaxis_title="seconds to first matching alert", title=f"Detection latency — {run}",
               margin=dict(l=56, r=16, t=36, b=90))
        show(fig, key="ex_mttd")
    if (frame["result"] == "FAIL").any():
        st.warning("FAIL rows are kept: FT06 clock skew is the documented algorithm limit ALG-01 "
                   "(historical_bounds fits on history that already contains alerted points).")


def fp_tab(ctx) -> None:
    rows = evidence.read("e2e-2/faults-false-positives.json")
    frame = pd.DataFrame(rows)
    st.markdown(f"**{len(frame)} alerts did not match ground truth in E2E-2.** Classification by the harness: "
                + ", ".join(f"`{k}` {v}" for k, v in frame["unmatched_class"].value_counts().items()))
    st.caption("pre_run = freshness alerts while the stack sat idle during the isolation wait before the run; 0 "
               "unmatched alerts inside the fault window. Kept, not deleted (e2e-2/faults-false-positives.json).")
    counts = frame.groupby(["unmatched_class", "detector", "metric", "source"]).size().reset_index(name="alerts")
    st.dataframe(counts, hide_index=True)
    frame["ts"] = pd.to_datetime(frame["ts"], utc=True)
    by_min = frame.groupby([frame["ts"].dt.floor("min"), "source"]).size().reset_index(name="alerts")
    fig = go.Figure()
    for source, g in by_min.groupby("source"):
        fig.add_bar(x=g["ts"], y=g["alerts"], name=source)
    styled(fig, 240, barmode="stack", yaxis_title="unmatched alerts / min", xaxis_title="time (UTC)")
    show(fig, key="ex_fp")


def recovery_tab(ctx) -> None:
    steps = [s for s in evidence.run_steps("e2e-2") if s["step"].lower().startswith("recovery")]
    for s in steps:
        st.markdown(f"{status_badge(s['status'])} **{s['step']}**", unsafe_allow_html=True)
        ev = s.get("evidence") or {}
        st.caption(" · ".join(f"{k}: {v}" for k, v in ev.items()))
    st.caption("Source: e2e-2/test-results.json (recovery steps) and e2e-2/recovery.json.")


def performance_tab(ctx) -> None:
    rows = evidence.csv_rows("e2e-2/performance.csv")
    frame = pd.DataFrame(rows)
    st.caption("E2E-2 load profile: ~198k synthetic events, micro-batch trigger 10 s, Docker Desktop 4 CPU / "
               "7.8 GB. Not a production capacity claim.")
    metrics = frame[~frame["metric"].str.startswith("docker")]
    st.dataframe(metrics, hide_index=True, height=38 + 35 * len(metrics))
    docker = frame[frame["metric"].str.startswith("docker")].copy()
    if not docker.empty:
        docker["container"] = docker["metric"].str.replace("docker finobs-it-", "", regex=False)
        docker["cpu_pct"] = docker["value"].str.rstrip("%").astype(float)
        docker = docker.sort_values("cpu_pct")
        fig = go.Figure(go.Bar(x=docker["cpu_pct"], y=docker["container"], orientation="h", marker_color="#5794f2",
                               text=docker["note"], hovertemplate="%{y}: %{x}% CPU<br>%{text}<extra></extra>"))
        styled(fig, 420, xaxis_title="CPU % at load (docker stats)", margin=dict(l=150, r=16, t=12, b=36))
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
    k[0].metric("AC@1", f"{s['AC@1']:.3f}", help="Share of fault scenarios with the true node ranked first.")
    k[1].metric("AC@3", f"{s['AC@3']:.3f}")
    k[2].metric("Avg@5", f"{s['Avg@5']:.3f}")
    k[3].metric("Scenarios evaluated", s["evaluated"])
    k[4].metric("Diagnosis latency", f"{s['diagnosis_latency_ms']:.0f} ms")
    frame = pd.DataFrame(data["per_scenario"])
    frame["top3"] = frame["top3"].apply(lambda xs: " > ".join(x.replace("finobs:", "") for x in xs))
    st.dataframe(frame, hide_index=True, height=38 + 35 * len(frame))
    st.caption(f"E2E-2 LiveRca on {s['incidents']} incidents / {s['alerts']} alerts, lineage {s['lineage_source']}. "
               "Several faults share one grouped incident, which limits AC@1. Research benchmark results "
               "(FinObs-Bench, Sprint 6/8) are separate documents: docs/sprint6/results.md, docs/sprint8/results.md.")
    agent = evidence.step_evidence("e2e-2", "ReAct Agent")
    if agent:
        with st.expander("ReAct agent run (SIMULATED: scripted fake LLM)"):
            st.markdown(status_badge("SIMULATED"), unsafe_allow_html=True)
            st.json(agent.get("evidence") or {}, expanded=1)


def limits_tab(ctx) -> None:
    st.markdown("#### ALG-01 — FT06 clock skew not detected after a repeated incident")
    st.markdown("`historical_bounds` fits quantiles on 180 minutes of history that **includes already-alerted "
                "points**. A previous FT06 run left values around −2 946 ms in the history, widening the bounds "
                "to [−5 952; 3 066], so the new skew (−2 942 ms) stays inside. Thresholds were not changed.")
    st.code(evidence.read("e2e-2/alg01-historical-bounds-offline.txt", "text"), language=None)
    st.markdown("Offline re-run with the same code/config: dropping the 4 old FT06 points gives bounds [22; 79] and "
                "the fault is detected. Proposed for the team: exclude alerted points from the fit.")
    st.dataframe(pd.DataFrame([
        {"id": "ALG-01", "type": "algorithm limit", "status": "open", "action": "team decides baseline cleaning"},
        {"id": "OBS-03", "type": "real-stack data", "status": "open",
         "action": "rebuild silver/gold gap, new checkpoint before restart"},
        {"id": "LLM agent", "type": "not run", "status": "NOT RUN", "action": "needs API key + approval"},
        {"id": "Telegram alerts", "type": "not run", "status": "NOT RUN", "action": "test receiver used instead"},
    ]), hide_index=True)


def pilot_tab(ctx: PageContext) -> None:
    st.markdown("#### Real-data pilot (1 hour, Binance BTCUSDT + Coinbase BTC-USD, 2026-12-05 11:00–12:00 UTC)")
    provider = ctx.provider
    if provider.capabilities().get("pilots"):
        st.info("Pilot reports are served by the API (GET /pilots); switch to Live or Historical mode to read "
                "them.", icon=":material/block:")
    else:
        pilots = provider.pilots()
        if guard(pilots, "Pilot reports", ctx.tz,
                 empty_message="GET /pilots returned no report: the pilot has not produced a stored report on "
                               "this API yet (status NOT RUN here). Plans without results are not listed by "
                               "the API."):
            for p in pilots.data:
                with st.container(border=True):
                    st.markdown(f"**{p.pilot}** · profile `{p.dataset_profile}` · snapshot `{p.snapshot_id}` · "
                                f"{status_badge(p.reconciliation)} reconciliation · "
                                f"{status_badge(p.audit or 'NOT RUN')} audit", unsafe_allow_html=True)
                    k = st.columns(4)
                    k[0].metric("Records", f"{p.records:,}")
                    k[1].metric("Contract invalid", p.contract_invalid)
                    k[2].metric("Duplicate event ids", p.duplicate_event_ids)
                    k[3].metric("Kafka lag", "—" if p.kafka_lag is None else p.kafka_lag)
                    st.caption("Event time range: "
                               + " → ".join(fmt_ts(t, ctx.tz, seconds=False) for t in p.event_time_range))
                    st.dataframe(pd.DataFrame([c.model_dump() for c in p.rows]), hide_index=True,
                                 column_config={"result": _status_column()})
                    if p.has_historical:
                        scen = provider.scenarios(pilot=p.pilot)
                        if guard(scen, "Historical scenarios", ctx.tz):
                            frame = pd.DataFrame([{"scenario": s.scenario, "expected": " / ".join(s.expected),
                                                   "changed_records": s.changed_records, "new_alerts": s.new_alerts,
                                                   "matches": s.matches, "ambiguous": s.ambiguous,
                                                   "first_match": fmt_ts(s.first_match, ctx.tz), "result": s.result}
                                                  for s in scen.data])
                            st.dataframe(frame, hide_index=True, column_config={"result": _status_column()})
    st.markdown("**Checkpoint evidence** " + label_badge(DataLabel.HISTORICAL), unsafe_allow_html=True)
    plan = evidence.read("real-data/pilot-plan-20261205T1100Z.json")
    st.dataframe(pd.DataFrame([
        {"step": "Snapshot preflight (read-only)", "result": "PASS",
         "detail": "pinned snapshot complete; latest snapshot lacks a manifest list (WARN, not used)"},
        {"step": "Pilot plan", "result": "PASS",
         "detail": f"{plan['files_selected']} files · binance {plan['records_all_symbols_by_source']['binance']:,} + "
                   f"coinbase {plan['records_all_symbols_by_source']['coinbase']:,} records (all symbols in files)"},
        {"step": "Convert / verify / replay / reconcile", "result": "NOT RUN",
         "detail": "not run in the committed checkpoint evidence (2026-12-13); a later run is only what "
                   "GET /pilots reports above"},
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
    logs = {"Unit (ruff + make test-unit)": "regression/regression-final-unit.txt",
            "Integration (Spark, then Airflow)": "regression/regression-final-integration.txt"}
    rows = []
    for name, rel in logs.items():
        for block in parse_unittest(evidence.read(rel, "text")):
            rows.append({"suite": name, **block,
                         "result": "PASS" if block["verdict"].startswith("OK") else "FAIL"})
    st.dataframe(pd.DataFrame(rows), hide_index=True, column_config={"result": _status_column()})
    st.caption("Parsed from the sanitized logs; ruff reported 'All checks passed!'.")
    for name, rel in logs.items():
        with st.expander(f"{name} log"):
            st.code(evidence.read(rel, "text")[-4000:], language=None)


def ops_tab(ctx) -> None:
    rows = evidence.read("ops/ops-check.json")
    st.dataframe(pd.DataFrame([{"check": r["check"], "result": r["status"]} for r in rows]), hide_index=True,
                 column_config={"result": _status_column()})


def render(ctx: PageContext) -> None:
    st.markdown("## Experiments & Validation")
    st.markdown(" ".join(status_badge(s) for s in STATUS_STYLE if s != "WARN") + " " +
                label_badge(DataLabel.HISTORICAL, "evidence 2026-12-13"), unsafe_allow_html=True)
    st.caption("Sanitized evidence committed in docs/integration/evidence/20261213. Synthetic input on the isolated "
               "finobs-it stack; failures are shown, not hidden.")
    tabs = st.tabs(["Summary", "E2E runs", "Golden", "Fault injection", "False positives", "Recovery",
                    "Performance", "Catalog A/B", "RCA", "Limitations", "Real-data pilot", "Regression", "Ops"])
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
