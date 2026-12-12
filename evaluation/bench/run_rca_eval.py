"""Đánh giá chẩn đoán nguyên nhân gốc (AI-4 / M5, M6; Sprint 6).

Với mỗi kịch bản sự cố đã được detector phát hiện (run_sprint6_eval.py):
  - sự cố "mở" lúc cảnh báo khớp đầu tiên; bộ chẩn đoán nhận khoảng [t - 15 phút, t + 5 phút] và
    MỌI cảnh báo trong đó (kể cả báo giả ở sàn khác), không biết ground truth;
  - mỗi kịch bản có một "thế giới" riêng (metric, cảnh báo, vi phạm contract tính từ đúng dữ liệu
    của kịch bản; lineage 3 sàn) đưa cho bộ tool ``ReadOnlyToolkit.from_world``.

Hai bộ chẩn đoán:
  1. ``heuristic``  observability/rca/heuristic.py (tổ tiên sớm nhất có bất thường) — luôn chạy.
  2. ``agent``      ReAct agent với LLM thật (FINOBS_LLM_API_KEY), N lần mỗi kịch bản vì LLM không
                    tất định. Không có key thì ghi "not_run" — KHÔNG thay bằng LLM giả.

Chỉ số: AC@1, AC@3 (root_cause.asset nằm trong top-k), MTTDiag (giây), tỷ lệ kết luận có bằng
chứng hợp lệ (M6), chi phí LLM.

    python evaluation/bench/run_rca_eval.py --split eval [--agent-runs 3]
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from collections import defaultdict
from datetime import timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from agent.tools.fake_world import FakeWorld  # noqa: E402
from agent.tools.live_backends import alert_to_tool_format  # noqa: E402
from agent.tools.readonly_tools import ReadOnlyToolkit  # noqa: E402
from evaluation.bench.run_sprint6_eval import (  # noqa: E402
    build_provenance, evaluate, load_scenarios, prepared_cached,
)
from evaluation.bench.profiles import PROFILES, get_profile  # noqa: E402
from observability.detectors.features import ContractChecker, iso_ms, parse_ts  # noqa: E402
from observability.detectors.suite import load_config  # noqa: E402
from observability.rca.methods import diagnose, hit_at  # noqa: E402
from observability.rca.heuristic import dataset_edges, rank_from_toolbox  # noqa: E402

# Topology thật (docs/conventions/lineage-naming.md): producer -> raw.<nguồn>.trade -> bronze -> silver -> gold
JOBS = {
    "producer": ([], ["raw.binance.trade", "raw.coinbase.trade", "raw.kraken.trade"]),
    "bronze_trades": (["raw.binance.trade", "raw.coinbase.trade", "raw.kraken.trade"], ["bronze.trades_raw"]),
    "silver_gold": (["bronze.trades_raw"], ["silver.trades", "gold.ohlcv_1m", "gold.cross_exchange_spread"]),
}
UNITS = {"trade_count_1m": "trades", "ingest_delay_p95_ms": "milliseconds", "close_price": "quote_currency_per_base",
         "contract_violation_count_1m": "events", "null_price_count_1m": "events",
         "trade_id_duplicate_count_1m": "events", "trade_id_out_of_order_count_1m": "events",
         "trade_id_gap_missing_1m": "ids", "last_live_trade_age_seconds": "seconds"}


class ScenarioViolations:
    """get_contract_violations từ đúng metric của kịch bản (không có mẫu lỗi giả)."""

    def __init__(self, observations: list[dict]):
        self.by_source: dict[str, list[tuple]] = defaultdict(list)
        counts = {(o["source"], o["ts"]): o["value"] for o in observations if o["metric"] == "trade_count_1m"}
        for o in observations:
            if o["metric"] == "contract_violation_count_1m":
                self.by_source[o["source"]].append((parse_ts(o["ts"]), o["value"], counts.get((o["source"], o["ts"]), 0)))

    def violations(self, source, start, end, sample_limit):
        rows = [r for r in self.by_source.get(source, []) if start <= r[0] < end]
        invalid = int(sum(r[1] for r in rows))
        checked = int(sum(r[2] for r in rows))
        bad = [r[0] for r in rows if r[1]]
        return {"source": source, "start": iso_ms(start), "end": iso_ms(end), "checked": checked, "invalid": invalid,
                "invalid_rate": round(invalid / checked, 6) if checked else None,
                "first_violation_at": iso_ms(min(bad)) if bad else None, "by_error": [], "by_symbol": {},
                "samples": [], "note": "kịch bản bench: chỉ có số đếm, không có mẫu lỗi"}


def build_world(prepared: dict, alerts: list[dict]) -> tuple[FakeWorld, ScenarioViolations]:
    world = FakeWorld()
    series: dict[tuple[str, tuple], list] = defaultdict(list)
    for o in prepared["history"] + prepared["window"]:
        series[(o["metric"], (("source", o["source"]), ("symbol", o["symbol"])))].append((parse_ts(o["ts"]), o["value"]))
    for (metric, group), points in series.items():
        entry = world.metrics.setdefault(metric, {"unit": UNITS.get(metric, "value"), "series": []})
        entry["series"].append((dict(group), sorted(points)))
    world.alerts = [alert_to_tool_format(a) for a in alerts]
    return world, ScenarioViolations(prepared["history"] + prepared["window"])


def diagnose_heuristic(toolkit: ReadOnlyToolkit, start: str, end: str) -> dict[str, Any]:
    t0 = time.perf_counter()
    ranked = rank_from_toolbox(toolkit.toolbox, start, end, k=3)
    return {"candidates": [r["candidate_node"] for r in ranked], "elapsed_s": round(time.perf_counter() - t0, 4),
            "verified": True}


def diagnose_agent(toolkit: ReadOnlyToolkit, incident: dict) -> dict[str, Any]:
    from agent.llm.provider import OpenAICompatibleProvider
    from agent.react_agent import AgentConfig, ReActAgent

    agent = ReActAgent(toolkit=toolkit, llm=OpenAICompatibleProvider(),
                       config=AgentConfig(max_steps=8, max_tokens=60000, timeout_s=180.0))
    res = agent.diagnose(incident)
    hyps = sorted(res["hypotheses"], key=lambda h: h.get("rank", 99))
    return {"candidates": [h.get("suspected_asset") for h in hyps], "elapsed_s": res["elapsed_seconds"],
            "verified": res["status"] == "completed" and bool(hyps), "status": res["status"],
            "tokens": res["total_tokens"], "cost_usd": res["cost_usd"]}


def run(split: str, data_root: Path, agent_runs: int, profile_name: str = "legacy_three_sources") -> dict[str, Any]:
    profile = get_profile(profile_name)
    if profile.name != "legacy_three_sources" and agent_runs:
        raise ValueError("bronze profile permits offline RCA only")
    config = load_config()
    checker = ContractChecker()
    use_agent = agent_runs > 0 and bool(os.environ.get("FINOBS_LLM_API_KEY"))
    rows = []
    docs = load_scenarios(split, profile.scenarios, profile.split)
    if not docs:
        raise ValueError("no scenarios found for profile")
    for which, doc in docs:
        if not doc["ground_truth"]["is_incident"]:
            continue
        prepared = prepared_cached(doc, data_root, checker, profile.cache, profile.name)
        out = evaluate(prepared, config)
        truth = doc["ground_truth"]["root_cause"]["asset"]
        row = {"scenario_id": doc["id"], "split": which, "fault_type": doc["fault_type"], "truth": truth,
               "detected": out["row"]["detected"], "mttd_seconds": out["row"]["mttd_seconds"]}
        if profile.name == "bronze_two_sources":
            # Select RCA input independently of ground truth; evaluate truth only after diagnosis.
            if not out["alerts"]:
                rows.append(row)
                continue
            first = min(out["alerts"], key=lambda a: a["detected_at"])
        elif not out["row"]["detected"]:
            rows.append(row)
            continue
        else:
            first = None
        if profile.name == "legacy_three_sources":
            gt = prepared["ground_truths"][0]
            grace = prepared["detect_within_s"]
            cutoff = parse_ts(gt["end_ts"]) + timedelta(seconds=grace)
            matching = [a for a in out["alerts"]
                        if a.get("source") == gt["source"]
                        and (not a.get("asset") or a["asset"] == gt["affected_asset"])
                        and parse_ts(gt["start_ts"]) < parse_ts(a["detected_at"]) <= cutoff]
            if not matching:
                raise ValueError(f"Detector reported success without a matching alert: {doc['id']}")
            first = min(matching, key=lambda a: a["detected_at"])
        t = parse_ts(first["detected_at"])
        start, end = iso_ms(t - timedelta(minutes=15)), iso_ms(t + timedelta(minutes=5))
        world, violations = build_world(prepared, out["alerts"])
        raw = [f"raw.{source}.trade" for source in profile.sources]
        jobs = JOBS if profile.name == "legacy_three_sources" else {
            "producer": ([], raw), "bronze_trades": (raw, ["bronze.trades_raw"]),
            "silver_gold": JOBS["silver_gold"]}
        toolkit = ReadOnlyToolkit.from_world(world, jobs=jobs, violation_store=violations)
        h = diagnose_heuristic(toolkit, start, end)
        # Ground truth is consulted only after diagnosis, for scoring. A diagnosis
        # anchored to an early or unrelated alert is not a successful RCA.
        eligible = True
        if profile.name == "bronze_two_sources":
            gt_for_scoring = prepared["ground_truths"][0]
            eligible = (parse_ts(gt_for_scoring["start_ts"]) < t <=
                        parse_ts(gt_for_scoring["end_ts"]) + timedelta(seconds=prepared["detect_within_s"]))
            row["rca_anchor_detected_at"] = first["detected_at"]
            row["rca_anchor_eligible"] = eligible
        row["heuristic"] = {**h, "ac1": eligible and truth in h["candidates"][:1],
                            "ac3": eligible and truth in h["candidates"][:3]}
        graph = toolkit.toolbox.call("get_lineage", {"asset": "finobs:gold.ohlcv_1m", "direction": "upstream", "depth": 20})
        edges = dataset_edges((e["from"], e["to"]) for e in graph["edges"])
        obs = [o for o in prepared["history"] + prepared["window"] if start <= o["ts"] <= end
               and o["metric"] != "contract_violation_count_1m"]
        anomalies = {}
        for alert in world.alerts:
            ts, asset = alert["detected_at"], alert["asset"]
            if start <= ts <= end:
                anomalies[asset] = min(ts, anomalies.get(asset, ts))
        row["rankings"] = diagnose(obs, iso_ms(t), edges, anomalies)
        if use_agent:
            runs = [diagnose_agent(toolkit, {"incident_id": f"INC-{doc['id']}", "start": start, "end": end})
                    for _ in range(agent_runs)]
            row["agent_runs"] = [{**r, "ac1": truth in r["candidates"][:1], "ac3": truth in r["candidates"][:3]}
                                 for r in runs]
        rows.append(row)
        print(f"{doc['id']:<40} heuristic top3={h['candidates']} truth={truth}", flush=True)
    summary = summarize(rows, use_agent, agent_runs)
    summary["profile"] = profile.name
    if profile.name == "bronze_two_sources":
        summary["evaluation_scope"] = "RCA input anchored to first alert, independent of ground truth; scores remain conditional on matched detection"
    return summary


def _rate(values) -> float | None:
    values = list(values)
    return round(sum(values) / len(values), 4) if values else None


def summarize(rows: list[dict], use_agent: bool, agent_runs: int) -> dict[str, Any]:
    detected = [r for r in rows if r["detected"]]
    # Chỉ một nguồn có cảnh báo -> chỉ một ứng viên -> heuristic không thể sai. Chỉ số có ý nghĩa
    # là AC@1 trên các ca có >= 2 ứng viên (báo giả ở sàn khác rơi vào cùng cửa sổ).
    multi = [r for r in detected if len(r["heuristic"]["candidates"]) > 1]
    out = {
        "incidents": len(rows), "detected": len(detected),
        "evaluation_scope": "oracle matched alert selected using ground truth; not independent end-to-end",
        "time_metrics_note": "elapsed_s is algorithm runtime; incident-to-diagnosis is not measured",
        "heuristic": {
            "ac1_on_detected": _rate(r["heuristic"]["ac1"] for r in detected),
            "ac3_on_detected": _rate(r["heuristic"]["ac3"] for r in detected),
            "ac1_end_to_end": _rate(bool(r.get("heuristic", {}).get("ac1")) for r in rows),
            "single_candidate_incidents": len(detected) - len(multi),
            "multi_candidate_incidents": len(multi),
            "ac1_multi_candidate": _rate(r["heuristic"]["ac1"] for r in multi),
            "max_candidates": max((len(r["heuristic"]["candidates"]) for r in detected), default=0),
            "algorithm_runtime_median_s": (round(statistics.median(r["heuristic"]["elapsed_s"] for r in detected), 4)
                                 if detected else None),
            "mttdiag_median_s": None,
            # M6 đo trên agent (verify_evidence); heuristic chỉ xếp hạng, không sinh lời giải thích tự do.
            "evidence_grounded_rate": None,
        },
        "agent": {"status": "not_run",
                  "reason": ("Agent disabled by agent_runs=0" if agent_runs <= 0 else
                             "FINOBS_LLM_API_KEY unavailable; real agent not measured")},
        "rows": rows,
    }
    for name in ("heuristic", "baro", "rcd", "hybrid"):
        by_scope = {}
        for scope, group in (("all", rows), ("detected", detected), ("hard", multi)):
            credits = []
            for row in group:
                if name == "heuristic":
                    ranked = [{"rank": i, "candidate_node": a} for i, a in enumerate(
                        row.get("heuristic", {}).get("candidates", []), 1)]
                else:
                    ranked = row.get("rankings", {}).get(name, [])
                if row.get("rca_anchor_eligible") is False:
                    ranked = []
                credits.append([hit_at(ranked, row.get("truth"), k) for k in range(1, 6)])
            by_scope[scope] = {"n": len(group), "ac1": _rate(v[0] for v in credits),
                               "ac3": _rate(v[2] for v in credits), "avg5": _rate(statistics.fmean(v) for v in credits)}
        out.setdefault("ranking_metrics", {})[name] = by_scope
    if use_agent:
        runs = [run for r in detected for run in r.get("agent_runs", [])]
        per_scen_ac1 = [statistics.fmean(x["ac1"] for x in r["agent_runs"]) for r in detected if r.get("agent_runs")]
        out["agent"] = {
            "status": "run", "runs_per_scenario": agent_runs,
            "ac1": _rate(x["ac1"] for x in runs), "ac3": _rate(x["ac3"] for x in runs),
            "avg5_on_detected": _rate(statistics.fmean(row["truth"] in run["candidates"][:k] for k in range(1, 6))
                                      for row in detected for run in row.get("agent_runs", [])),
            "ac1_std_across_scenarios": round(statistics.pstdev(per_scen_ac1), 4) if per_scen_ac1 else None,
            "algorithm_runtime_median_s": round(statistics.median(x["elapsed_s"] for x in runs), 2) if runs else None,
            "mttdiag_median_s": None,
            "evidence_grounded_rate": _rate(x["verified"] for x in runs),
            "total_cost_usd": round(sum(x["cost_usd"] or 0 for x in runs), 4) if runs else None,
        }
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--split", choices=["tuning", "eval", "all"], default="eval")
    ap.add_argument("--profile", choices=PROFILES, default="legacy_three_sources")
    ap.add_argument("--data", default=None)
    ap.add_argument("--agent-runs", type=int, default=3)
    ap.add_argument("--out", default=None)
    ap.add_argument("--min-records", type=int)
    ap.add_argument("--max-missing-minutes", type=int)
    args = ap.parse_args(argv)
    profile = get_profile(args.profile)
    data_root = Path(args.data) if args.data else profile.data
    out = Path(args.out) if args.out else profile.reports
    if profile.name == "bronze_two_sources":
        legacy_out = get_profile("legacy_three_sources").reports.resolve()
        if out.resolve() == legacy_out or legacy_out in out.resolve().parents:
            ap.error("bronze profile cannot write legacy reports")
        if args.agent_runs != 0:
            ap.error("bronze profile requires --agent-runs 0; live LLM is disabled")
        if args.min_records is None or args.max_missing_minutes is None:
            ap.error("bronze profile requires an explicit temporary coverage policy")
        from evaluation.bench.preflight_s6 import check
        readiness = check(profile.scenarios, profile.split, data_root, verify_sha256=True, verify_coverage=True,
                          min_records=args.min_records, max_missing_minutes=args.max_missing_minutes,
                          progress=True, profile_name=profile.name)
        if not readiness["inputs_present"] or readiness["coverage_status"] != "PASS":
            raise ValueError("bronze profile preflight failed; RCA was not started")
    report_path = out / f"rca_{args.split}.json"
    if profile.name == "bronze_two_sources" and report_path.exists():
        ap.error("RCA report exists; choose another output directory")
    provenance_before = None
    if profile.name == "bronze_two_sources":
        selected = [{"scenario_id": doc["id"]} for _, doc in
                    load_scenarios(args.split, profile.scenarios, profile.split) if doc["ground_truth"]["is_incident"]]
        provenance_before = build_provenance(data_root, load_config(), selected, profile.name)
        if not provenance_before["git_diff_sha256"]:
            raise ValueError("cannot establish code provenance before RCA")
    summary = run(args.split, data_root, args.agent_runs, profile.name)
    if profile.name == "bronze_two_sources":
        summary["provenance"] = build_provenance(data_root, load_config(), summary["rows"], profile.name)
        for key in ("revision", "git_diff_sha256", "untracked_source_sha256", "manifest_sha256_by_day"):
            if provenance_before[key] != summary["provenance"][key]:
                raise ValueError(f"provenance changed during RCA: {key}")
        summary["provenance"]["run_start_git_diff_sha256"] = provenance_before["git_diff_sha256"]
        summary["provenance"].update({"coverage_verified": True, "capture_sha256_verified": True,
                                      "coverage_policy": readiness["coverage"]["policy"]})
    out.mkdir(parents=True, exist_ok=True)
    (out / f"rca_{args.split}.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "rows"}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
