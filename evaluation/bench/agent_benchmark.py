"""Compare the recorded Groq runs on S002 and the four FinObs asset rankers.

Run with python -m evaluation.bench.agent_benchmark. No API request by default.
"""
from __future__ import annotations

import argparse
from datetime import timedelta
import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml

from agent.react_agent import AgentConfig, ReActAgent, verify_evidence
from agent.tools import fake_world
from agent.tools.readonly_tools import ReadOnlyToolkit
from observability.rca.heuristic import rank_candidates
from observability.rca.methods import diagnose, hit_at

ROOT = Path(__file__).resolve().parents[2]
REPORTS = ROOT / "reports/integration/llm"
SCENARIO = ROOT / "evaluation/scenarios/S002_binance_schema_drift.yaml"
MODEL = "openai/gpt-oss-120b"


def score(method, ranked, truth, **details):
    ac1 = hit_at(ranked, truth, 1)
    return {
        "method": method, "n": 1, "correct": int(ac1 == 1), "ac1": ac1,
        "ac3": hit_at(ranked, truth, 3),
        "top1": sorted(r["candidate_node"] for r in ranked if r["rank"] == 1),
        "status": "completed" if ranked else "abstained", "model": None, "prompt_version": None,
        "verified_citations": None, "elapsed_seconds": None, "tokens": None, **details,
    }


def baselines(observations, alerts, jobs, truth):
    """Use the first alert as pivot. Score labels enter only after ranking."""
    edges = {("finobs:" + x, "finobs:" + y) for parents, children in jobs.values()
             for x in parents for y in children}
    anomalies = {}
    for alert in sorted(alerts, key=lambda a: a["detected_at"]):
        anomalies.setdefault(alert["asset"], alert["detected_at"])
    if not anomalies:
        raise ValueError("No alerts in incident window")
    heuristic = rank_candidates(edges, anomalies, k=len(anomalies), shared_ranks=True)
    ranks = diagnose(observations, min(anomalies.values()), edges, anomalies)
    return [score(name, ranked, truth) for name, ranked in {"heuristic": heuristic, **ranks}.items()]


def agent_score(report, truth, fault_type):
    """Recheck the retained evidence against successful actions, independently of 'verified'."""
    if report.get("llm_model") != MODEL:
        raise ValueError("Expected a GPT-OSS-120B trace")
    calls = report["llm_calls"]
    if report["total_tokens"] != sum(c["tokens"] for c in calls):
        raise ValueError("Inconsistent token usage")
    actions = [a for row in report["trace"] for a in row["actions"]]
    successful = {a["call_id"]: a for a in actions if "error" not in a["result"]}
    observations = {cid: json.dumps(a["result"], ensure_ascii=False) for cid, a in successful.items()}
    names = {cid: a["tool"] for cid, a in successful.items()}
    accepted, errors = verify_evidence(report["hypotheses"], observations, names)
    if errors or accepted != report["hypotheses"]:
        raise ValueError("Unverified hypothesis or invalid citation in the saved report")
    if bool(accepted) != (report["status"] == "completed"):
        raise ValueError("Inconsistent diagnosis status")
    ranked = [{"rank": h["rank"], "candidate_node": h["suspected_asset"]} for h in accepted]
    return score(
        "agent", ranked, truth, status=report["status"], model=MODEL,
        prompt_version=report["prompt_version"], elapsed_seconds=report["elapsed_seconds"],
        tokens=report["total_tokens"], cost_usd=report["cost_usd"],
        verified_citations=sum(len(h["evidence"]) for h in accepted),
        rejected_citations=len(report["verification_errors"]),
        failed_tools=[a["tool"] for a in actions if "error" in a["result"]],
        fault_type_hit=any(h["rank"] == 1 and h.get("fault_type") == fault_type for h in accepted),
    )


def archived_trial(path, toolkit, scenario):
    payload = path.read_bytes()
    report = json.loads(payload)
    if report["incident_id"] != "INC-S002" or report["total_tokens"] <= 0:
        raise ValueError("Expected recorded S002 LLM calls")
    actions = [a for row in report["trace"] for a in row["actions"]]
    args = {"incident_id": "INC-S002", "source": "binance", **scenario["input"]["window"]}
    expected = toolkit.call("read_incident", args)
    if not actions or actions[0]["tool"] != "read_incident" or actions[0]["args"] != args:
        raise ValueError("S002 incident context differs from the benchmark")
    if actions[0]["result"] != expected:
        raise ValueError("Recorded S002 observation differs from the deterministic fixture")
    truth = scenario["ground_truth"]
    row = agent_score(report, truth["root_cause"]["asset"], truth["fault_type"])
    row["sha256"] = hashlib.sha256(payload).hexdigest()
    return row


def archived(directory=REPORTS):
    scenario = yaml.safe_load(SCENARIO.read_bytes())
    truth = scenario["ground_truth"]["root_cause"]["asset"]
    toolkit = ReadOnlyToolkit()
    world = toolkit.toolbox.world
    obs = []
    for metric, entry in world.metrics.items():
        for group, points in entry["series"]:
            asset = group.get("asset") or f"finobs:raw.{group['source']}.trade"
            obs.extend({"ts": fake_world.iso(ts), "metric": metric, "value": value,
                        "asset": asset, "symbol": group.get("symbol_canonical", "")}
                       for ts, value in points)
    rows = baselines(obs, world.alerts, fake_world.JOBS, truth)
    for name in ("first-test.json", "second-test.json"):
        rows.append(archived_trial(directory / name, toolkit, scenario))
    return {
        "scope": "synthetic_fixture", "n_scenarios": 1, "scenario_id": scenario["id"],
        "truth": truth, "fault_type": scenario["ground_truth"]["fault_type"], "rows": rows,
        "note": "Một sự cố Binance mô phỏng có nhãn. Hai lượt điều tra bằng Groq dùng hai "
                "phiên bản prompt và có gợi ý nguồn Binance. AC@1 chấm tài sản gốc, mỗi phiên bản "
                "chỉ có một lần chạy. Kết quả chưa đại diện cho độ chính xác trên dữ liệu thật.",
    }


def fixtures(with_agent=False):
    """Benchmark the three fixed fault recipes on synthetic BTC minutes, with no source hint."""
    from evaluation.bench import run_sprint6_eval as ev
    from evaluation.bench.run_rca_eval import JOBS, build_world
    from observability.detectors.features import ContractChecker, iso_ms, parse_ts
    from observability.detectors.suite import load_config, run_suite
    from tests.test_sprint6_eval import DAY, NATIVE, T0, make_day_pack

    provider = None
    if with_agent:
        from agent.llm.provider import OpenAICompatibleProvider

        url = "https://api.groq.com/openai/v1"
        if not os.getenv("FINOBS_LLM_API_KEY", "").startswith("gsk_") or (
                os.getenv("FINOBS_LLM_BASE_URL", "").rstrip("/") != url):
            raise ValueError("Cần khóa Groq và FINOBS_LLM_BASE_URL=https://api.groq.com/openai/v1")
        provider = OpenAICompatibleProvider(base_url=url, model=MODEL)
    recipes = ("S206_binance_stale_btc", "S216_coinbase_volloss_eth", "S226_kraken_dup_sol")
    selected = {doc["id"]: doc for _, doc in ev.load_scenarios("eval")}
    start = T0 + timedelta(minutes=50)
    window = {"start": iso_ms(start), "end": iso_ms(start + timedelta(minutes=30))}
    config, checker, cases = load_config(), ContractChecker(), []
    with TemporaryDirectory() as tmp:
        root = make_day_pack(Path(tmp))
        for index, name in enumerate(recipes):
            doc = selected[name]
            source = doc["input"]["sources"][0]
            doc["input"].update(dataset=DAY, symbols=[NATIVE[source]], window=window)
            prep = ev.prepare(doc, root, checker)
            # S6 validates schemas only on the injected source. Suppress that asymmetric
            # signal in this non-schema cohort, for both the detectors and the agent.
            for section in ("history", "window"):
                prep[section] = [o for o in prep[section] if o["metric"] != "contract_violation_count_1m"]
            alerts = run_suite(prep["window"], config, history=prep["history"])
            if not alerts:
                raise ValueError(f"No detector alert for fixed recipe {name}")
            pivot = min(parse_ts(a["detected_at"]) for a in alerts)
            lo, hi = iso_ms(pivot - timedelta(minutes=15)), iso_ms(pivot + timedelta(minutes=5))
            alerts = [a for a in alerts if lo <= a["detected_at"] < hi]
            for section in ("history", "window"):
                prep[section] = [o for o in prep[section] if lo <= o["ts"] < hi]
            world, violations = build_world(prep, alerts)
            toolkit = ReadOnlyToolkit.from_world(world, jobs=JOBS, violation_store=violations)
            truth = doc["ground_truth"]["root_cause"]["asset"]
            rows = baselines(prep["history"] + prep["window"], world.alerts, JOBS, truth)
            if provider:
                agent = ReActAgent(toolkit=toolkit, llm=provider,
                                   config=AgentConfig(max_steps=5, max_tokens=12000, timeout_s=180))
                report = agent.diagnose({"incident_id": f"TEST-{index + 1}", "start": lo, "end": hi})
                rows.append(agent_score(report, truth, doc["fault_type"]))
            cases.append({"scenario_id": name, "truth": truth, "fault_type": doc["fault_type"],
                          "window": {"start": lo, "end": hi}, "rows": rows})
    return {"scope": "synthetic_btc", "n_scenarios": len(cases),
            "llm": "attempted" if provider else "not_run", "cases": cases}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", action="store_true", help="Run labeled synthetic BTC trials")
    parser.add_argument("--with-agent", action="store_true", help="Allow Groq API calls on synthetic trials")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    if args.with_agent and not args.fixture:
        parser.error("--with-agent requires --fixture")
    if args.fixture:
        result = fixtures(args.with_agent)
        name = "fixture-groq.json" if args.with_agent else "fixture-baselines.json"
    else:
        result, name = archived(), "agent-benchmark.json"
    path = args.out or REPORTS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(f"{path} ({result['n_scenarios']} scenarios)")


if __name__ == "__main__":
    main()
