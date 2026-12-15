"""C3: compare rankers on matched, labeled perturbations of the original two-source BTC pilot.

No external access by default. Explicit --with-agent uses only a short-lived demo Groq key.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import timedelta
import hashlib
import json
from pathlib import Path
from statistics import mean, median
import time

from agent.llm.provider import OpenAICompatibleProvider
from agent.react_agent import AgentConfig, ReActAgent
from api.demo_key import demo_key
from evaluation.bench.agent_benchmark import MODEL, agent_score, score
from observability.rca.heuristic import rank_candidates
from observability.rca.live_rca import iso_ms, parse_ts, static_lineage_edges
from observability.rca.methods import diagnose

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "docs/integration/real-data/evidence"
INPUT = ROOT / "reports/integration/pilot-20261205T1100Z-laptop-dir-20261212/historical.json"
SUMMARY = EVIDENCE / "historical-summary.json"
SOURCES = ("binance", "coinbase")
FAULTS = ("FT02_volume_loss", "FT03_duplicate_events", "FT06_clock_skew", "FT10_cross_source_mismatch")
METRICS = ("trade_count_1m", "trade_id_gap_missing_1m", "trade_id_duplicate_count_1m",
           "trade_id_out_of_order_count_1m", "close_price", "ingest_delay_p95_ms",
           "last_live_trade_age_seconds", "null_price_count_1m", "contract_violation_count_1m")
PROMPT = """Điều tra một cửa sổ BTC có một lỗi tiêm vào một nguồn. Không biết sàn đích.
Gọi read_metrics với {}. Hai nguồn có cùng vai trò, cùng đi vào Bronze. Hãy so sánh biến động
trong 5 phút với nền 15 phút của chính từng nguồn và nguồn kia, kể cả khi không có cảnh báo.
Mỗi mảng gồm: [trung vị nền, cực đại nền, nhỏ nhất sau, trung vị sau, lớn nhất sau, số cảnh báo sau].
Có thể có bất thường nền. Không coi mọi cảnh báo là nguyên nhân. Xếp đúng một tài sản ở hạng 1:
finobs:raw.binance.trade hoặc finobs:raw.coinbase.trade. Không thêm ứng viên khác.
Sau khi gọi công cụ chỉ trả JSON, thay các giá trị mẫu. Dùng đúng call_id nội bộ và đường dẫn
tới một số đo sau thời điểm lỗi của nguồn đã chọn (chỉ số 2, 3, 4, hoặc 5).
{"hypotheses":[{"rank":1,"suspected_asset":"<asset>","root_cause":"<một câu ngắn>",
"evidence":[{"tool":"read_metrics","call_id":"call_001","path":["<nguồn>","<metric>",3]}]}]}"""
SIGNATURE = hashlib.sha256(PROMPT.encode()).hexdigest()


def asset(source):
    return f"finobs:raw.{source}.trade"


def load_report(path=INPUT, summary=SUMMARY):
    payload = path.read_bytes()
    expected = json.loads(summary.read_bytes())
    digest = hashlib.sha256(payload).hexdigest()
    if digest != expected["execution"]["report_sha256"]:
        raise ValueError("Metric archive SHA-256 mismatch")
    report = json.loads(payload)
    if report["snapshot_id"] != expected["snapshot_id"] or len(report["rows"]) != expected["metric_rows"]:
        raise ValueError("Metric archive does not match pilot")
    return report, digest


def window(report, label):
    """Use clock boundaries, never select the pivot from the target source or matching alerts."""
    start, end = map(parse_ts, report["injection_window"])
    lo, split, last = iso_ms(start - timedelta(minutes=15)), iso_ms(start), iso_ms(end)
    pivot = iso_ms(start + timedelta(minutes=1))
    points, anomalies, buckets = [], {}, defaultdict(list)
    for row in report["rows"]:
        ts = row["ts"]
        if not lo < ts <= last or row["metric"] not in METRICS or row["source"] not in SOURCES:
            continue
        expected = "control" if ts <= report["warmup_end"] else label
        if row["scenario"] != expected:
            continue
        node = asset(row["source"])
        point = dict(asset=node, ts=ts, metric=row["metric"], symbol=row["symbol"], value=row["value"])
        points.append(point)
        buckets[row["source"], row["metric"]].append(row)
        if ts > split and row["alerts"]:
            anomalies[node] = min(ts, anomalies.get(node, ts))
    summary = {}
    for source in SOURCES:
        summary[source] = {}
        for metric in METRICS:
            rows = buckets[source, metric]
            if metric == "trade_count_1m" and len({r["ts"] for r in rows}) != 20:
                raise ValueError("Missing minute coverage")
            before = [r["value"] for r in rows if r["ts"] <= split and r["value"] is not None]
            after = [r["value"] for r in rows if r["ts"] > split and r["value"] is not None]
            if before and after:
                summary[source][metric] = [round(v, 4) for v in (
                    median(before), max(before), min(after), median(after), max(after),
                    sum(r["alerts"] for r in rows if r["ts"] > split))]
    return points, pivot, anomalies, summary


class ObservationTool:
    def __init__(self, summary):
        self.summary = summary

    def definitions(self):
        return [dict(name="read_metrics", description="Thống kê tổng hợp theo sàn và metric",
                     input_schema=dict(type="object", properties={}, additionalProperties=False))]

    def call(self, name, args):
        if name != "read_metrics" or args:
            return {"error": "Chỉ dùng read_metrics với {}"}
        return self.summary


def classify(summary, provider, truth, fault):
    agent = ReActAgent(toolkit=ObservationTool(summary), llm=provider,
                       config=AgentConfig(max_steps=3, max_tokens=5500, timeout_s=115))
    agent.system_prompt = PROMPT
    report = agent.diagnose({"incident_id": "BTC", "task": "Xếp hạng nguồn theo tín hiệu thay đổi."})
    if report["status"] == "completed":
        hypotheses = report["hypotheses"]
        h = hypotheses[0]
        paths = [ev.get("path") for ev in h["evidence"]]
        valid = (len(hypotheses) == 1 and h.get("rank") == 1 and
                 all(isinstance(p, list) and len(p) == 3 and p[0] in SOURCES
                     and asset(p[0]) == h.get("suspected_asset") and p[1] in METRICS
                     and p[2] in (2, 3, 4, 5) for p in paths))
        if not valid:
            report.update(status="invalid_citation_or_rank", hypotheses=[])
    result = agent_score(report, truth, fault)
    result.pop("fault_type_hit")
    # This protocol asks for one prediction only.
    result.update(ac3=None, prompt_version="C3-aggregate-v1", failed_tools=len(result["failed_tools"]))
    return result


def prepare(report):
    cases = []
    summaries = {}
    control = {(r["ts"], r["source"], r["metric"]): r["value"]
               for r in report["rows"] if r["scenario"] == "control"}
    edges = static_lineage_edges()
    for fault in FAULTS:
        for source in SOURCES:
            label = f"{fault}.{source}"
            values, pivot, anomalies, summary = window(report, label)
            truth = asset(source)
            ranks = diagnose(values, pivot, edges, anomalies)
            heuristic = rank_candidates(edges, anomalies, shared_ranks=True)
            ranks = {"heuristic": heuristic, **ranks}
            rows = [score(name, ranked, truth) for name, ranked in ranks.items()]
            scenario = report["scenarios"][label]
            # Injection uses receipt time while feature bins use event time. Flag boundary spillover.
            shifted = sum(v["ts"] < pivot and v["value"] !=
                          control.get((v["ts"], v["asset"].split(".")[1], v["metric"])) for v in values)
            cases.append(dict(id=label, pre_window_changes=shifted, source=source, fault_type=fault, truth=truth,
                              changed_records=scenario["changed_records"], detector_hit=scenario["result"] == "PASS",
                              rows=rows))
            summaries[label] = summary
    return cases, summaries


def aggregate(cases):
    results = []
    for method in ("heuristic", "baro", "rcd", "hybrid", "agent"):
        selected = [row for c in cases for row in c["rows"] if row["method"] == method]
        detected = [r for c in cases if c["detector_hit"] for r in c["rows"] if r["method"] == method]
        times = [r["elapsed_seconds"] for r in selected if r["elapsed_seconds"] is not None]
        n = len(selected)
        results.append(dict(method=method, n=n, correct=sum(r["ac1"] for r in selected),
                            ac1=mean(r["ac1"] for r in selected) if n else None,
                            detection_gated_ac1=sum(r["ac1"] for r in detected)/n if n else None,
                            detected_n=len(detected),
                            conditional_ac1=mean(r["ac1"] for r in detected) if detected else None,
                            ac3=mean(r["ac3"] for r in selected) if n and method != "agent" else None,
                            status="completed" if n == len(cases) else "partial" if n else "not_run",
                            accepted=sum(r["status"] == "completed" for r in selected),
                            median_s=median(times) if times else None,
                            tokens=sum(r["tokens"] or 0 for r in selected),
                            verified_citations=sum(r["verified_citations"] or 0 for r in selected)))
    return results


def reversed_summary(summary):
    if tuple(summary) != SOURCES:
        raise ValueError("Unexpected source ordering")
    return dict(reversed(summary.items()))


def order_check(cases, trials):
    """Keep the paired replicate separate from the main scores, including failed answers."""
    originals = {c["id"]: row for c in cases for row in c["rows"] if row["method"] == "agent"}
    if len(originals) != len(cases) or len(set(t["id"] for t in trials)) != len(trials):
        raise ValueError("Need a complete first pass and at most one replicate per case")
    pairs = [(originals[t["id"]]["top1"], t["top1"]) for t in trials
             if t["top1"] and originals[t["id"]]["top1"]]
    changed = sum(x != y for x, y in pairs)
    return dict(status="completed" if len(trials) == len(cases) else "partial",
                source_order=list(reversed(SOURCES)), n=len(trials), trials=trials, paired=len(pairs),
                changed=changed, unchanged=len(pairs) - changed,
                binance_picks=sum(t["top1"] == [asset("binance")] for t in trials),
                coinbase_picks=sum(t["top1"] == [asset("coinbase")] for t in trials),
                correct=sum(t["ac1"] for t in trials),
                ac1=mean(t["ac1"] for t in trials) if trials else None,
                tokens=sum(t["tokens"] for t in trials),
                median_s=median(t["elapsed_seconds"] for t in trials) if trials else None,
                verified_citations=sum(t["verified_citations"] for t in trials))


def save(out, report, digest, cases, trials=None):
    result = dict(scope="real_capture_injected", n_scenarios=len(cases), model=MODEL,
                  snapshot_id=report["snapshot_id"], input_sha256=digest, prompt_sha256=SIGNATURE,
                  start=report["start"], end=report["end"], injection_window=report["injection_window"],
                  rows=aggregate(cases), cases=cases,
                  note="8 ca tiêm lỗi trên cùng 1 giờ BTC thật của 2 sàn, biết trước khoảng thời gian. "
                       "Chấm nguồn gây lỗi, chia điểm nếu đồng hạng. AC@3 không phân biệt được hai nguồn. "
                       "Groq chỉ dự đoán một nguồn. Kết quả không đo độ chính xác trên sự cố tự nhiên.")
    if trials is not None:
        result["order_check"] = order_check(cases, trials)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    tmp.write_text(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2) + "\n",
                   encoding="utf-8", newline="\n")
    tmp.replace(out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--with-agent", action="store_true", help="Allow calls to the demo Groq model")
    parser.add_argument("--reverse-order", action="store_true", help="One additional trial per case after a full run")
    parser.add_argument("--out", type=Path, default=ROOT / "reports/integration/llm/real-c3.json")
    args = parser.parse_args()
    report, digest = load_report()
    cases, summaries = prepare(report)
    trials = None
    if args.out.exists():
        previous = json.loads(args.out.read_bytes())
        if (previous["input_sha256"], previous["prompt_sha256"]) != (digest, SIGNATURE):
            raise ValueError("Use a fresh output path for a different experiment")
        trials = previous.get("order_check", {}).get("trials")
        for case, saved in zip(cases, previous["cases"], strict=True):
            if case["id"] != saved["id"]:
                raise ValueError("Scenario order mismatch")
            case["rows"].extend(row for row in saved["rows"] if row["method"] == "agent")
    if args.reverse_order:
        if not args.with_agent:
            parser.error("--reverse-order also requires --with-agent")
        trials = trials or []
        order_check(cases, trials)
    save(args.out, report, digest, cases, trials)
    if args.with_agent:
        for case in cases:
            if args.reverse_order:
                if any(t["id"] == case["id"] for t in trials):
                    continue
                if sum(t["tokens"] for t in trials) >= 24500:
                    break
            elif any(row["method"] == "agent" for row in case["rows"]):
                continue
            key = demo_key()
            if not key:
                print("No active demo key. Saved results before stopping.")
                break
            provider = OpenAICompatibleProvider(api_key=key, model=MODEL, base_url="https://api.groq.com/openai/v1",
                                                max_retries=2, timeout_s=35)
            summary = summaries[case["id"]]
            if args.reverse_order:
                summary = reversed_summary(summary)
            result = classify(summary, provider, case["truth"], case["fault_type"])
            print(case["id"], result["status"], result["tokens"], result["ac1"], flush=True)
            if result["status"] in {"provider_error", "rate_limited", "timeout"}:
                break
            if args.reverse_order:
                trials.append(dict(id=case["id"], **result))
            else:
                case["rows"].append(result)
            save(args.out, report, digest, cases, trials)
            if case is not cases[-1]:
                time.sleep(25)
    print(json.dumps(aggregate(cases)))


if __name__ == "__main__":
    main()
