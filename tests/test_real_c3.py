"""Offline scoring, isolation and provenance for C3. Never use a real key in tests."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent.llm.provider import LLMResponse, ScriptedFakeLLM
from evaluation.bench import real_c3 as c3


def sample():
    scenarios = {fault + "." + source: {"changed_records": 3, "result": "PASS"}
                 for fault in c3.FAULTS for source in c3.SOURCES}
    rows = []
    for label in ["control", *scenarios]:
        for minute in range(30, 52):
            for source in c3.SOURCES:
                changed = label.endswith(source) and minute > 45
                rows.append(dict(ts=f"2026-12-05T11:{minute}:00.000Z", metric="trade_count_1m",
                                 alerts=int(changed), value=1 if changed else 7,
                                 scenario=label, source=source, symbol="BTC-USD",
                                 event_id="secret-id", raw="secret-raw"))
    return dict(injection_window=["2026-12-05T11:45:00.000Z", "2026-12-05T11:50:00.000Z"],
                warmup_end="2026-12-05T11:40:00.000Z", rows=rows, scenarios=scenarios)


class RealC3Test(unittest.TestCase):
    def test_blind_payload(self):
        data = sample()
        label = next(iter(data["scenarios"]))
        points, pivot, anomalies, summary = c3.window(data, label)
        self.assertEqual(pivot, "2026-12-05T11:46:00.000Z")
        self.assertEqual(len(points), 40)
        self.assertEqual(anomalies, {c3.asset("binance"): pivot})
        self.assertEqual(summary["binance"]["trade_count_1m"], [7, 7, 1, 1, 1, 5])
        self.assertEqual(summary["coinbase"]["trade_count_1m"], [7, 7, 7, 7, 7, 0])
        tools = c3.ObservationTool(summary)
        payload = json.dumps(tools.call("read_metrics", {}))
        for private in (label, "FT02", "secret-", "truth"):
            self.assertNotIn(private, payload)
        self.assertIn("error", tools.call("read_config", {}))
        self.assertIn("error", tools.call("read_metrics", {"symbol": "test"}))

    def test_missing_data(self):
        data = sample()
        with self.assertRaisesRegex(ValueError, "coverage"):
            c3.window(data, "no-such-case")

    def test_provenance(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "altered.json"
            path.write_bytes(b"{}")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                c3.load_report(path)

    def test_balanced_cases_and_missing_agent(self):
        cases, _ = c3.prepare(sample())
        self.assertEqual(len(cases), 8)
        for source in c3.SOURCES:
            self.assertEqual(sum(c["source"] == source for c in cases), 4)
        rows = c3.aggregate(cases)
        self.assertEqual([r["n"] for r in rows], [8, 8, 8, 8, 0])
        self.assertIsNone(rows[-1]["ac1"])
        self.assertEqual(rows[-1]["status"], "not_run")

    def test_reverse_order_changes_only_top_level_serialization(self):
        data = sample()
        _, _, _, metrics = c3.window(data, next(iter(data["scenarios"])))
        reverse = c3.reversed_summary(metrics)
        self.assertEqual(list(metrics), ["binance", "coinbase"])
        self.assertEqual(list(reverse), ["coinbase", "binance"])
        self.assertEqual(metrics, reverse)
        self.assertEqual(list(metrics["binance"]), list(reverse["binance"]))
        self.assertNotEqual(json.dumps(metrics), json.dumps(reverse))
        with self.assertRaises(ValueError):
            c3.reversed_summary(reverse)

    def test_reverse_checks_never_pool_results(self):
        cases, _ = c3.prepare(sample())
        with self.assertRaisesRegex(ValueError, "complete first pass"):
            c3.order_check(cases, [])
        trials = []
        for i, case in enumerate(cases):
            first = dict(method="agent", top1=[case["truth"]], status="completed", ac1=1,
                         tokens=400, verified_citations=1, elapsed_seconds=2)
            case["rows"].append(first)
            rerun = dict(first, id=case["id"])
            if i == 0:
                rerun.update(top1=[c3.asset("coinbase")], ac1=0)
            if i == 1:
                rerun.update(top1=[], ac1=0, status="abstained", verified_citations=0)
            trials.append(rerun)
        check = c3.order_check(cases, trials)
        self.assertEqual(check["paired"], 7)
        self.assertEqual(check["changed"], 1)
        self.assertEqual(check["unchanged"], 6)
        self.assertEqual(check["ac1"], 6 / 8)
        self.assertEqual(check["binance_picks"], 3)
        self.assertEqual(check["coinbase_picks"], 4)
        self.assertEqual(c3.aggregate(cases)[-1]["ac1"], 1)
        with self.assertRaisesRegex(ValueError, "one replicate"):
            c3.order_check(cases, trials * 2)

    def test_source_alignment_and_unverified_citations(self):
        data = sample()
        _, _, _, summary = c3.window(data, next(iter(data["scenarios"])))
        for field, expected in [(["binance", "trade_count_1m", 3], 1),
                                (["coinbase", "trade_count_1m", 3], 0),
                                (["binance", "trade_count_1m", 0], 0),
                                (["binance", "made_up", 2], 0)]:
            citation = {"tool": "read_metrics", "path": field, "call_id": "call_001"}
            target = c3.asset("binance")
            hypothesis = {"rank": 1, "suspected_asset": target, "evidence": [citation]}
            provider = ScriptedFakeLLM([
                LLMResponse("", tool_calls=[{"name": "read_metrics", "args": {}}]),
                LLMResponse(json.dumps({"hypotheses": [hypothesis]})),
            ])
            with patch("evaluation.bench.agent_benchmark.MODEL", "ScriptedFakeLLM"):
                score = c3.classify(summary, provider, target, "FT02_volume_loss")
            self.assertEqual(score["ac1"], expected)
            self.assertIsNone(score["ac3"])

    def test_published_scores_and_paired_trials_are_reproducible_offline(self):
        report = json.loads((c3.EVIDENCE / "real-c3.json").read_bytes())
        pilot = json.loads(c3.SUMMARY.read_bytes())
        self.assertEqual(report["snapshot_id"], pilot["snapshot_id"])
        self.assertEqual(report["input_sha256"], pilot["execution"]["report_sha256"])
        self.assertEqual(report["prompt_sha256"], c3.SIGNATURE)
        cases, check = report["cases"], report["order_check"]
        self.assertEqual(report["rows"], c3.aggregate(cases))
        self.assertEqual(check, c3.order_check(cases, check["trials"]))
        self.assertEqual(check["paired"], report["n_scenarios"])
        for case, trial in zip(cases, check["trials"], strict=True):
            self.assertEqual(trial["id"], case["id"])
            self.assertEqual(case["truth"], c3.asset(case["source"]))
            first = next(r for r in case["rows"] if r["method"] == "agent")
            for row in [first, trial]:
                self.assertEqual(row["model"], report["model"])
                self.assertEqual(row["ac1"], int(row["top1"] == [case["truth"]]))
                self.assertGreater(row["verified_citations"], 0)

    @unittest.skipUnless(c3.INPUT.is_file(), "Local capture required")
    def test_pinned_capture_and_reproducible_baselines(self):
        report, digest = c3.load_report()
        cases, _ = c3.prepare(report)
        self.assertEqual(len(digest), 64)
        self.assertEqual([r["ac1"] for r in c3.aggregate(cases)[:4]], [.875, .5, .625, .875])
        self.assertEqual(sum(c["detector_hit"] for c in cases), 6)
        self.assertEqual(c3.aggregate(cases)[0]["detection_gated_ac1"], 6 / 8)
        self.assertEqual(c3.aggregate(cases)[0]["conditional_ac1"], 1)
        self.assertEqual(sum(c["pre_window_changes"] > 0 for c in cases), 7)
