"""Tests for fixture handling and scoring. No real API key or external service required."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

import yaml

from agent.react_agent import ReActAgent
from agent.tools.readonly_tools import ReadOnlyToolkit
from evaluation.bench import agent_benchmark as bench


class BenchmarkTest(unittest.TestCase):
    def setUp(self):
        self.toolkit = ReadOnlyToolkit()
        self.report = ReActAgent(toolkit=self.toolkit).diagnose({"incident_id": "INC-S002"})
        self.scenario = yaml.safe_load(bench.SCENARIO.read_bytes())

    def test_disallow_scripted_llm(self):
        with self.assertRaises(ValueError):
            bench.agent_score(self.report, "x", "y")

    def test_reject_tampered_incident_before_scoring(self):
        self.report["trace"][0]["actions"][0]["result"]["alerts"]["count"] = -1
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "trial.json"
            path.write_text(json.dumps(self.report), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "observation"):
                bench.archived_trial(path, self.toolkit, self.scenario)

    def test_invalid_evidence_does_not_receive_credit(self):
        self.report["hypotheses"][0]["evidence"][0]["excerpt"] = "invented"
        with mock.patch.object(bench, "MODEL", "ScriptedFakeLLM"):
            with self.assertRaisesRegex(ValueError, "citation"):
                bench.agent_score(self.report, "finobs:raw.binance.trade", "FT07_schema_drift")

    def test_rejected_answer_is_a_miss(self):
        self.report.update(hypotheses=[], status="rejected_unverified")
        with mock.patch.object(bench, "MODEL", "ScriptedFakeLLM"):
            row = bench.agent_score(self.report, "finobs:raw.binance.trade", "FT07_schema_drift")
        self.assertEqual((row["ac1"], row["verified_citations"], row["n"]), (0, 0, 1))

    def test_asset_and_fault_type_are_distinct(self):
        with mock.patch.object(bench, "MODEL", "ScriptedFakeLLM"):
            row = bench.agent_score(self.report, "finobs:raw.binance.trade", "FT99")
        self.assertEqual(row["ac1"], 1)
        self.assertFalse(row["fault_type_hit"])

    def test_fixture_is_local_by_default(self):
        with mock.patch("urllib.request.urlopen", side_effect=AssertionError("network access")):
            result = bench.fixtures()
        self.assertEqual(result["llm"], "not_run")
        self.assertEqual(result["n_scenarios"], 3)
        for trial in result["cases"]:
            self.assertEqual([r["method"] for r in trial["rows"]], ["heuristic", "baro", "rcd", "hybrid"])

    def test_paired_trial_sends_no_source_or_scenario_name(self):
        env = {"FINOBS_LLM_BASE_URL": "https://api.groq.com/openai/v1", "FINOBS_LLM_API_KEY": "gsk_mock"}
        response = {"choices": [{"message": {"content": '{"hypotheses":[]}'}}],
                    "usage": {"total_tokens": 10}}
        with mock.patch.dict(os.environ, env), mock.patch(
                "agent.llm.provider.OpenAICompatibleProvider._post", return_value=response) as post:
            result = bench.fixtures(with_agent=True)
        self.assertEqual(post.call_count, 3)
        for index, call in enumerate(post.call_args_list):
            prompt = json.loads(json.loads(call.args[0])["messages"][1]["content"])["incident"]
            self.assertEqual(set(prompt), {"incident_id", "start", "end"})
            self.assertEqual(prompt["incident_id"], f"TEST-{index + 1}")
            self.assertEqual(result["cases"][index]["rows"][-1]["status"], "rejected_unverified")

    def test_cannot_forward_a_different_providers_key(self):
        with mock.patch.dict(os.environ, {"FINOBS_LLM_API_KEY": "different-service"}, clear=True):
            with self.assertRaisesRegex(ValueError, "Groq"):
                bench.fixtures(with_agent=True)
