"""Test the case boundary and genuine ReAct tool flow without network access."""
from datetime import datetime
import json
import unittest
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
import duckdb

from agent.llm.provider import LLMResponse
from api import demo_ai as api


class InvestigateTest(unittest.TestCase):
    def setUp(self):
        app = FastAPI()
        app.include_router(api.router)
        app.state.summary = {"snapshot_id": "local-test"}
        app.state.batch = True
        db = app.state.db = self.enterContext(duckdb.connect(config={"threads": 1}))
        db.execute("""CREATE TABLE counts AS SELECT 'binance' AS source, 'BTC-USDT' AS symbol_canonical,
            TIMESTAMPTZ '2026-12-05 11:00:00+00' AS minute, 23 AS bronze, 1 AS late, 20 AS silver""")
        db.execute("CREATE TABLE bars AS SELECT *, silver AS trade_count FROM counts")
        self.client = self.enterContext(TestClient(app, client=("127.0.0.1", 9000)))
        self.key = self.enterContext(patch("api.demo_ai.demo_key", return_value=None))
        self.query = self.enterContext(patch("agent.demo_cases.TrinoClient.query", return_value=[
            {"ts": int(datetime.fromisoformat("2026-12-05T11:00:00Z").timestamp()), "n": 20}]))

    def post(self, mode="local", case="BTC-GAP", **kwargs):
        return self.client.post("/demo/ai/investigate", json=dict(mode=mode, case_id=case, **kwargs),
                                headers={"X-FinObs-Demo": "1"})

    def test_forbidden_requests(self):
        self.assertEqual(self.post(mode="llm").status_code, 409)
        self.assertEqual(self.post(case="invalid").status_code, 422)
        self.assertEqual(self.post(case="INC-S002").status_code, 422)
        self.assertEqual(self.post(sql="SELECT * FROM users").status_code, 422)
        self.assertEqual(self.client.post("/demo/ai/investigate", json=dict(mode="local", case_id="BTC-GAP"))
                         .status_code, 403)
        self.query.assert_not_called()

    def test_no_silent_fallback_on_mismatch(self):
        self.query.return_value = []
        self.assertEqual(self.post().status_code, 503)
        self.query.side_effect = TimeoutError()
        result = self.post().json()
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["sources"][-1]["status"], "error")

    def test_reconcile(self):
        resp = self.post().json()
        self.assertEqual(resp["status"], "completed")
        self.assertTrue(resp["hypotheses"][0]["verified"])
        self.assertEqual(resp["total_tokens"], 0)
        self.assertEqual(resp["sources"][1]["name"], "Trino / Iceberg")
        self.assertEqual(self.client.get("/demo/ai").json()["recent"], resp)

    def test_llm_evidence_is_checked_against_case(self):
        self.key.return_value = "do-not-expose"
        for path, status in [(["bronze"], "completed"), (["fabricated"], "rejected_unverified")]:
            call = LLMResponse("", tool_calls=[dict(name="read_metrics", args={})])
            citation = dict(tool="read_metrics", call_id="call_001", path=path)
            answer = LLMResponse(json.dumps(dict(hypotheses=[dict(root_cause="kiểm tra", evidence=[citation])])))
            with patch.object(api.OpenAICompatibleProvider, "complete", side_effect=[call, answer]):
                response = self.post("llm")
            self.assertNotIn("do-not-expose", response.text)
            self.assertEqual(response.json()["status"], status)
            self.assertNotIn("trace", response.json())

    def test_integration_case(self):
        with patch("agent.demo_cases.postgres", return_value=dict(total=2, counts=[2])), \
                patch("agent.demo_cases.lineage", return_value=dict(jobs=["job"])):
            resp = self.post(case="IT-CONTRACT").json()
        self.assertEqual(resp["status"], "completed")
        self.assertEqual(resp["sources"][1]["name"], "Marquez")
        self.assertEqual(resp["hypotheses"][0]["evidence"][-1]["excerpt"], '"integer"')
        self.query.assert_not_called()
