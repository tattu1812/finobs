"""Exercise the Streamlit action boundary without a running dashboard, API or LLM."""
import io
import json
import os
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch
import urllib.error

APP = Path(__file__).resolve().parents[1] / "dashboards/market_demo/app.py"
BASE = "http://127.0.0.1:18092"


class StreamlitStub:
    def __init__(self):
        self.session_state = {}

    @staticmethod
    def cache_data(**kwargs):
        return lambda fn: fn

    @staticmethod
    def cache_resource(fn):
        return fn


class MarketInvestigationTest(unittest.TestCase):
    def setUp(self):
        stub = StreamlitStub()
        self.state = stub.session_state
        with patch.dict("sys.modules", streamlit=stub), patch.dict(os.environ, FINOBS_API_URL=BASE):
            self.app = runpy.run_path(str(APP))
        self.open = self.enterContext(patch("urllib.request.urlopen"))

    def run_action(self, case_id, mode, response, *, ready=False):
        catalog = dict(llm_ready=ready, cases=[dict(id="history", kind="historical"),
                                              dict(id="fixture", kind="synthetic")])
        self.open.side_effect = [io.BytesIO(json.dumps(catalog).encode()), response]
        self.state["market_view"] = {"investigate": dict(case_id=case_id, mode=mode)}
        self.app["investigate"]()
        return self.state["ai_result"]

    def test_no_invocation_on_rerun(self):
        self.app["investigate"]()
        self.open.assert_not_called()

    def test_catalog_failure_does_not_crash_market_page(self):
        self.open.side_effect = OSError
        self.assertEqual(self.app["ai_catalog"](), {"cases": [], "llm_ready": False})

    def test_invalid_or_disabled_mode_never_posts(self):
        for case_id, mode in [("history", "llm"), ("fixture", "local"), ("history", "replay"),
                              ("missing", "local"), ("fixture", "llm")]:
            with self.subTest(case_id=case_id, mode=mode):
                self.open.reset_mock()
                result = self.run_action(case_id, mode, AssertionError("unexpected POST"))
                self.assertEqual(result["status"], "unavailable")
                self.open.assert_called_once()

    def test_allowed_requests_use_only_matching_case_and_mode(self):
        for case_id, mode in [("history", "local"), ("history", "llm"), ("fixture", "replay")]:
            with self.subTest(case_id=case_id, mode=mode):
                record = dict(case_id=case_id, mode=mode, status="completed")
                self.assertEqual(self.run_action(case_id, mode, io.BytesIO(json.dumps(record).encode()),
                                                 ready=True), record)
                req = self.open.call_args.args[0]
                self.assertEqual(req.full_url, f"{BASE}/demo/ai/investigate")
                self.assertEqual(req.get_method(), "POST")
                self.assertEqual(req.get_header("X-finobs-demo"), "1")
                self.assertEqual(json.loads(req.data), {"case_id": case_id, "mode": mode})

    def test_no_cross_case_results(self):
        response = io.BytesIO(b'{"case_id":"other","mode":"local","status":"completed"}')
        result = self.run_action("history", "local", response)
        self.assertEqual(result["status"], "unavailable")

    def test_rate_limit_is_visible_but_raw_error_is_not(self):
        error = urllib.error.HTTPError(BASE, 429, "private", {"Retry-After": "15"}, io.BytesIO())
        result = self.run_action("history", "llm", error, ready=True)
        self.assertEqual(result, dict(case_id="history", mode="llm", status="rate_limited", retry_after_s=15))
