"""Exercise the Streamlit action boundary without a running dashboard, API or LLM."""
import io
import json
import os
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory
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

    def test_published_studies_belong_to_the_historical_snapshot(self):
        read = self.app["research_reports"]
        reports = read("194418672198530857")
        self.assertEqual(set(reports), {"c1", "c2", "c3"})
        self.assertEqual(read("other"), {})
        self.assertEqual(read(None), {})
        self.open.assert_not_called()
        c1, c2, c3 = (reports[k] for k in ("c1", "c2", "c3"))
        for method in ("baseline", "c1"):
            trial = c1["controlled"][method]
            self.assertAlmostEqual(trial["recall"], trial["fault"] / c1["controlled"]["fault_trials"], places=5)
        for day in c2["days"]:
            for field in ("stream_count", "official_count"):
                self.assertEqual(sum(h[field] for h in day["hourly_volume"]), day[field])
            self.assertEqual(day["matched"] + day["mismatch"] + day["missing"], day["official_count"])
            self.assertEqual(day["matched"] + day["mismatch"] + day["extra"], day["stream_count"])
        for score in c3["rows"]:
            rows = [row for c in c3["cases"] for row in c["rows"] if row["method"] == score["method"]]
            self.assertEqual(score["n"], len(rows))
            self.assertAlmostEqual(score["ac1"], sum(r["ac1"] for r in rows) / len(rows))
        self.assertEqual(c3["order_check"]["paired"], c3["n_scenarios"])

    def test_damaged_or_missing_report_does_not_hide_other_studies(self):
        read = self.app["research_reports"]
        snapshot = "194418672198530857"
        reports = read(snapshot)
        with TemporaryDirectory() as temp, patch.dict(read.__globals__, EVIDENCE=Path(temp)):
            (Path(temp) / "real-c1.json").write_text(json.dumps(reports["c1"]), encoding="utf-8")
            (Path(temp) / "real-c3.json").write_bytes(b"{")
            self.assertEqual(list(read(snapshot)), ["c1"])
            reports["c2"]["days"][0]["hourly_volume"].pop()
            (Path(temp) / "real-c2.json").write_text(json.dumps(reports["c2"]), encoding="utf-8")
            (Path(temp) / "real-c3.json").write_text(json.dumps(reports["c1"]), encoding="utf-8")
            self.assertEqual(list(read(snapshot)), ["c1"])
        self.open.assert_not_called()

    def test_live_service_is_checked_separately_from_kafka(self):
        with patch("runpy.run_path", return_value={"check": lambda: {"items": []}}):
            def check(data):
                self.open.side_effect = [io.BytesIO(json.dumps(data).encode())]
                self.app["check_services"]()
                self.assertEqual(self.open.call_args.args[0], BASE + "/demo/live")
                return self.state["checked_services"]["items"][-1]

            active = check({"state": "running", "publication": {
                "sources": {"binance": {"status": "live"}, "vnstock": {"status": "closed"}}}})
            self.assertTrue(active["ok"])
            self.assertIn("1 ngoài phiên", active["note"])
            self.assertFalse(check({"state": "expired"})["ok"])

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
