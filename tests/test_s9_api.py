import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from fastapi.testclient import TestClient
from api.main import app


class ApiTests(unittest.TestCase):
    def test_demo_end_to_end(self):
        with TestClient(app) as client:
            self.assertEqual(client.get("/health").json()["mode"], "synthetic_replay")
            incidents = client.get("/incidents").json()
            row = client.get("/incidents/" + incidents[0]["id"], params={"k": 1}).json()
            self.assertEqual(row["candidates"][0]["candidate_node"], "finobs:raw.coinbase.trade")
            self.assertTrue(row["alert_evidence"])
            self.assertEqual(len(client.get("/sources/trust").json()), 3)
            self.assertTrue(client.get("/slo").json())
            self.assertEqual(client.get("/incidents/unknown").status_code, 404)
            self.assertEqual(client.post("/incidents").status_code, 405)


class DashboardTests(unittest.TestCase):
    window = {"start": "2026-12-05T18:00:00+07:00", "end": "2026-12-05T12:00:00Z"}

    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(mock.patch.dict(os.environ, {
            "FINOBS_API_MODE": "live", "FINOBS_METRIC_DSN": "unused",
            "FINOBS_API_REPORTS_DIR": str(self.folder), "TRINO_URL": "http://trino.test",
            "PROMETHEUS_URL": "http://prometheus.test"}))
        self.live = self.enterContext(mock.patch("api.main.LiveBackend")).return_value
        self.client = self.enterContext(TestClient(app))

    def test_validation_and_read_only(self):
        for path in ("/metrics", "/alerts", "/ohlcv", "/layers/stats", "/pipeline/health", "/pilots", "/historical"):
            with self.subTest(path=path):
                self.assertEqual(self.client.post(path).status_code, 405)
                self.assertEqual(self.client.get(path, params={"offset": -1}).status_code, 422)
                self.assertEqual(self.client.get(path, params={"limit": 501}).status_code, 422)
        for change in ({"start": "2026-12-05T11:00:00"}, {"end": self.window["start"]},
                       {"start": "2026-11-01T12:00:00Z"}, {"source": "invalid'"}, {"symbol_std": "invalid'"}):
            self.assertEqual(self.client.get("/ohlcv", params=self.window | change).status_code, 422)
        self.assertEqual(self.client.get("/alerts", params={"start": self.window["start"]}).status_code, 422)
        self.assertEqual(self.client.get("/pipeline/health?at=2026-12-05T11:00").status_code, 422)

    def _store(self, row, n=1):
        conn = self.live.rca._connect.return_value.__enter__.return_value
        cur = conn.cursor.return_value.__enter__.return_value
        cur.description = [(k,) for k in row]
        cur.fetchall.return_value = [tuple(row.values())] * n
        return conn, cur

    def test_metric_pagination_quality_filter_and_missing_value(self):
        row = dict(observed_at=self.window["end"], metric_name="trade_id_gap_missing_1m",
                   dimensions={"source": "binance", "symbol_canonical": "BTC-USDT"},
                   window_start=None, window_end=None, status="no_data", value=None, sample_count=0)
        conn, cur = self._store(row, n=3)
        params = dict(source="binance", symbol="BTC-USDT", pillar="completeness", offset=2, limit=2)
        body = self.client.get("/metrics", params=self.window | params).json()
        self.assertTrue(conn.read_only)
        sql, args = cur.execute.call_args.args
        self.assertEqual((args[0].hour, args[1].hour), (11, 12))
        self.assertNotIn("binance", sql)
        self.assertIn("binance", args)
        self.assertIn("trade_id_gap_missing_1m", args[-3])
        self.assertEqual(args[-2:], (3, 2))
        self.assertEqual((body["mode"], len(body["items"]), body["next_offset"]), ("live", 2, 4))
        self.assertIsNone(body["items"][0]["value"])
        self.assertEqual(body["items"][0]["unit"], "ids")

    def test_alert_history_filtered_by_anomaly_time(self):
        row = dict(ts=self.window["end"], alert_id="a1", detector="rule_threshold", metric="trade_count_1m",
                   source="binance", symbol="BTC-USDT", asset="finobs:raw.binance.trade",
                   detected_at="2026-12-05T12:01:00Z", severity="high", status="open",
                   score=1.0, observed=0.0, baseline=None)
        _, cur = self._store(row)
        body = self.client.get("/alerts?status=open&severity=high").json()
        sql, args = cur.execute.call_args.args
        self.assertIn("WHERE ts >=", sql)
        self.assertNotIn("evidence", sql)
        self.assertEqual(args[-4:-2], ("high", "open"))
        self.assertEqual(body["items"], [row])
        self.assertIsNone(body["next_offset"])

    def test_ohlcv_preserves_decimals_and_stats_uses_event_time(self):
        with mock.patch("api.dashboard.TrinoClient.query") as query:
            query.return_value = [dict(minute=self.window["end"], source="binance", symbol_std="BTC/USD",
                                       symbol_canonical="BTC-USDT", open="123.000000000000000001",
                                       high="124", low="100", close="120", volume="2", trade_count=3)]
            body = self.client.get("/ohlcv", params=self.window | {"symbol_std": "BTC/USD"}).json()
            self.assertEqual(body["items"][0]["open"], "123.000000000000000001")
            sql = query.call_args.args[0]
            self.assertIn("CAST(open AS varchar)", sql)
            self.assertIn("symbol_std = 'BTC/USD'", sql)
            self.assertIn("2026-12-05 11:00:00.000000 UTC", sql)
            query.return_value = []
            self.assertEqual(self.client.get("/layers/stats?limit=3&offset=6").json()["items"], [])
            sql = query.call_args.args[0]
            self.assertEqual(sql.count("event_ts >="), 2)
            self.assertIn("minute >=", sql)
            self.assertIn("OFFSET 6 ROWS LIMIT 4", sql)

    def test_prometheus_lag_is_a_gauge_not_a_group_commit(self):
        labels = dict(__name__="finobs_stream_offsets_behind_latest", job="spark-streaming",
                      instance="bronze-stream:9108", query="bronze", stat="max")
        response = {"status": "success", "data": {"result": [{"metric": labels, "value": [100, "2"]}]}}
        with mock.patch("api.dashboard.urllib.request.urlopen",
                        return_value=io.BytesIO(json.dumps(response).encode())) as get:
            body = self.client.get("/pipeline/health", params={"at": self.window["start"]}).json()
            self.assertIn("time=", get.call_args.args[0])
            self.assertEqual((body["items"][0]["stat"], body["items"][0]["value"]), ("max", 2.0))

    def test_pilot_provenance_and_historical_scenarios(self):
        folder = self.folder / "pilot-demo"
        folder.mkdir()

        def save(name, payload):
            (folder / name).write_text(json.dumps(payload), encoding="utf-8")

        meta = dict(dataset_profile="test", snapshot_id="123456789012345678")
        save("verify.json", dict(**meta, event_time_range=list(self.window.values()), records=1, by_symbol={},
                                 contract_invalid=0, duplicate_event_ids=0, pack="private"))
        self.assertEqual(self.client.get("/pilots").json()["items"][0]["reconciliation"], "NOT RUN")
        save("reconcile.json", {"status": "FAIL", "rows": [
            {"layer": "Bronze", "expected": 1, "actual": 0, "result": "FAIL"}]})
        save("audit.json", {"status": "FAIL", "kafka": {"lag": 1}})
        row = dict(scenario="control", source="binance", symbol="BTCUSDT", metric="trade_count_1m",
                   ts="2026-12-05T11:01:00Z", value=1, alerts=0)
        save("historical.json", dict(**meta, rows=[row, row | {"scenario": "fault", "alerts": 1}]))
        pilot = self.client.get("/pilots", params=self.window).json()["items"][0]
        self.assertEqual((pilot["reconciliation"], pilot["kafka_lag"]), ("FAIL", 1))
        self.assertNotIn("pack", pilot)
        body = self.client.get("/historical", params=self.window | {"scenario": "control"}).json()
        self.assertEqual(body["mode"], "historical")
        self.assertEqual(body["items"], [dict(**row, **meta, pilot="pilot-demo")])
        self.assertEqual(self.client.get("/historical", params={"end": row["ts"],
                         "start": self.window["start"]}).json()["items"], [])
        save("historical.json", {"snapshot_id": "wrong", "dataset_profile": "test", "rows": []})
        self.assertEqual(self.client.get("/historical").status_code, 503)

    def test_errors_do_not_expose_backend_details_or_fall_back_to_synthetic(self):
        self.live.rca._connect.side_effect = RuntimeError("private")
        result = self.client.get("/metrics")
        self.assertEqual(result.status_code, 503)
        self.assertNotIn("private", result.text)
        app.state.live = None
        for path in ("/metrics", "/alerts", "/ohlcv", "/layers/stats", "/pipeline/health"):
            self.assertEqual(self.client.get(path).status_code, 503)
        for path in ("/historical", "/pilots"):
            self.assertEqual(self.client.get(path).json()["items"], [])

