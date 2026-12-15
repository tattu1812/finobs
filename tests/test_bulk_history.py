"""Small deterministic fixtures for the optional DuckDB history backend."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

try:
    import duckdb
except ImportError:
    duckdb = None


@unittest.skipUnless(duckdb, "install requirements-history.txt")
class ArchiveTest(unittest.TestCase):
    def setUp(self):
        from tools.e2e import bulk_history as bulk
        from tools.e2e import history_publish as publisher

        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.base = Path(folder.name)
        self.bulk = bulk
        self.publisher = publisher
        for module, name in ((bulk, "OUT"), (publisher, "OUT"), (publisher, "INDEX")):
            self.enterContext(patch.object(module, name, self.base))
        self.keys = [(bulk.FIRST, "binance"), (bulk.FIRST, "coinbase")]
        for hour, src in self.keys:
            native, canonical = ("BTCUSDT", "BTC-USDT") if src == "binance" else ("BTC-USD", "BTC-USD")
            path = self.base / f"test-{src}.parquet"
            with duckdb.connect() as db:
                db.execute("""CREATE TABLE raw(source VARCHAR,symbol VARCHAR,symbol_canonical VARCHAR,
                    event_id VARCHAR,event_ts TIMESTAMPTZ,ingest_ts TIMESTAMPTZ,kafka_partition INT,
                    kafka_offset BIGINT,kafka_topic VARCHAR,payload VARCHAR)""")
                for i, (seq, price, delay) in enumerate(((2, "100000.00000001", 1), (1, "99999.99", 2),
                                                        (2, "11", 3), (3, "12", 601))):
                    payload = (dict(t=seq, p=price, q="0.00000003", m=False) if src == "binance"
                               else dict(trade_id=seq, price="99000", size="0.001", side="sell"))
                    db.execute("""INSERT INTO raw VALUES (?,?,?,?,?,?::TIMESTAMPTZ + ?*INTERVAL 1 SECOND,
                                      1,?,?,?)""",
                               [src, native, canonical, f"{src}:{native}:{seq}", hour + ":00:00Z",
                                hour + ":00:00Z", delay, i, "test", json.dumps({"payload": payload})])
                db.execute("COPY raw TO ? (FORMAT PARQUET)", [str(path)])
            rec = bulk.process(hour, src, [(str(path), path.stat().st_size)], 1)
            self.assertEqual([rec[k] for k in ("bronze", "silver", "duplicates", "late")], [4, 2, 1, 1])
            self.assertEqual(bulk.process(hour, src, [], 1), rec)
        (self.base / "provenance.json").write_text(json.dumps({"records_by_source": {"binance": 4, "coinbase": 4}}))

    def test_full_chain_and_dashboard(self):
        from fastapi.testclient import TestClient

        import api.history as hist

        report = self.publisher.publish(self.base, self.keys)
        self.assertEqual(report["totals"]["spread"], 1)
        with patch.object(hist, "DB", self.base / "dashboard.duckdb"), TestClient(hist.app) as client:
            self.assertEqual(client.get("/health").json()["mode"], "historical")
            self.assertEqual(client.get("/history/summary").json()["totals"]["bronze"], 8)
            first = client.get("/ohlcv?limit=1").json()
            self.assertEqual(first["next_offset"], 1)
            self.assertEqual(first["items"][0]["open"], "99999.99000000")
            self.assertEqual(first["items"][0]["close"], "100000.00000001")
            self.assertEqual(client.get("/ohlcv?offset=1").json()["items"][0]["source"], "coinbase")
            self.assertEqual(client.get("/ohlcv?limit=0").status_code, 422)
            self.assertEqual(client.get("/layers/stats?start=2026-12-05T10:00:00Z").status_code, 422)
            layers = client.get("/layers/stats?source=coinbase").json()["items"]
            self.assertEqual({x["layer"]: x["row_count"] for x in layers}, {"bronze": 4, "silver": 2, "gold": 1})
            self.assertEqual(len(client.get("/metrics").json()["items"]), 9)
            self.assertEqual(client.get("/alerts").status_code, 503)
            self.assertEqual(client.post("/ohlcv").status_code, 405)
            from tools.e2e.history_signals import evaluate, load_config
            signals = evaluate(hist.app.state.db, "2026-12-05", load_config())
            self.assertEqual(signals["observations"], 8)
            folder = self.base / "signals"
            folder.mkdir()
            signals["published_at"] = report["published_at"]
            (folder / "2026-12-05.json").write_text(json.dumps(signals))
            self.assertEqual(client.get("/alerts").status_code, 200)
            self.assertEqual(client.get("/sources/trust").json(), [])

    def test_archive_query_uses_only_window_alerts_and_rollups(self):
        from fastapi.testclient import TestClient
        import api.history as hist

        report = self.publisher.publish(self.base, self.keys)
        folder = self.base / "signals"
        folder.mkdir()
        stamp = "2026-12-05T11:00:00Z"
        alerts = [dict(alert_id=f"alarm-{i}", detector="rule_threshold", metric="trade_count_1m",
                       source="binance", symbol="BTC-USDT", asset="finobs:raw.binance.trade",
                       ts=f"2026-12-05T11:{i:02d}:00Z", severity="high", status="historical")
                  for i in (0, 10, 20, 31)]
        (folder / "2026-12-05.json").write_text(json.dumps(dict(published_at=report["published_at"],
                                                               alerts=alerts)))
        with patch.object(hist, "DB", self.base / "dashboard.duckdb"), TestClient(hist.app) as client:
            params = {"start": stamp, "end": "2026-12-05T11:31:00Z"}
            groups = client.get("/incidents", params=params).json()
            self.assertEqual(len(groups), 1)
            self.assertEqual(groups[0]["detected_at"], stamp)
            path = "/incidents/" + groups[0]["id"]
            result = client.get(path, params={**params, "k": 1}).json()
            self.assertEqual(result["alert_evidence"]["alert_count"], 3)
            self.assertEqual(result["alert_evidence"]["method"], "heuristic")
            self.assertEqual(result["candidates"][0]["candidate_node"], "finobs:raw.binance.trade")
            self.assertEqual(client.get(path, params={"k": 0}).status_code, 422)
            self.assertEqual(client.get(path, params={**params, "end": "2026-12-05T11:10:00Z"}).status_code, 404)
            self.assertEqual(len(client.get("/incidents").json()), 2)
            self.assertEqual(client.get("/incidents?start=" + stamp).status_code, 422)
            self.assertFalse(client.get("/pipeline/health").json()["available"])
            quality = client.get("/history/quality").json()
            self.assertEqual(quality["snapshot_id"], report["snapshot_id"])
            self.assertEqual(quality["age_limit"], 30)
            self.assertEqual({d["source"] for d in quality["days"]}, {"binance", "coinbase"})
            self.assertEqual(sum(d["minutes"] for d in quality["days"]), 2)
            self.assertEqual(sum(d["active"] for d in quality["days"]), 2)
            with patch.object(hist, "lake", side_effect=AssertionError("unexpected scan")):
                layers = client.get("/layers/stats?rollup=true").json()
            self.assertEqual(layers["backend"], "duckdb")
            self.assertEqual(sum(x["row_count"] for x in layers["items"] if x["layer"] == "bronze"), 8)
            (folder / "2026-12-05.json").write_text(json.dumps(dict(published_at="changed", alerts=alerts)))
            self.assertEqual(client.get("/incidents").status_code, 503)

    def test_no_partial_publish(self):
        with self.assertRaisesRegex(ValueError, "Totals mismatch"):
            self.publisher.publish(self.base, self.keys[:1])

    def test_invalid_digest(self):
        self.record = json.loads((self.base / f"{self.bulk.FIRST}-coinbase.json").read_bytes())
        (self.base / self.record["file"]).write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "Invalid Silver artifact"):
            self.publisher.publish(self.base, self.keys)
