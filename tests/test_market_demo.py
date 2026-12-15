"""Four historical markets, including exact cents, tied trades and backend failover."""
import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

try:
    import duckdb
except ImportError:
    duckdb = None


@unittest.skipUnless(duckdb, "install requirements-history.txt")
class MarketDemoTests(unittest.TestCase):
    def setUp(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        import api.market_demo as demo

        self.demo = demo
        root = self.enterContext(tempfile.TemporaryDirectory())
        path = Path(root) / "capture.parquet"
        self.db = self.enterContext(duckdb.connect())
        self.db.execute("SET TimeZone='UTC'")
        self.db.execute("""
            CREATE TABLE bars AS
            SELECT source,symbol_canonical,TIMESTAMPTZ '2026-12-05 11:00:00 UTC' + i*INTERVAL '1 minute' AS minute,
                   i+1 AS open,i+1 AS high,i+1 AS low,i+1 AS close,0.01 AS volume,2 AS trade_count
            FROM (VALUES ('binance','BTC-USDT'),('coinbase','BTC-USD')) AS src(source,symbol_canonical)
            CROSS JOIN range(22) AS r(i)""")
        self.db.execute("""
            COPY (SELECT * FROM (VALUES
                ('kraken','BTC/USD','BTC-USD',TIMESTAMPTZ '2026-12-14 06:31:03 UTC',
                 51000.1,0.3,false,'kraken:BTC/USD:11'),
                ('kraken','BTC/USD','BTC-USD',TIMESTAMPTZ '2026-12-14 06:30:59 UTC',
                 50000.100000000000000001,0.1,false,'kraken:BTC/USD:10'),
                ('kraken','BTC/USD','BTC-USD',TIMESTAMPTZ '2026-12-14 06:30:59 UTC',
                 49999.99,0.2,true,'kraken:BTC/USD:9'),
                ('vnstock','FPT','FPT-VND',TIMESTAMPTZ '2026-12-14 06:30:10 UTC',
                 48000,100,true,'vnstock:FPT:9')
            ) AS ticks(source,symbol,symbol_canonical,event_ts,price,qty,is_snapshot,event_id))
            TO ? (FORMAT PARQUET)""", [str(path)])
        self.enterContext(patch.object(demo, "PARQUET", path))
        self.enterContext(patch.object(demo, "PARQUET_HASH", hashlib.sha256(path.read_bytes()).hexdigest()))
        self.app = FastAPI()
        self.app.state.batch = False
        self.app.state.db = self.db
        self.app.include_router(demo.router)
        self.client = self.enterContext(TestClient(self.app))

    def test_overview(self):
        res = self.client.get("/demo/overview").json()
        self.assertEqual((res["mode"], res["backend"]), ("historical", "duckdb"))
        rows = {r["source"]: r for r in res["items"]}
        self.assertEqual({k: v["symbol"] for k, v in rows.items()},
                         dict(binance="BTCUSDT", coinbase="BTC-USD", kraken="BTC/USD", vnstock="FPT"))
        self.assertEqual(rows["binance"]["sparkline"], [str(i) for i in range(3, 23)])
        self.assertEqual(rows["binance"]["quote"], "USDT")
        self.assertEqual(rows["binance"]["trade_count"], 44)
        self.assertIsNone(rows["coinbase"]["snapshot_count"])
        self.assertEqual(rows["kraken"]["snapshot_count"], 1)
        self.assertEqual(rows["vnstock"]["quote"], "VND")
        self.assertEqual(rows["vnstock"]["last_minute"], "2026-12-14T06:30:00+00:00")

    def test_candles_ties_and_window(self):
        path = "/demo/candles?source=kraken&symbol=BTC%2FUSD"
        last = self.client.get(path + "&limit=1").json()["items"]
        self.assertEqual([r["close"] for r in last], ["51000.1"])
        earlier = self.client.get(
            path + "&start=2026-12-14T13:30:00%2B07:00&end=2026-12-14T13:31:00%2B07:00")
        self.assertEqual(earlier.json()["items"], [
            dict(minute="2026-12-14T06:30:00+00:00", open="49999.99", low="49999.99",
                 high="50000.100000000000000001", close="50000.100000000000000001",
                 volume="0.3", trade_count=2, snapshot_count=1)
        ])
        other = self.client.get(path + "&start=2026-12-05T11:00:00Z&end=2026-12-05T12:00:00Z").json()
        self.assertEqual(other["items"], [])

    def test_failover_and_capture_integrity(self):
        self.app.state.batch = True
        path = "/demo/candles?source=vnstock&symbol=FPT"
        with patch.object(self.demo.TrinoClient, "query", side_effect=OSError("connection refused")):
            result = self.client.get(path)
            self.assertEqual(result.json()["backend"], "duckdb")
            self.assertEqual(result.json()["items"][0]["volume"], "100")
            with patch.object(self.demo, "PARQUET_HASH", "changed"):
                self.assertEqual(self.client.get(path).status_code, 503)
                self.assertEqual(self.client.get("/demo/candles?source=binance&symbol=BTCUSDT").status_code, 200)

    def test_bad_parameters(self):
        for query in ("source=kraken&symbol=FPT", "source=vnstock&symbol=FPT%27", "source=other&symbol=FPT",
                      "source=binance&symbol=BTCUSDT&limit=1501", "source=vnstock&symbol=FPT&start=2026-01-01"):
            self.assertEqual(self.client.get("/demo/candles?" + query).status_code, 422)
