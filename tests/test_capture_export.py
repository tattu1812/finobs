"""Verify identity and precision when live trades overlap VCI snapshots."""
import json
import tempfile
import unittest
from pathlib import Path

try:
    import duckdb
except ImportError:
    duckdb = None


@unittest.skipUnless(duckdb, "requires the optional history dependencies")
class CaptureTests(unittest.TestCase):
    def setUp(self):
        from tools.e2e.capture_export import export

        self.export = export
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def add(self, snapshot, price="12300.00", symbol="FPT"):
        row = dict(schema_version="1.1.0", source="vnstock", event_type="trade",
                   event_id=f"vnstock:{symbol}:23", sequence=23, symbol_native=symbol,
                   symbol_canonical=symbol+"-VND", event_time="2026-12-14T06:27:17.000Z",
                   ingest_time="2026-12-14T06:28:00.000Z",
                   transport=dict(is_snapshot=snapshot, batch_size=1, msg_seq=1, raw_bytes=100),
                   payload=dict(symbol=symbol, id=23, truncTime="1797229637", matchPrice=price, matchVol=100))
        with (self.root / "raw.jsonl").open("a") as f:
            f.write(json.dumps(row) + "\n")

    def test_prefer_live_and_keep_other_symbol(self):
        self.add(True)
        self.add(False)
        self.add(True, symbol="HPG")
        self.export(self.root)
        out = self.root / "verified"
        info = json.loads((out / "summary.json").read_bytes())["vnstock"]
        self.assertEqual((info["live"], info["snapshot"], info["duplicates"]), (1, 1, 1))
        with duckdb.connect() as db:
            pairs = db.execute("SELECT symbol,is_snapshot FROM read_parquet(?) ORDER BY 1",
                               [str(out / "trades.parquet")]).fetchall()
        self.assertEqual(pairs, [("FPT", False), ("HPG", True)])

    def test_conflicting_duplicate(self):
        self.add(True)
        self.add(False, "12400")
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            self.export(self.root)
        self.assertFalse((self.root / "verified").exists())
