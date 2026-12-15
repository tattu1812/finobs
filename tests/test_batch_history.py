"""Regression checks for the optional local Iceberg / DuckDB handoff."""
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

try:
    import duckdb
except ImportError:
    duckdb = None


@unittest.skipUnless(duckdb, "install requirements-history.txt")
class BatchTests(unittest.TestCase):
    def test_numeric_checks(self):
        from tools.e2e.batch_check import compare

        price = Decimal("0.999999999999999999")
        expected = [(price, 0.1)]
        sample = {"p": str(price), "bps": 0.1 + 1e-12}
        compare(expected, [sample], "spread", ["p"], ["bps"])
        for changed in ({**sample, "p": "1.0"}, {**sample, "bps": 0.11}, {**sample, "bps": float("nan")}):
            with self.assertRaises(ValueError):
                compare(expected, [changed], "spread", ["p"], ["bps"])
        with self.assertRaises(ValueError):
            compare(expected, [], "spread")

    def test_compaction_and_tamper(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        from tools.e2e import batch_stage as stage

        with tempfile.TemporaryDirectory() as tmp, patch.object(stage, "STAGE", Path(tmp)), \
                patch.object(stage.shutil, "disk_usage", return_value=SimpleNamespace(free=10**10)):
            root = Path(tmp)
            records = []
            for i in range(2):
                path = root / f"raw{i}.parquet"
                pq.write_table(pa.table({f"c{col}": [i] for col in range(12)}), path)
                records.append(("binance", str(i), path, 1))
            for _ in range(2):
                stage.compact("2026-12-01", records)
            file = root / "2026-12-01" / "part-0000.parquet"
            self.assertEqual(pq.read_table(file)["c1"].to_pylist(), [0, 1])
            file.write_bytes(b"invalid")
            with self.assertRaises(ValueError):
                stage.compact("2026-12-01", records)

    def test_handoff(self):
        from fastapi import HTTPException

        from api import history
        from tools.e2e import batch_check

        state = SimpleNamespace(summary={"snapshot_id": "1", "totals": {"bronze": 2}})
        app = SimpleNamespace(state=state)
        request = SimpleNamespace(app=app)
        with tempfile.TemporaryDirectory() as tmp, patch.dict(history.os.environ, {"TRINO_URL": batch_check.URL}):
            report = Path(tmp) / "report.json"
            db = Path(tmp) / "reference"
            db.write_bytes(b"example")
            report.write_text(json.dumps(dict(**state.summary, status="PASS", duckdb_sha256=batch_check.file_hash(db),
                                              snapshots={"t": "1"})))
            with patch.object(batch_check, "REPORT", report), patch.object(history, "DB", db), \
                    patch.object(batch_check, "snapshots", return_value={"t": "1"}) as ids:
                self.assertTrue(history.batch_available(app))
                ids.return_value = {"t": "2"}
                self.assertFalse(history.batch_available(app))
                ids.side_effect = OSError()
                self.assertFalse(history.batch_available(app))
        state.batch = True
        self.assertEqual(history.lake(request, lambda: {"mode": "live", "backend": "trino"}),
                         {"mode": "historical", "backend": "trino"})

        def unavailable():
            raise HTTPException(503)

        self.assertIsNone(history.lake(request, unavailable))
        state.batch = False
        self.assertIsNone(history.lake(request, self.fail))
