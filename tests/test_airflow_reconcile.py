"""Integration tests for Airflow reconciliation using mocked external services."""

import importlib.util
import json
import os
import sys
import tempfile
import unittest

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT))

from observability.collectors.trino_client import TrinoClient, TrinoError  # noqa: E402


@unittest.skipUnless(
    importlib.util.find_spec("airflow") is not None,
    "Airflow image required",
)
class TestAirflowReconcile(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        path = (
            ROOT
            / "infra"
            / "airflow"
            / "dags"
            / "binance_reconcile_daily.py"
        )

        spec = importlib.util.spec_from_file_location(
            "finobs_reconcile_dag",
            path,
        )

        cls.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.module)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

        self.root = Path(self.tmp.name)
        (self.root / "config").mkdir()

        (self.root / "config" / "reconcile.yaml").write_text(
            (ROOT / "config" / "reconcile.yaml").read_text(),
            encoding="utf-8",
        )

        home_patch = patch.object(
            self.module,
            "FINOBS_HOME",
            self.root,
        )
        home_patch.start()
        self.addCleanup(home_patch.stop)

        env_patch = patch.dict(
            os.environ,
            {
                "TRINO_URL": "http://mock-trino:8080",
                "FINOBS_METRIC_DSN": "mock-dsn",
            },
        )
        env_patch.start()
        self.addCleanup(env_patch.stop)

        self.symbol = "BTCUSDT"

        self.day = datetime(
            2026, 11, 28, 5,
            tzinfo=timezone.utc,
        )

        self.stream_rows = [
            {
                "event_id": "binance:BTCUSDT:100",
                "payload": json.dumps(
                    {"p": "60000", "q": "0.01"}
                ),
                "event_ts": "2026-11-28T12:00:00.000Z",
            }
        ]

        self.official_rows = [
            {
                "trade_id": "100",
                "price": "60000",
                "qty": "0.01",
                "trade_ts": "2026-11-28T12:00:00.000Z",
            }
        ]

        self.report_dir = (
            self.root
            / "reports"
            / "reconcile"
            / "2026-11-28"
        )

    def run_task(self):
        return self.module.reconcile_symbol_task(
            symbol=self.symbol,
            data_interval_start=self.day,
        )

    def test_success_generates_metrics_and_reports(self):
        with patch.object(
            TrinoClient,
            "query",
            side_effect=[
                self.stream_rows,
                self.official_rows,
            ],
        ) as query_mock, patch(
            "observability.collectors.trade_count.write_to_store"
        ) as store_mock:

            result = self.run_task()

            self.assertEqual(result["status"], "OK")
            self.assertEqual(result["matched"], 1)
            self.assertEqual(result["match_ratio"], 1.0)
            self.assertEqual(query_mock.call_count, 2)

            stream_sql = query_mock.call_args_list[0].args[0]
            official_sql = query_mock.call_args_list[1].args[0]

            self.assertIn("to_iso8601(event_ts)", stream_sql)
            self.assertIn("2026-11-28 00:00:00 UTC", stream_sql)
            self.assertIn("2026-11-29 00:00:00 UTC", stream_sql)
            self.assertIn(
                "ORDER BY ingest_ts, kafka_partition, kafka_offset",
                stream_sql,
            )
            self.assertIn("to_iso8601(trade_ts)", official_sql)

            store_mock.assert_called_once()
            metrics, dsn = store_mock.call_args.args

            self.assertEqual(len(metrics), 8)
            self.assertEqual(dsn, "mock-dsn")

            json_path = self.report_dir / "BTCUSDT.json"
            md_path = self.report_dir / "BTCUSDT.md"

            self.assertTrue(json_path.is_file())
            self.assertTrue(md_path.is_file())

            report = json.loads(json_path.read_text())
            self.assertEqual(
                report["symbols"][0]["status"],
                "OK",
            )
            self.assertIn("BTCUSDT", md_path.read_text())

    def test_missing_official_data_raises(self):
        with patch.object(
            TrinoClient,
            "query",
            side_effect=[self.stream_rows, []],
        ), patch(
            "observability.collectors.trade_count.write_to_store"
        ) as store_mock:

            with self.assertRaisesRegex(
                RuntimeError,
                "Official data unavailable",
            ):
                self.run_task()

            store_mock.assert_not_called()
            self.assertFalse(self.report_dir.exists())

    def test_trino_failure_propagates(self):
        with patch.object(
            TrinoClient,
            "query",
            side_effect=TrinoError("Simulated query failure"),
        ), patch(
            "observability.collectors.trade_count.write_to_store"
        ) as store_mock:

            with self.assertRaises(TrinoError):
                self.run_task()

            store_mock.assert_not_called()
            self.assertFalse(self.report_dir.exists())

    def test_metric_store_failure_propagates(self):
        with patch.object(
            TrinoClient,
            "query",
            side_effect=[
                self.stream_rows,
                self.official_rows,
            ],
        ), patch(
            "observability.collectors.trade_count.write_to_store",
            side_effect=RuntimeError(
                "Simulated database failure"
            ),
        ):

            with self.assertRaisesRegex(
                RuntimeError,
                "Simulated database failure",
            ):
                self.run_task()

            self.assertFalse(self.report_dir.exists())


if __name__ == "__main__":
    unittest.main()
