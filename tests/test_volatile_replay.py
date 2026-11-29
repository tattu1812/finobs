"""Integration tests for the Sprint 6 replay orchestrator."""

import hashlib
import json
import tempfile
import unittest
import zipfile

from argparse import Namespace
from datetime import datetime
from pathlib import Path

from tools.replay.run_volatile_days import (
    run_day,
    verify_archive,
)


class VolatileReplayTest(unittest.TestCase):

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

        self.root = Path(self.temp.name)

        self.args = Namespace(
            binance_dir=str(self.root / "binance"),
            coinbase_dir=str(self.root / "coinbase"),
            out=str(self.root / "output"),
            symbols="BTCUSDT",
            speed="max",
            namespace="replay_s6",
            binance_only=False,
            write_events=False,
        )

    def create_day(self, day, with_coinbase=True):
        folder = Path(self.args.binance_dir) / day
        folder.mkdir(parents=True, exist_ok=True)

        archive = folder / f"BTCUSDT-trades-{day}.zip"

        ts = int(
            datetime.fromisoformat(
                day + "T00:00:00+00:00"
            ).timestamp() * 1000
        )

        with zipfile.ZipFile(archive, "w") as z:
            z.writestr(
                "trades.csv",
                f"1,60000.00,0.01,600.00,{ts},true,true\n",
            )

        digest = hashlib.sha256(
            archive.read_bytes()
        ).hexdigest()

        archive.with_name(
            archive.name + ".CHECKSUM"
        ).write_text(
            f"{digest}  {archive.name}\n",
            encoding="utf-8",
        )

        if with_coinbase:
            folder = Path(self.args.coinbase_dir) / day
            folder.mkdir(parents=True, exist_ok=True)

            record = {
                "schema_version": "1.0.0",
                "event_id": "coinbase:BTC-USD:2",
                "source": "coinbase",
                "symbol_native": "BTC-USD",
                "symbol_canonical": "BTC-USD",
                "event_type": "trade",
                "event_time": day + "T00:00:01.000Z",
                "ingest_time": day + "T00:00:01.100Z",
                "sequence": 2,
                "transport": {
                    "batch_size": 1,
                    "raw_bytes": 200,
                    "msg_seq": 1,
                    "is_snapshot": False,
                },
                "payload": {
                    "trade_id": "2",
                    "product_id": "BTC-USD",
                    "price": "60000.00",
                    "size": "0.01",
                    "side": "BUY",
                    "time": day + "T00:00:01.000Z",
                },
            }

            (folder / "sample.jsonl").write_text(
                json.dumps(record) + "\n",
                encoding="utf-8",
            )

        return archive

    def test_three_days_two_sources(self):
        days = [
            "2026-10-27",
            "2026-11-12",
            "2026-11-26",
        ]

        for day in days:
            self.create_day(day)
            result = run_day(self.args, day)

            self.assertEqual(result["emitted_events"], 2)
            self.assertEqual(
                result["source_counts"],
                {"binance": 1, "coinbase": 1},
            )
            self.assertTrue(result["checksum_verified"])
            self.assertFalse(result["volatile_day_verified"])

    def test_missing_coinbase(self):
        day = "2026-11-26"
        self.create_day(day, with_coinbase=False)

        with self.assertRaises(FileNotFoundError):
            run_day(self.args, day)

    def test_binance_only_mode(self):
        day = "2026-11-26"
        self.create_day(day, with_coinbase=False)

        self.args.binance_only = True

        result = run_day(self.args, day)

        self.assertEqual(result["emitted_events"], 1)
        self.assertTrue(result["binance_only_mode"])

    def test_checksum_mismatch(self):
        archive = self.create_day("2026-11-26")

        with archive.open("ab") as fh:
            fh.write(b"tampered")

        with self.assertRaises(ValueError):
            verify_archive(archive)

    def test_missing_checksum(self):
        archive = self.create_day("2026-11-26")

        archive.with_name(
            archive.name + ".CHECKSUM"
        ).unlink()

        with self.assertRaises(FileNotFoundError):
            verify_archive(archive)


if __name__ == "__main__":
    unittest.main()
