"""Offline regression tests for the isolated dashboard producer."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "platform" / "ingest"))

from common import make_event  # noqa: E402
import live_market as live  # noqa: E402

NOW = datetime(2026, 12, 15, 3, 24, 30, tzinfo=timezone.utc)


def trade(seq, price, event=NOW, snapshot=False):
    return make_event(source="vnstock", symbol_native="FPT", symbol_canonical="FPT-VND",
                      event_type="trade", event_time=live.stamp(event),
                      ingest_time=live.stamp(NOW), sequence=seq,
                      payload={"id": seq, "symbol": "FPT", "matchPrice": price, "matchVol": "0.01"},
                      transport={"batch_size": 1, "raw_bytes": 10, "msg_seq": None, "is_snapshot": snapshot})


class LiveProducerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.gate = live.ContractGate()

    def setUp(self):
        self.feed = live.Feed("vnstock", ["FPT"], self.gate)

    def test_event_order_and_duplicates(self):
        for event in (trade(6, "12"), trade(8, "10.35"), trade(7, "13.49"),
                      trade(42, "8", event=NOW-timedelta(seconds=1)), trade(6, "12")):
            self.feed.write(event)
        meta, (row,) = self.feed.data(NOW, True)
        self.assertEqual(meta["live_count"], 4)
        self.assertEqual(meta["duplicate_count"], 1)
        self.assertEqual(row["close"], "10.35")
        self.assertEqual(row["candles"], [dict(minute="2026-12-15T03:24:00.000Z", open="8",
                                               high="13.49", low="8", close="10.35", volume="0.04",
                                               trade_count=4, snapshot_count=0)])

    def test_venue_state_and_off_hours(self):
        self.feed.write(trade(1, "90000", snapshot=True))
        self.assertEqual(self.feed.data(NOW, True)[0]["status"], "snapshot")
        self.feed.write(trade(2, "92000"))
        self.assertEqual(self.feed.data(NOW, True)[0]["status"], "live")
        self.assertEqual(self.feed.data(NOW+timedelta(minutes=2), True)[0]["status"], "stale")
        self.assertEqual(self.feed.data(NOW+timedelta(hours=2), True)[0]["status"], "closed")
        self.feed.event("request_error", error="private")
        summary, items = self.feed.data(NOW, True)
        self.assertEqual(summary["status"], "disconnected")
        self.assertNotIn("private", json.dumps([summary, items]))
        self.assertEqual(summary["reconnects"], 1)
        self.feed.write(trade(3, "92001"))
        self.assertEqual(self.feed.data(NOW, True)[0]["status"], "live")
        self.assertEqual(self.feed.data(NOW, False)[0]["status"], "stopped")

    def test_validation_rejects_corrupt_price_identity_and_clock(self):
        bad = trade(1, "9")
        bad["payload"]["symbol"] = "STB"
        for record in (bad, trade(2, "NaN"), trade(3, "0"), trade(4, "1", event=NOW+timedelta(hours=1))):
            self.feed.write(record)
        meta, (row,) = self.feed.data(NOW, True)
        self.assertEqual(meta["invalid_count"], 4)
        self.assertIsNone(row["close"])
        self.assertEqual(row["candles"], [])

    def test_crypto_adapters_match_price_and_volume(self):
        for source in ("binance", "coinbase", "kraken"):
            record = json.loads((ROOT / "tests/fixtures/raw" / source / "sample.jsonl").read_bytes().splitlines()[0])
            symbol = record["symbol_native"]
            feed = live.Feed(source, [symbol], self.gate)
            feed.write(record)
            meta, (row,) = feed.data(NOW, True)
            self.assertEqual(meta["invalid_count"], 0, source)
            price, amount = live.FIELDS[source]
            self.assertEqual(Decimal(row["close"]), Decimal(record["payload"][price]))
            self.assertEqual(Decimal(row["candles"][0]["volume"]), Decimal(record["payload"][amount]))

    def test_rolling_bars_are_bounded_but_counters_cover_whole_session(self):
        with patch.object(live, "MAX_BARS", 3), patch.object(live, "MAX_IDS", 4):
            for i in reversed(range(5)):
                self.feed.write(trade(i, str(10+i), event=NOW-timedelta(minutes=i)))
            self.feed.write(trade(20, "2", event=NOW-timedelta(days=1), snapshot=True))
            meta, (row,) = self.feed.data(NOW, True)
            self.assertEqual([bar["close"] for bar in row["candles"]], ["12", "11", "10"])
            self.assertEqual(meta["live_count"], 5)
            self.assertEqual(row["snapshot_count"], 1)
            self.assertEqual(len(self.feed.series["FPT"].seen), 4)

    def test_publish_replaces_file_without_raw_fields(self):
        config = json.loads((ROOT / "config/symbols.json").read_bytes())
        feeds = {key: live.Feed(key, config[key], self.gate) for key in live.RUNNERS}
        feeds["vnstock"].write(trade(1, "75000"))
        with TemporaryDirectory() as directory:
            path = Path(directory) / "market.json"
            for flag in (True, False):
                live.publish(path, feeds, NOW, NOW+timedelta(hours=8), flag)
                state = json.loads(path.read_bytes())
                self.assertEqual(state["running"], flag)
                self.assertEqual(len(state["items"]), 40)
                self.assertEqual(len(state["sources"]), 4)
                self.assertFalse(path.with_suffix(".tmp").exists())
                for field in ("event_id", "payload", "transport", "sequence"):
                    self.assertNotIn(field, path.read_text(encoding="utf-8"))

    def test_lock_is_not_reentrant_and_is_released_on_close(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "producer.lock"
            with path.open("a+b") as first:
                live.lock_session(first)
                with path.open("a+b") as second, self.assertRaises((PermissionError, BlockingIOError)):
                    live.lock_session(second)
            with path.open("a+b") as third:
                live.lock_session(third)

    def test_stop_command_targets_only_the_locked_directory(self):
        with TemporaryDirectory() as directory, patch.dict(live.os.environ, FINOBS_LIVE_DIR=directory):
            path = Path(directory)
            with (path / "producer.lock").open("a+b") as active, patch.object(sys, "argv", ["script", "--stop"]):
                live.lock_session(active)
                with patch("builtins.print"), patch.object(live, "run") as runner:
                    live.main()
                    runner.assert_not_called()
                self.assertTrue((path / "stop").exists())

    def test_stop_publishes_a_final_non_live_state(self):
        async def mock_stream(symbols, writer, ops, stop):
            ops.event("connected")
            stop.set()

        with TemporaryDirectory() as directory, patch.dict(live.RUNNERS, {"binance": mock_stream}, clear=True):
            live.asyncio.run(live.run(Path(directory), 1, 0))
            result = json.loads((Path(directory) / "market.json").read_bytes())
            self.assertFalse(result["running"])
            self.assertEqual(result["sources"]["binance"]["status"], "stopped")

    def test_after_hours_vci_initial_data_remains_snapshot(self):
        async def sleep_until_session(symbols, writer, ops, stop):
            ops.event("sleep_until_session")
            stop.set()

        answer = json.dumps([dict(id=1, symbol="FPT", truncTime=1720000000, matchPrice=81200, matchVol=350)])
        with (patch.object(live.vnstock_poll, "_fetch", return_value=answer.encode()) as fetch,
              patch.object(live.vnstock_poll, "in_session", return_value=False),
              patch.dict(live.RUNNERS, {"vnstock": sleep_until_session}),
              patch.object(live.asyncio, "sleep")):
            live.asyncio.run(live.collect("vnstock", self.feed, live.asyncio.Event()))
            fetch.assert_called_once_with("FPT", live.vnstock_poll.PAGE_SIZE)
            meta, (row,) = self.feed.data(NOW, True)
            self.assertEqual(meta["status"], "closed")
            self.assertEqual(row["live_count"], 0)
            self.assertEqual(row["snapshot_count"], 1)
            self.assertEqual(row["close"], "81200")
