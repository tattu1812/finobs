"""Unit tests for Sprint 6 historical replay."""

import unittest
from pathlib import Path

from infra.replay.historical import (
    iter_raw_file,
    merge_sources,
    replay_stream,
    event_key,
)

from infra.replay.replayer import (
    DryRunSink,
    ReplayNamespaceError,
)


FIXTURE = Path(__file__).resolve().parent / "fixtures" / "raw"


class HistoricalReplayTest(unittest.TestCase):

    def setUp(self):
        self.binance = sorted(
            iter_raw_file(
                FIXTURE / "binance" / "sample.jsonl"
            ),
            key=event_key,
        )

        self.coinbase = sorted(
            iter_raw_file(
                FIXTURE / "coinbase" / "sample.jsonl"
            ),
            key=event_key,
        )

    def test_merge_sources(self):
        merged = list(
            merge_sources(self.binance, self.coinbase)
        )

        expected = sorted(
            self.binance + self.coinbase,
            key=event_key,
        )

        self.assertEqual(merged, expected)

    def test_replay_two_sources(self):
        sink = DryRunSink(capture=True)

        result = replay_stream(
            merge_sources(self.binance, self.coinbase),
            sink=sink,
        )

        self.assertEqual(
            result["emitted_events"],
            len(self.binance) + len(self.coinbase),
        )

        self.assertEqual(
            result["source_counts"]["binance"],
            len(self.binance),
        )

        self.assertEqual(
            result["source_counts"]["coinbase"],
            len(self.coinbase),
        )

        self.assertEqual(
            result["target_topics"],
            [
                "replay_s6.binance.trade",
                "replay_s6.coinbase.trade",
            ],
        )

    def test_reject_production_namespace(self):
        with self.assertRaises(ReplayNamespaceError):
            replay_stream(self.binance, namespace="raw")

    def test_reject_unsorted_input(self):
        records = [
            self.binance[-1],
            self.binance[0],
        ]

        with self.assertRaises(ValueError):
            replay_stream(records)

    def test_reject_empty_input(self):
        with self.assertRaises(ValueError):
            replay_stream([])

    def test_reject_invalid_speed(self):
        for speed in [-1, float("nan"), float("inf")]:
            with self.subTest(speed=speed):
                with self.assertRaises(ValueError):
                    replay_stream(
                        self.binance,
                        speed=speed,
                    )


def _rec(source, seq, second, symbol="BTC-USD"):
    t = f"2026-11-25T10:00:{second:02d}.000Z" if second < 60 else f"2026-11-25T10:{second // 60:02d}:{second % 60:02d}.000Z"
    return {"event_time": t, "sequence": seq, "source": source, "event_id": f"{source}:{symbol}:{seq}",
            "symbol_native": symbol}


class ReorderRawFilesTest(unittest.TestCase):
    """File raw của producer theo THỨ TỰ ĐẾN (Coinbase gửi theo lô, mới nhất trước; gửi lại trade cũ)."""

    def test_raw_arrival_order_is_rejected_by_strict_check_but_reordered(self):
        from infra.replay.historical import checked_order, reorder

        batch_newest_first = [_rec("coinbase", 5, 3), _rec("coinbase", 4, 2), _rec("coinbase", 3, 1),
                              _rec("coinbase", 8, 6), _rec("coinbase", 7, 5), _rec("coinbase", 6, 4)]
        with self.assertRaises(ValueError):
            list(checked_order(batch_newest_first))
        stats = {}
        out = list(reorder(batch_newest_first, max_delay_s=10, stats=stats))
        self.assertEqual([r["sequence"] for r in out], [3, 4, 5, 6, 7, 8])
        self.assertEqual(stats["late_dropped"], 0)
        self.assertEqual(list(checked_order(out)), out)

    def test_records_later_than_buffer_are_dropped_and_counted(self):
        from infra.replay.historical import reorder

        stream = [_rec("coinbase", i, i) for i in range(1, 200)]
        stream.insert(150, _rec("coinbase", 2_000, 5))  # trade cũ gửi lại sau ~145 s
        stats = {}
        out = list(reorder(stream, max_delay_s=60, stats=stats))
        self.assertEqual(len(out), 199)
        self.assertEqual(stats["late_dropped"], 1)
        self.assertGreaterEqual(stats["max_late_s"], 60)
        self.assertEqual(stats["reordered_in"], 200)

    def test_invalid_delay(self):
        from infra.replay.historical import reorder

        for bad in (-1, float("nan"), float("inf")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                list(reorder([], max_delay_s=bad))

    def test_kraken_and_missing_sequence_supported(self):
        recs = [_rec("kraken", 1, 1, "BTC/USD"), _rec("vnstock", 0, 2, "FPT")]
        recs[1].pop("sequence")
        result = replay_stream(recs, sink=DryRunSink())
        self.assertEqual(result["source_counts"], {"kraken": 1, "vnstock": 1})
        with self.assertRaises(ValueError):
            replay_stream([_rec("unknown", 1, 1)])


if __name__ == "__main__":
    unittest.main()
