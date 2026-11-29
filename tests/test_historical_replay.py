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


if __name__ == "__main__":
    unittest.main()
