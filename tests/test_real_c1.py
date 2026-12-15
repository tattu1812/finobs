"""A deterministic synthetic check of the real-data experiment protocol, no archive required."""

from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from evaluation.bench.real_c1 import (
    MINUTE,
    WINDOW,
    baseline,
    controlled,
    inspect_pair,
    load_signals,
    market_counts,
    market_sensitivity,
    ratio,
    trial,
)
from observability.detectors.suite import load_config


class RealC1Test(unittest.TestCase):
    def setUp(self):
        self.cfg = load_config()["cross_source_c1"]
        self.ts = datetime(2026, 11, 29, 1, 0, tzinfo=timezone.utc)
        self.window = [(self.ts + i * MINUTE, (100.0, 100.0)) for i in range(WINDOW)]

    def test_paired_injections_and_original_are_isolated(self):
        snapshot = list(self.window)
        for sign in (-1, 1):
            market = trial("BTC/USD", self.window, self.cfg, sign * 200, "both")
            self.assertEqual(market, {"baseline": {"binance", "coinbase"}, "c1": set()})
            fault = trial("BTC/USD", self.window, self.cfg, sign * 200, "coinbase")
            self.assertEqual(fault, {"baseline": {"coinbase"}, "c1": {"coinbase"}})
        self.assertEqual(self.window, snapshot)
        output = controlled({(self.ts.date(), "BTC/USD"): (1, self.window)}, self.cfg)
        self.assertEqual(output["windows"], 1)
        self.assertEqual(output["fault_trials"], 12)
        self.assertEqual(output["market_trials"], 6)
        self.assertEqual(output["c1"]["target_recall"], 1)
        self.assertEqual(output["baseline"]["clean"], 0)
        self.assertIsNone(ratio(0, 0))

    def test_floor_and_warmup(self):
        self.assertFalse(baseline([[0] * 9] * 2, [500, 0], self.cfg))
        self.assertFalse(baseline([[0] * 10] * 2, [40, 0], self.cfg))
        self.assertEqual(baseline([[0] * 10] * 2, [41, 0], self.cfg), {"binance"})

    def test_never_bridge_missing_minutes(self):
        series = self.window[:-1] + [(self.ts + WINDOW * MINUTE, (101.0, 101.0))]
        counts = Counter()
        candidates = {}
        inspect_pair("BTC/USD", series, {(series[-1][0], "BTC/USD")}, self.cfg, counts, candidates, {})
        self.assertEqual(counts["gap_or_first_alerts"], 1)
        self.assertEqual(counts["c1"], 0)
        self.assertEqual(counts["baseline"], 0)
        self.assertFalse(candidates)

    def test_market_condition_excludes_target(self):
        # A strong single-asset spike cannot select its own minute.
        moves = {
            self.ts: {
                "A": (999, True, False),
                "B": (81, False, False),
                "C": (0, False, False),
                "D": (0, False, False),
            }
        }
        a = market_counts(moves, 80)
        self.assertEqual(a["market_minutes"], 2)
        self.assertEqual(a["market_baseline"], 0)
        moves[self.ts].pop("D")
        self.assertEqual(market_counts(moves, 80)["market_eligible"], 0)

    def test_sensitivity_changes_only_selection(self):
        moves = {
            self.ts + i * MINUTE: {name: (value, name == "A", name in {"A", "B"}) for name in "ABCD"}
            for i, value in enumerate((-20, 50, 80))
        }
        results = market_sensitivity(moves)
        self.assertEqual([r["threshold_bps"] for r in results], [20, 40, 60, 80, 100])
        self.assertEqual([r["instants"] for r in results], [3, 2, 1, 1, 0])
        self.assertEqual([r["minutes"] for r in results], [12, 8, 4, 4, 0])
        self.assertEqual([r["days"] for r in results], [1, 1, 1, 1, 0])
        self.assertEqual([r["baseline"] for r in results], [3, 2, 1, 1, 0])
        self.assertEqual([r["c1"] for r in results], [6, 4, 2, 2, 0])
        self.assertEqual({r["eligible"] for r in results}, {12})
        self.assertEqual(results[0]["reduction"], -1)
        self.assertIsNone(results[-1]["reduction"])

    def test_hash_mismatch_or_repeated_alert_fails(self):
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            a = dict(
                detector="cross_source_c1",
                source="binance",
                symbol="BTC/USD",
                ts=self.ts.isoformat(),
                severity="low",
            )
            day = dict(
                date="2026-11-29",
                published_at="stamp",
                config="abc",
                alerts=[a],
                by_detector={"cross_source_c1": 1},
            )
            path = folder / "2026-11-29.json"
            path.write_text(json.dumps(day), encoding="utf-8")
            with self.assertRaises(ValueError):
                load_signals(folder, "stamp", "stale")
            self.assertEqual(load_signals(folder, "stamp", "abc")[1]["alerts"], 1)
            day["alerts"].append(a)
            path.write_text(json.dumps(day), encoding="utf-8")
            with self.assertRaises(ValueError):
                load_signals(folder, "stamp", "abc")
