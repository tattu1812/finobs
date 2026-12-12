"""Unit test cho công cụ phát lại tốc độ cao (PL-A, Sprint 5)."""

from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from infra.replay.replayer import (
    _expand_symbols,
    DryRunSink,
    _parse_speed,
    ReplayConfig,
    ReplayNamespaceError,
    load_official_csv_records,
    load_raw_records,
    replay_records,
    validate_namespace,
)

RAW_FIXTURE = Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "raw"


class ReplayerTest(unittest.TestCase):

    def test_parse_speed_cli_values(self):
        cases = {
            "max": 0.0,
            "MAX": 0.0,
            " max ": 0.0,
            "1x": 1.0,
            "10x": 10.0,
            "100x": 100.0,
            "10": 10.0,
        }

        for raw, expected in cases.items():
            with self.subTest(speed=raw):
                self.assertEqual(_parse_speed(raw), expected)

        with self.assertRaises(ValueError):
            _parse_speed("invalid")

    def test_rejects_production_namespaces(self):
        for bad in ["raw", "bronze", "silver", "gold", "live", "prod", "finobs", "raw.binance", "bronze_test"]:
            with self.assertRaises(ReplayNamespaceError):
                validate_namespace(bad)
            cfg = ReplayConfig(namespace=bad, speed=0)
            with self.assertRaises(ReplayNamespaceError):
                replay_records([], cfg)

        self.assertEqual(validate_namespace("replay"), "replay")
        self.assertEqual(validate_namespace("replay_s5"), "replay_s5")

    def test_preserves_event_time_and_sequence_order(self):
        records = load_raw_records(RAW_FIXTURE)
        sink = DryRunSink(capture=True)
        res = replay_records(records, ReplayConfig(namespace="replay", speed=0), sink=sink)
        self.assertEqual(res.metrics.emitted_events, len(records))
        keys = [(r["event_time"], int(r["sequence"])) for r in sink.records]
        self.assertEqual(keys, sorted(keys))
        self.assertTrue(all(t.startswith("replay.") for t in res.target_topics))

    def test_speed_control_within_tolerance(self):
        base = load_raw_records(RAW_FIXTURE)[:4]
        # Tạo 2 event cách nhau 1.0s
        r1 = dict(base[0], event_time="2026-10-27T02:48:00.000Z", sequence=1)
        r2 = dict(base[0], event_time="2026-10-27T02:48:01.000Z", sequence=2)
        slept: list[float] = []
        replay_records([r1, r2], ReplayConfig(namespace="replay", speed=10.0), sleep_fn=slept.append)
        self.assertEqual(len(slept), 1)
        self.assertAlmostEqual(slept[0], 0.1, places=4)

    def test_pause_and_resume_deterministic(self):
        records = load_raw_records(RAW_FIXTURE)[:10]
        with tempfile.TemporaryDirectory() as tmp:
            ckpt = Path(tmp) / "replay.ckpt"
            sink1 = DryRunSink(capture=True)
            res1 = replay_records(
                records,
                ReplayConfig(namespace="replay", speed=0, checkpoint_path=ckpt, seed=7),
                sink=sink1,
                stop_after=4,
            )
            self.assertTrue(res1.metrics.paused)
            self.assertEqual(res1.metrics.emitted_events, 4)

            sink2 = DryRunSink(capture=True)
            res2 = replay_records(
                records,
                ReplayConfig(namespace="replay", speed=0, checkpoint_path=ckpt, resume=True, seed=7),
                sink=sink2,
            )
            self.assertFalse(res2.metrics.paused)
            self.assertEqual(res2.metrics.emitted_events, 6)
            combined_ids = [r["event_id"] for r in sink1.records + sink2.records]

            sink_full = DryRunSink(capture=True)
            replay_records(records, ReplayConfig(namespace="replay", speed=0, seed=7), sink=sink_full)
            self.assertEqual(combined_ids, [r["event_id"] for r in sink_full.records])

    def test_synthetic_event_id_matches_source_symbol_sequence(self):
        records = load_raw_records(RAW_FIXTURE)

        expanded, synthetic_count = _expand_symbols(
            records,
            num_symbols=100,
            seed=6,
        )

        synthetic = [
            r for r in expanded
            if r.get("transport", {}).get("is_synthetic")
        ]

        self.assertGreater(synthetic_count, 0)
        self.assertTrue(synthetic)

        for record in synthetic:
            expected = (
                f"{record['source']}:"
                f"{record['symbol_native']}:"
                f"{record['sequence']}"
            )

            with self.subTest(event_id=record["event_id"]):
                self.assertEqual(record["event_id"], expected)

    def test_shared_native_symbol_scaling(self):
        records = load_raw_records(RAW_FIXTURE)

        binance = next(
            r for r in records if r["source"] == "binance"
        )
        coinbase = next(
            r for r in records if r["source"] == "coinbase"
        )

        sample = [
            dict(binance, symbol_native="SHAREDUSD"),
            dict(coinbase, symbol_native="SHAREDUSD"),
        ]

        for scale in (10, 100, 500):
            expanded, count = _expand_symbols(
                sample, num_symbols=scale, seed=6
            )

            distinct = {
                r["symbol_native"] for r in expanded
            }

            with self.subTest(scale=scale):
                self.assertEqual(len(distinct), scale)
                self.assertEqual(count, scale - 1)

    def test_kraken_synthetic_symbol_format(self):
        records = load_raw_records(RAW_FIXTURE)

        expanded, _ = _expand_symbols(
            records, num_symbols=100, seed=6
        )

        synthetic = [
            r for r in expanded
            if r["source"] == "kraken"
            and r.get("transport", {}).get("is_synthetic")
        ]

        self.assertTrue(synthetic)

        for record in synthetic:
            with self.subTest(event_id=record["event_id"]):
                self.assertRegex(
                    record["symbol_native"],
                    r"^[A-Z0-9]+/[A-Z0-9]+$",
                )
                self.assertEqual(
                    record["payload"]["symbol"],
                    record["symbol_native"],
                )
                self.assertEqual(
                    record["symbol_canonical"],
                    record["symbol_native"].replace("/", "-"),
                )

    def test_synthetic_payload_matches_native_symbol(self):
        records = load_raw_records(RAW_FIXTURE)

        symbol_keys = {
            "binance": "s",
            "coinbase": "product_id",
            "kraken": "symbol",
            "vnstock": "symbol",
        }

        for scale in (100, 500):
            expanded, synthetic_count = _expand_symbols(
                records,
                num_symbols=scale,
                seed=6,
            )

            synthetic = [
                r for r in expanded
                if r.get("transport", {}).get("is_synthetic")
            ]

            self.assertGreater(synthetic_count, 0)
            self.assertTrue(synthetic)

            mismatches = []

            for record in synthetic:
                key = symbol_keys.get(record["source"])

                if key is None:
                    continue

                actual = record["payload"].get(key)
                expected = record["symbol_native"]

                if actual != expected:
                    mismatches.append(
                        (record["event_id"], actual, expected)
                    )

            with self.subTest(scale=scale):
                self.assertEqual(
                    len(mismatches),
                    0,
                    f"Payload mismatches: {mismatches[:3]}",
                )

    def test_synthetic_symbol_scaling_and_official_csv(self):
        records = load_raw_records(RAW_FIXTURE)
        sink = DryRunSink(capture=True)
        res = replay_records(records, ReplayConfig(namespace="replay", speed=0, num_symbols=30, seed=99), sink=sink)
        self.assertGreater(res.metrics.synthetic_symbols, 0)
        distinct_syms = {r["symbol_native"] for r in sink.records}
        self.assertEqual(len(distinct_syms), 30)
        self.assertTrue(any(r.get("transport", {}).get("is_synthetic") for r in sink.records))

        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "BTCUSDT-trades-2026-11-27.csv"
            with csv_path.open("w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(["1001", "95000.00", "0.01", "950.00", "1795737600000", "true", "true"])
            loaded = load_official_csv_records(csv_path, symbol="BTCUSDT")
            self.assertEqual(len(loaded), 1)
            self.assertEqual(loaded[0]["symbol_canonical"], "BTC-USDT")
            self.assertEqual(loaded[0]["sequence"], 1001)


if __name__ == "__main__":
    unittest.main()
