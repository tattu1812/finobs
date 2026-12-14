"""Hồi cứu offline. Fixture tạo trong thư mục tạm, không cần snapshot hoặc Docker."""
from __future__ import annotations

import gzip
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from evaluation.bench import pilot_historical as bench
from observability.detectors.features import iso_ms, records_to_observations
from tools.e2e.synthetic import make_trade

START = datetime(2026, 12, 5, 11, tzinfo=timezone.utc)


def trade(src, seq, time, delay=50):
    return make_trade(src, bench.SYMBOLS[src], "BTC", seq, time, time + timedelta(milliseconds=delay),
                      60000.0, 0.1, False, seq)


def fixture(pack):
    profile = "laptop-dir-20261212"
    registered = json.loads(bench.PROFILE_REGISTRY.read_text(encoding="utf-8"))["profiles"][profile]
    sources = {}
    for source, symbol in bench.SYMBOLS.items():
        path = pack / f"{source}.jsonl.gz"
        with gzip.open(path, "wt", encoding="utf-8") as stream:
            for n in range(900):
                row = trade(source, 1000 + n, START + timedelta(seconds=n * 4), 50 + (n % 3))
                stream.write(json.dumps(row) + "\n")
        sources[source] = {"file": path.name, "sha256": bench.file_hash(path), "symbols": {symbol: 900}}
    manifest = {
        "classification": "bronze_reconstructed_capture", "clock": "ingest_time",
        "snapshot_id": bench.SNAPSHOT_ID, "dataset_profile": profile, "sources": sources,
        "start": iso_ms(START), "end_exclusive": iso_ms(START + timedelta(hours=1)),
        "provenance_sha256": registered["provenance_sha256"], "index_sha256": registered["index_sha256"],
    }
    (pack / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return manifest


class HistoricalPilotTest(unittest.TestCase):
    def test_event_clock_handles_boundaries_without_retiming(self):
        row = trade("binance", 42, START + timedelta(seconds=59), delay=2000)
        original = json.dumps(row)
        event = records_to_observations([row], bucket_clock="event_time")
        arrival = records_to_observations([row])
        self.assertEqual({r["ts"] for r in event}, {"2026-12-05T11:01:00.000Z"})
        self.assertEqual({r["ts"] for r in arrival}, {"2026-12-05T11:02:00.000Z"})
        values = {r["metric"]: r["value"] for r in event}
        self.assertEqual(values["last_live_trade_age_seconds"], 1)
        self.assertEqual(values["ingest_delay_p95_ms"], 2000)
        self.assertEqual(json.dumps(row), original)
        with self.assertRaises(ValueError):
            records_to_observations([row], bucket_clock="wall_time")

    def test_event_close_uses_gold_trade_id_order_on_ties(self):
        newer, older = (trade("coinbase", seq, START) for seq in (42, 41))
        newer["payload"]["price"] = "60001.00"
        older["payload"]["price"] = "60000.00"

        def close(**kwargs):
            obs = records_to_observations([newer, older], **kwargs)
            return next(r["value"] for r in obs if r["metric"] == "close_price")

        self.assertEqual(close(bucket_clock="event_time"), 60001.0)
        self.assertEqual(close(), 60000.0)

    def test_rejects_altered_provenance_and_pack(self):
        with tempfile.TemporaryDirectory() as td:
            pack = Path(td)
            manifest = fixture(pack)
            path = pack / "manifest.json"
            path.write_text(json.dumps(dict(manifest, provenance_sha256="bad")), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "provenance"):
                bench.evaluate(pack)
            path.write_text(json.dumps(manifest), encoding="utf-8")
            (pack / "binance.jsonl.gz").write_bytes(b"bad")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                bench.evaluate(pack)

    def test_isolation_detector_ground_truth_and_recurrent_skew(self):
        with tempfile.TemporaryDirectory() as td:
            pack = Path(td)
            fixture(pack)
            hashes = {p: bench.file_hash(p) for p in pack.iterdir()}
            report = bench.evaluate(pack)
            self.assertEqual(hashes, {p: bench.file_hash(p) for p in pack.iterdir()})
        summary = bench.summarize(report)
        self.assertNotIn("rows", summary)
        self.assertNotIn("event_id", json.dumps(summary))
        self.assertEqual(summary["control"]["binance"]["unique"], 900)
        self.assertEqual(summary["control"]["coinbase"]["nonempty_minutes"], 60)
        self.assertEqual(summary["control"]["coinbase"]["missing_ids"], 0)
        self.assertEqual(len(summary["hybrid_hit_at_1"]), 12)
        self.assertEqual(summary["hybrid_hit_at_1"]["FT03_duplicate_events.binance"], 1)
        self.assertEqual(report["clock"], "event_time")
        self.assertEqual(report["control_alerts"], {})
        self.assertEqual(len(report["scenarios"]), 12)
        for label, scenario in report["scenarios"].items():
            with self.subTest(label=label):
                self.assertEqual(scenario["result"], "PASS")
                self.assertGreater(scenario["changed_records"], 0)
                self.assertTrue(scenario["incidents"][0]["top"]["hybrid"])
                if label.startswith("FT10"):
                    self.assertEqual(scenario["matches"], scenario["ambiguous"])
        for ab in report["alg01"].values():
            self.assertEqual(ab["original"]["fault_alerts"], 5)
            self.assertEqual(ab["contaminated"]["fault_alerts"], 0)
            self.assertEqual(ab["exclude_prior_alerts"]["fault_alerts"], 5)
            self.assertEqual(ab["exclude_prior_alerts"]["control_alerts"], 0)
        control = [r for r in report["rows"] if r["scenario"] == "control"]
        self.assertEqual([r["value"] for r in control if r["metric"] == "trade_count_1m"], [15] * 120)
        self.assertEqual(sum(r["metric"] == "source_trust_score" for r in control), 118)
        self.assertNotIn("event_id", json.dumps(report, allow_nan=False))
        self.assertFalse(any(r["ts"] <= report["warmup_end"] and r["alerts"] for r in report["rows"]))
