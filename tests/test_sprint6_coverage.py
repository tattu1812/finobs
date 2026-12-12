"""Offline coverage tests: fixture results are not real-data acceptance."""
from __future__ import annotations

import copy
import gzip
import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
import zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import yaml

from evaluation.bench import coverage_s6, generate_scenarios as gen, preflight_s6


class CoverageTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.start = datetime(2026, 11, 25, 18, tzinfo=timezone.utc)
        self.doc = gen.incident(200, "FT02_volume_loss", "binance", "BTC", "BTCUSDT", self.start, .5, False,
                                "tuning", 200)
        self.symbols = {"binance": "BTCUSDT", "coinbase": "BTC-USD", "kraken": "BTC/USD"}
        self.day = self.root / "2026-11-25"
        self.day.mkdir()
        self.manifest = {"sources": {}}
        for source, symbol in self.symbols.items():
            rows = []
            for minute in range(-45, 30):
                ts = self.start + timedelta(minutes=minute, seconds=10)
                rows.append({"source": source, "symbol_native": symbol, "ingest_time": ts.isoformat(),
                             "event_time": "2000-01-01T00:00:00Z", "event_id": f"{source}:{minute}"})
            self.write_source(source, rows)
        self.write_manifest()
        self.splits = {"tuning": [self.doc["id"]], "eval": []}

    def test_reused_intervals_preserve_independent_scenario_counts(self):
        other = copy.deepcopy(self.doc)
        other["id"] = "S999_binance_same_window"
        splits = {"tuning": [self.doc["id"], other["id"]], "eval": []}
        result = coverage_s6.scan([self.doc, other], splits, self.root, min_records=1,
                                  max_missing_minutes=0)
        first, second = result["scenarios"]
        self.assertEqual(first["coverage_status"], "PASS")
        self.assertEqual(second["coverage_status"], "PASS")
        self.assertEqual(first["pairs"], second["pairs"])
        self.assertIsNot(first["pairs"], second["pairs"])

    def tearDown(self):
        self.tmp.cleanup()

    def write_source(self, source, rows):
        path = self.day / f"{source}.jsonl.gz"
        with gzip.open(path, "wt", encoding="utf-8") as out:
            for row in rows:
                out.write(json.dumps(row) + "\n")
        self.manifest["sources"][source] = {"file": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}

    def read_source(self, source):
        with gzip.open(self.day / f"{source}.jsonl.gz", "rt", encoding="utf-8") as stream:
            return [json.loads(line) for line in stream]

    def write_manifest(self):
        (self.day / "manifest.json").write_text(json.dumps(self.manifest), encoding="utf-8")

    def scan(self, **kw):
        return coverage_s6.scan([self.doc], self.splits, self.root, **kw)

    def test_complete_and_read_only(self):
        before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in self.day.iterdir()}
        result = self.scan(min_records=1, max_missing_minutes=0)
        row = result["scenarios"][0]
        self.assertEqual(row["coverage_status"], "PASS")
        self.assertEqual(row["pairs"]["binance"]["history_records"], 45)
        self.assertEqual(row["pairs"]["binance"]["window_records"], 30)
        self.assertEqual(row["pairs"]["binance"]["injection_records"], 10)
        self.assertEqual(row["missing_minutes"]["binance"], [])
        self.assertEqual(result["summary"]["tuning_pass"], 1)
        self.assertEqual(result["summary"]["incident_pass"], 1)
        self.assertEqual(before, {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in self.day.iterdir()})
        self.assertFalse((self.day / "_index").exists())
        json.dumps(result)

    def test_no_policy_is_not_verified(self):
        result = self.scan()
        self.assertEqual(result["summary"]["not_verified"], 1)
        self.assertEqual(result["scenarios"][0]["coverage_status"], "NOT_VERIFIED")

    def test_missing_source_is_not_verified(self):
        (self.day / "kraken.jsonl.gz").unlink()
        self.assertEqual(self.scan(min_records=1)["scenarios"][0]["coverage_status"], "NOT_VERIFIED")

    def test_missing_symbol_fails_policy(self):
        self.write_source("kraken", [])
        self.assertEqual(self.scan(min_records=1)["scenarios"][0]["coverage_status"], "FAIL")

    def test_missing_window_and_warmup_fail(self):
        rows = self.read_source("binance")
        self.write_source("binance", rows[:45])
        self.assertTrue(any("window_records=0" in e for e in self.scan(min_records=1)["scenarios"][0]["issues"]))
        self.write_source("binance", rows[45:])
        self.assertTrue(any("history_records=0" in e for e in self.scan(min_records=1)["scenarios"][0]["issues"]))

    def test_gap_and_duplicate_raw_rows(self):
        rows = self.read_source("coinbase")
        rows.pop(20)
        rows.append(copy.deepcopy(rows[20]))
        self.write_source("coinbase", rows)
        result = self.scan(min_records=1, max_missing_minutes=0)
        self.assertEqual(result["scenarios"][0]["coverage_status"], "FAIL")
        self.assertEqual(len(result["scenarios"][0]["missing_minutes"]["coinbase"]), 1)
        self.assertEqual(result["scenarios"][0]["pairs"]["coinbase"]["history_records"], 45)

    def test_bad_timestamp_and_corrupt_gzip_are_not_verified(self):
        rows = self.read_source("binance")
        rows[0]["ingest_time"] = "invalid"
        self.write_source("binance", rows)
        self.assertEqual(self.scan(min_records=1)["scenarios"][0]["coverage_status"], "NOT_VERIFIED")

    def test_deflate_corruption_does_not_abort_other_scenarios(self):
        with mock.patch("evaluation.bench.coverage_s6.gzip.open", side_effect=zlib.error("corrupt stream")):
            result = self.scan(min_records=1)
        self.assertEqual(result["scenarios"][0]["coverage_status"], "NOT_VERIFIED")
        (self.day / "binance.jsonl.gz").write_bytes(b"bad gzip")
        self.assertEqual(self.scan(min_records=1)["scenarios"][0]["coverage_status"], "NOT_VERIFIED")

    def test_missing_manifest_and_checksum_failure(self):
        (self.day / "manifest.json").unlink()
        self.assertEqual(self.scan(min_records=1)["scenarios"][0]["coverage_status"], "NOT_VERIFIED")
        self.write_manifest()
        checks = {(self.day.name, s): "PASS" for s in self.symbols}
        checks[(self.day.name, "binance")] = "FAIL"
        result = self.scan(min_records=1, sha_status=checks)
        self.assertEqual(result["scenarios"][0]["coverage_status"], "NOT_VERIFIED")
        self.assertIn("checksum FAIL", " ".join(result["scenarios"][0]["issues"]))

    def test_multiple_days_continue_and_control_count(self):
        second = gen.control(310, "binance", "BTC", "BTCUSDT", self.start + timedelta(days=1), "eval", 310, "ok")
        result = coverage_s6.scan([self.doc, second], {"tuning": [self.doc["id"]], "eval": [second["id"]]},
                                  self.root, min_records=1)
        self.assertEqual(result["summary"]["pass"], 1)
        self.assertEqual(result["summary"]["not_verified"], 1)
        self.assertEqual(result["scenarios"][1]["coverage_status"], "NOT_VERIFIED")
        self.assertFalse(result["summary"]["at_least_100"])

    def test_control_counts_and_threshold_summary_are_consistent(self):
        control = gen.control(310, "binance", "BTC", "BTCUSDT", self.start, "eval", 310, "ok")
        result = coverage_s6.scan([self.doc, control], {"tuning": [self.doc["id"]], "eval": [control["id"]]},
                                  self.root, min_records=1)
        summary = result["summary"]
        self.assertEqual((summary["pass"], summary["tuning_pass"], summary["eval_pass"]), (2, 1, 1))
        self.assertEqual((summary["incident_pass"], summary["control_pass"]), (1, 1))
        self.assertEqual(summary["total"], summary["pass"] + summary["fail"] + summary["not_verified"])

    def test_injection_window_must_have_records(self):
        rows = self.read_source("binance")
        self.write_source("binance", [r for r in rows if not 10 <= (datetime.fromisoformat(r["ingest_time"]) - self.start).total_seconds() / 60 < 20])
        result = self.scan(min_records=1)
        self.assertTrue(any("injection_records=0" in e for e in result["scenarios"][0]["issues"]))

    def test_cross_midnight_is_not_verified(self):
        self.doc["input"]["window"]["start"] = "2026-11-25T00:20:00.000Z"
        self.doc["input"]["window"]["end"] = "2026-11-25T00:50:00.000Z"
        self.assertEqual(self.scan(min_records=1)["scenarios"][0]["coverage_status"], "NOT_VERIFIED")

    def test_bad_offset_is_not_mistaken_for_coverage(self):
        rows = self.read_source("binance")
        rows[0]["ingest_time"] = "2026-11-25T18:00:00+07:00"
        self.write_source("binance", rows)
        self.assertEqual(self.scan(min_records=1)["scenarios"][0]["coverage_status"], "NOT_VERIFIED")

    def test_preflight_checksum_mismatch_and_json_cli(self):
        scenarios = self.root / "scenarios"
        scenarios.mkdir()
        (scenarios / f"{self.doc['id']}.yaml").write_text(yaml.safe_dump(self.doc), encoding="utf-8")
        split = self.root / "split.yaml"
        split.write_text(yaml.safe_dump(self.splits), encoding="utf-8")
        self.manifest["sources"]["binance"]["sha256"] = "0" * 64
        self.write_manifest()
        result = preflight_s6.check(scenarios, split, self.root, verify_sha256=True,
                                    verify_coverage=True, min_records=1)
        self.assertEqual(result["capture_sha256_status"], "FAIL")
        self.assertEqual(result["coverage"]["summary"]["not_verified"], 1)
        cmd = [sys.executable, "-B", "-m", "evaluation.bench.preflight_s6", "--scenarios", str(scenarios),
               "--split-file", str(split), "--data", str(self.root), "--json", "--verify-coverage",
               "--min-records", "1"]
        proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", check=False)
        self.assertEqual(proc.returncode, 1)  # this isolated fixture intentionally has fewer than 100 scenarios
        self.assertEqual(json.loads(proc.stdout)["coverage"]["summary"]["total"], 1)


if __name__ == "__main__":
    unittest.main()
