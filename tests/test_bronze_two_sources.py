"""Two-source profile and reconstruction regression tests (synthetic fixtures only)."""
from __future__ import annotations

import csv
import gzip
import io
import json
import tarfile
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

from evaluation.bench import bronze_convert as cv
from evaluation.bench import coverage_s6, generate_scenarios as gen, preflight_s6
from evaluation.bench import run_rca_eval as rca
from evaluation.bench import generate_bronze_scenarios as bronze_gen
from evaluation.bench.profiles import get_profile
from evaluation.bench.run_sprint6_eval import MemoChecker, natives_for, prepare
from evaluation.scenarios.validate import check_file, load_validators
from evaluation.injector.injector_v2 import inject_fault_window
import yaml


class ProfileTests(unittest.TestCase):
    def test_isolation_and_legacy_defaults(self):
        old = get_profile("legacy_three_sources")
        new = get_profile("bronze_two_sources")
        self.assertEqual(old.sources, ("binance", "coinbase", "kraken"))
        self.assertEqual(new.sources, ("binance", "coinbase"))
        for field in ("scenarios", "split", "data", "cache", "reports"):
            self.assertNotEqual(getattr(old, field), getattr(new, field))
        self.assertEqual(set(natives_for("BTC")), set(old.sources))
        self.assertEqual(natives_for("BTC", new.sources), {"binance": "BTCUSDT", "coinbase": "BTC-USD"})

    def test_affected_count_is_actual_changes_not_eligible_count(self):
        records = [{"source": "binance", "symbol_native": "BTCUSDT", "event_id": str(i),
                    "ingest_time": f"2026-12-05T11:00:{i:02d}Z", "payload": {"p": "1"}} for i in range(10)]
        common = dict(fault_type="FT03_duplicate_events", source="binance", symbol="BTCUSDT",
                      start_ts="2026-12-05T11:00:00Z", end_ts="2026-12-05T11:01:00Z",
                      intensity=0.5, seed=42)
        out = inject_fault_window(records, **common, measure_actual=True)
        self.assertEqual(out.ground_truth["eligible_records"], 10)
        self.assertEqual(out.ground_truth["actual_affected_records"], len(out.records) - len(records))
        self.assertGreater(out.ground_truth["actual_affected_records"], 0)
        self.assertLess(out.ground_truth["actual_affected_records"], 10)
        no_effect = inject_fault_window(records, **{**common, "intensity": 0}, measure_actual=True)
        self.assertEqual(no_effect.ground_truth["actual_affected_records"], 0)

    def test_duplicate_event_id_does_not_hide_changed_content(self):
        checker = mock.Mock()
        checker.is_valid.side_effect = [True, False]
        memo = MemoChecker(checker, None, cache_by_content=True)
        first = {"event_id": "same", "payload": {"price": "1"}}
        second = {"event_id": "same", "payload": {"price": None}}
        self.assertTrue(memo.is_valid(first))
        self.assertFalse(memo.is_valid(second))
        self.assertEqual(checker.is_valid.call_count, 2)

    def test_prepare_refuses_wrong_profile_target(self):
        doc = gen.incident(1000, "FT01_stale_feed", "kraken", "BTC", "BTC/USD",
                           datetime(2026, 12, 5, 11, 15, tzinfo=timezone.utc), 1, False, "eval", 1)
        with self.assertRaisesRegex(ValueError, "not in profile"):
            prepare(doc, Path("unused"), mock.Mock(), get_profile("bronze_two_sources").sources)

    def test_bronze_rca_anchor_does_not_select_ground_truth_matched_alert(self):
        start = datetime(2026, 12, 5, 11, 15, tzinfo=timezone.utc)
        doc = gen.incident(1000, "FT01_stale_feed", "binance", "BTC", "BTCUSDT",
                           start, 1, False, "eval", 1)
        prepared = {"history": [], "window": [], "ground_truths": [{"source": "binance",
                    "affected_asset": "finobs:raw.binance.trade", "start_ts": "2026-12-05T11:25:00Z",
                    "end_ts": "2026-12-05T11:30:00Z"}], "detect_within_s": 300}
        alerts = [{"source": "coinbase", "detected_at": "2026-12-05T11:16:00Z"},
                  {"source": "binance", "detected_at": "2026-12-05T11:26:00Z"}]
        toolkit = mock.Mock()
        toolkit.toolbox.call.return_value = {"edges": []}
        world = mock.Mock()
        world.alerts = []
        with mock.patch.object(rca, "load_scenarios", return_value=[("eval", doc)]), \
             mock.patch.object(rca, "load_config"), mock.patch.object(rca, "ContractChecker"), \
             mock.patch.object(rca, "prepared_cached", return_value=prepared), \
             mock.patch.object(rca, "evaluate", return_value={"row": {"detected": True, "mttd_seconds": 60},
                                                             "alerts": alerts}), \
             mock.patch.object(rca, "build_world", return_value=(world, mock.Mock())), \
             mock.patch.object(rca.ReadOnlyToolkit, "from_world", return_value=toolkit), \
             mock.patch.object(rca, "diagnose_heuristic", return_value={"candidates": ["finobs:raw.binance.trade"], "elapsed_s": 0}) as diagnostic, \
             mock.patch.object(rca, "dataset_edges", return_value=[]), \
             mock.patch.object(rca, "diagnose", return_value={}):
            result = rca.run("eval", Path("unused"), 0, "bronze_two_sources")
        self.assertEqual(diagnostic.call_args.args[1], "2026-12-05T11:01:00.000Z")
        self.assertIn("independent of ground truth", result["evaluation_scope"])
        self.assertFalse(result["rows"][0]["rca_anchor_eligible"])
        self.assertFalse(result["rows"][0]["heuristic"]["ac1"])

    def test_preflight_detects_split_leakage_from_warmup(self):
        start = datetime(2026, 12, 5, 11, 15, tzinfo=timezone.utc)
        tune = gen.incident(1000, "FT01_stale_feed", "binance", "BTC", "BTCUSDT",
                            start, 1, False, "tuning", 1)
        evaluation = gen.control(1001, "coinbase", "BTC", "BTC-USD",
                                 start + timedelta(minutes=40), "eval", 2, "control")
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            for doc in (tune, evaluation):
                (root / f"{doc['id']}.yaml").write_text(yaml.safe_dump(doc, allow_unicode=True), encoding="utf-8")
            split = root / "split.yaml"
            split.write_text(yaml.safe_dump({"tuning": [tune["id"]], "eval": [evaluation["id"]]}), encoding="utf-8")
            result = preflight_s6.check(root, split, root, profile_name="bronze_two_sources")
        self.assertTrue(any("time leakage" in error for error in result["errors"]))

    def test_coverage_requires_only_profile_sources(self):
        doc = gen.control(1000, "binance", "BTC", "BTCUSDT",
                          datetime(2026, 12, 5, 11, 15, tzinfo=timezone.utc), "eval", 1, "control")
        with tempfile.TemporaryDirectory() as td:
            result = coverage_s6.scan([doc], {"eval": [doc["id"]]}, Path(td),
                                      sources=get_profile("bronze_two_sources").sources)
        state = result["scenarios"][0]
        self.assertEqual(state["required_sources"], ["binance", "coinbase"])
        self.assertEqual(set(state["required_symbols"]), {"binance", "coinbase"})
        self.assertEqual(state["coverage_status"], "NOT_VERIFIED")


class ScenarioGenerationTests(unittest.TestCase):
    def test_generated_set_requires_verified_nonoverlapping_windows(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            packs = []
            for day in ("2026-12-04", "2026-12-05"):
                pack = root / day
                pack.mkdir()
                start = datetime.fromisoformat(f"{day}T11:00:00+00:00")
                first = start - timedelta(minutes=45)
                sources, minutes = {}, {}
                for source, symbol in (("binance", "BTCUSDT"), ("coinbase", "BTC-USD")):
                    capture = pack / f"{source}.jsonl.gz"
                    capture.write_bytes(b"fixture")
                    sources[source] = {"file": capture.name, "sha256": cv.file_hash(capture),
                                       "symbols": {symbol: 75}}
                    for n in range(75):
                        minute = (first + timedelta(minutes=n)).isoformat()
                        minutes[f"{source}|{symbol}|{minute}"] = 1
                manifest = {"classification": "bronze_reconstructed_capture", "archive_sha256": cv.ARCHIVE_SHA256,
                            "snapshot_id": cv.SNAPSHOT_ID, "start": first.isoformat(),
                            "end_exclusive": (start + timedelta(minutes=30)).isoformat(),
                            "sources": sources, "records_per_minute": minutes}
                (pack / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
                packs.append(pack)
            starts = ["2026-12-04T11:00:00Z"], ["2026-12-05T11:00:00Z"]
            review = {fault: {"status": "PASS", "evidence": "synthetic test fixture"} for fault in gen.FAULTS}
            docs, split = bronze_gen.build(*packs, *starts, ["BTC"], 1, fault_review=review)
            self.assertEqual((len(docs), len(split["tuning"]), len(split["eval"])), (132, 77, 55))
            self.assertEqual(sum(d["ground_truth"]["is_incident"] for d in docs), 110)
            self.assertEqual({d["input"]["sources"][0] for d in docs}, {"binance", "coinbase"})
            validators = load_validators()
            for doc in docs:
                scenario = root / f"{doc['id']}.yaml"
                scenario.write_text(yaml.safe_dump(doc, allow_unicode=True), encoding="utf-8")
                self.assertEqual(check_file(scenario, validators), [], doc["id"])
            with self.assertRaisesRegex(ValueError, "overlap"):
                bronze_gen.build(packs[0], packs[0], starts[0], starts[0], ["BTC"], 1, fault_review=review)


class ConverterTests(unittest.TestCase):
    def test_conversion_preserves_duplicates_and_rejects_overwrite(self):
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError:
            self.skipTest("pyarrow is not installed")
        start = datetime(2026, 12, 5, 11, 0, tzinfo=timezone.utc)
        end = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            archive, index = root / "test.tgz", root / "index.csv"
            records = []
            with tarfile.open(archive, "w:gz") as tar:
                for source, symbol in (("binance", "BTCUSDT"), ("coinbase", "BTC-USD")):
                    name = f"trades_raw/data/{source}.parquet"
                    env = {"source": source, "symbol_native": symbol, "event_id": "same",
                           "event_time": start.isoformat(), "ingest_time": start.isoformat()}
                    row = {"source": source, "symbol": symbol, "event_ts": start, "ingest_ts": start,
                           "payload": json.dumps(env)}
                    sink = io.BytesIO()
                    pq.write_table(pa.Table.from_pylist([row, row]), sink)
                    info = tarfile.TarInfo(name)
                    info.size = sink.tell()
                    sink.seek(0)
                    tar.addfile(info, sink)
                    records.append({"path": name, "source": source, "ingest_min": start.isoformat(),
                                    "ingest_max": start.isoformat(), "present_in_archive": "True"})
            with index.open("w", newline="", encoding="utf-8") as out:
                w = csv.DictWriter(out, fieldnames=records[0].keys())
                w.writeheader()
                w.writerows(records)
            with mock.patch.object(cv, "ARCHIVE_SHA256", cv.file_hash(archive)), \
                 mock.patch.object(cv, "INDEX_SHA256", cv.file_hash(index)), \
                 mock.patch("observability.detectors.features.ContractChecker") as checker:
                checker.return_value.is_valid.return_value = True
                target = root / "capture"
                manifest = cv.convert(archive, index, target, start, end,
                                      {"binance": {"BTCUSDT"}, "coinbase": {"BTC-USD"}}, 0)
                self.assertEqual(manifest["classification"], "bronze_reconstructed_capture")
                for source in ("binance", "coinbase"):
                    with gzip.open(target / f"{source}.jsonl.gz", "rt", encoding="utf-8") as stream:
                        self.assertEqual(len(stream.readlines()), 2)
                    self.assertEqual(manifest["sources"][source]["sha256"], cv.file_hash(target / f"{source}.jsonl.gz"))
                with self.assertRaises(FileExistsError):
                    cv.convert(archive, index, target, start, end,
                               {"binance": {"BTCUSDT"}, "coinbase": {"BTC-USD"}}, 0)

    def test_missing_selected_file_is_rejected(self):
        start = datetime(2026, 12, 5, 11, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            index = Path(td) / "index.csv"
            index.write_text("path,source,ingest_min,ingest_max,present_in_archive\n"
                             "trades_raw/data/absent.parquet,binance,2026-12-05T11:00:00+00:00,"
                             "2026-12-05T11:01:00+00:00,False\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "missing"):
                cv.select(index, start, datetime(2026, 12, 5, 12, tzinfo=timezone.utc), {"binance"})


if __name__ == "__main__":
    unittest.main()
