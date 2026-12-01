"""EV Sprint 6: bộ sinh kịch bản, injector mới, runner trên gói ngày (tổng hợp để CI chạy được)."""

from __future__ import annotations

import copy
import gzip
import json
import random
import tempfile
import unittest
from unittest import mock
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

from evaluation.bench import generate_scenarios as gen
from evaluation.bench import run_sprint6_eval as ev
from evaluation.injector.injector_v2 import SUPPORTED_FAULTS, inject_fault_window
from observability.detectors.features import ContractChecker, iso_ms
from observability.detectors.suite import load_config

DAY = "2026-11-25"
T0 = datetime(2026, 11, 25, 15, 0, tzinfo=timezone.utc)
NATIVE = {"binance": "BTCUSDT", "coinbase": "BTC-USD", "kraken": "BTC/USD"}


def _iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def _record(src: str, tid: int, at: datetime, price: float) -> dict:
    sym = NATIVE[src]
    et = at - timedelta(milliseconds=40)
    if src == "binance":
        payload = {"e": "trade", "E": int(et.timestamp() * 1000), "s": sym, "t": tid, "p": f"{price:.8f}",
                   "q": "0.01000000", "T": int(et.timestamp() * 1000), "m": True, "M": True}
        transport = {"batch_size": 1, "raw_bytes": 160, "msg_seq": None}
        version, canonical = "1.0.0", "BTC-USDT"
    elif src == "coinbase":
        payload = {"product_id": sym, "trade_id": str(tid), "price": f"{price:.2f}", "size": "0.01",
                   "time": _iso(et)[:-1] + "000Z", "side": "BUY"}
        transport = {"batch_size": 1, "raw_bytes": 260, "msg_seq": 1, "is_snapshot": False}
        version, canonical = "1.0.0", "BTC-USD"
    else:
        payload = {"symbol": sym, "side": "buy", "price": f"{price:.1f}", "qty": "0.01000000", "ord_type": "limit",
                   "trade_id": tid, "timestamp": _iso(et)[:-1] + "000Z"}
        transport = {"batch_size": 1, "raw_bytes": 190, "msg_seq": None, "is_snapshot": False}
        version, canonical = "1.1.0", "BTC-USD"
    return {"schema_version": version, "event_id": f"{src}:{sym}:{tid}", "source": src, "symbol_native": sym,
            "symbol_canonical": canonical, "event_type": "trade", "event_time": _iso(et), "ingest_time": _iso(at),
            "sequence": tid, "transport": transport, "payload": payload}


def make_day_pack(root: Path, minutes: int = 110) -> Path:
    """3 sàn BTC, mỗi 3 giây một trade, cùng một random walk (thị trường chung)."""
    rng = random.Random(7)
    day_dir = root / DAY
    day_dir.mkdir(parents=True)
    price, per_src = 58000.0, {s: [] for s in NATIVE}
    for step in range(minutes * 20):
        at = T0 + timedelta(seconds=3 * step)
        price *= 1 + rng.gauss(0, 0.0001)
        for k, src in enumerate(NATIVE):
            per_src[src].append(_record(src, 1000 + step, at + timedelta(milliseconds=100 * k), price))
    manifest = {"date": DAY, "sources": {}}
    for src, recs in per_src.items():
        with gzip.open(day_dir / f"{src}.jsonl.gz", "wt", encoding="utf-8") as fh:
            fh.writelines(json.dumps(r) + "\n" for r in recs)
        manifest["sources"][src] = {"file": f"{src}.jsonl.gz", "records": len(recs)}
    (day_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return root


def scenario(fault: str | None, src: str = "binance", intensity: float = 1.0) -> dict:
    start = T0 + timedelta(minutes=50)
    sid = 900
    doc = (gen.incident(sid, fault, src, "BTC", NATIVE[src], start, intensity, True, "eval", seed=1)
           if fault else gen.control(sid, src, "BTC", NATIVE[src], start, "eval", 1, "test"))
    return doc


class GeneratorTest(unittest.TestCase):
    def test_at_least_100_valid_scenarios_time_split(self):
        from evaluation.scenarios.validate import check_file, load_validators

        scenarios, split = gen.generate()
        self.assertGreaterEqual(len(scenarios), 100)
        self.assertGreaterEqual(len(split["eval"]) / len(scenarios), 0.40)
        self.assertFalse(set(split["tuning"]) & set(split["eval"]))
        by_id = {s["id"]: s for s in scenarios}
        tuning_end = max(by_id[i]["input"]["window"]["end"] for i in split["tuning"])
        eval_25 = [by_id[i]["input"]["window"]["start"] for i in split["eval"] if DAY in by_id[i]["input"]["window"]["start"]]
        self.assertLessEqual(tuning_end, min(eval_25))  # tuning hoàn toàn trước eval: không rò rỉ
        self.assertEqual({s["fault_type"] for s in scenarios if s["ground_truth"]["is_incident"]}, set(SUPPORTED_FAULTS))
        validators = load_validators()
        with tempfile.TemporaryDirectory() as tmp:
            for doc in scenarios[:15] + scenarios[-10:]:
                path = Path(tmp) / f"{doc['id']}.yaml"
                path.write_text(yaml.safe_dump(doc, allow_unicode=True), encoding="utf-8")
                self.assertEqual(check_file(path, validators), [], doc["id"])

    def test_committed_generated_files_match_generator(self):
        scenarios, split = gen.generate()
        on_disk = sorted(p.stem for p in gen.OUT_DIR.glob("S*.yaml"))
        self.assertEqual(on_disk, sorted(s["id"] for s in scenarios), "chạy lại generate_scenarios.py")
        self.assertEqual(yaml.safe_load(gen.SPLIT_PATH.read_text(encoding="utf-8")), split)


class InjectorWindowTest(unittest.TestCase):
    def test_new_faults(self):
        recs = [_record("binance", 1000 + i, T0 + timedelta(seconds=i), 58000.0) for i in range(120)]
        start, end = iso_ms(T0 + timedelta(seconds=60)), iso_ms(T0 + timedelta(seconds=90))
        mism = inject_fault_window(recs, fault_type="FT10_cross_source_mismatch", source="binance", symbol="BTCUSDT",
                                   start_ts=start, end_ts=end, intensity=0.4)
        self.assertAlmostEqual(float(mism.records[70]["payload"]["p"]), 58000.0 * 1.02, places=2)
        self.assertEqual(mism.ground_truth["affected_records"], 30)
        self.assertEqual((mism.ground_truth["start_ts"], mism.ground_truth["end_ts"]), (start, end))
        prec = inject_fault_window(recs, fault_type="FT08_type_precision", source="binance", symbol="BTCUSDT",
                                   start_ts=start, end_ts=end)
        self.assertEqual(prec.records[70]["payload"]["p"], "58000.00")
        rep = inject_fault_window(recs, fault_type="FT04_history_replay", source="binance", symbol="BTCUSDT",
                                  start_ts=start, end_ts=end, intensity=1.0)
        self.assertEqual(len(rep.records), 150)  # 30 bản ghi cũ phát lại
        ids = [r["event_id"] for r in rep.records]
        self.assertEqual(len(ids) - len(set(ids)), 30)
        # tiêm theo đoạn cho cùng kết quả với tiêm trên bản sao toàn bộ (cùng seed)
        from evaluation.injector.injector_v2 import inject_fault

        many = [_record("binance", 1000 + i, T0 + timedelta(seconds=i), 58000.0) for i in range(600)]
        for ft in ("FT02_volume_loss", "FT03_duplicate_events", "FT04_history_replay", "FT07_schema_drift"):
            win = inject_fault_window(many, fault_type=ft, source="binance", symbol="BTCUSDT",
                                      start_ts=iso_ms(T0 + timedelta(seconds=300)),
                                      end_ts=iso_ms(T0 + timedelta(seconds=360)), intensity=0.5, seed=3)
            full = inject_fault(many, fault_type=ft, source="binance", symbol="BTCUSDT", start_idx=300,
                                duration_count=60, intensity=0.5, seed=3)
            self.assertEqual(win.records, full.records, ft)
        self.assertEqual(many[300]["payload"].get("p"), "58000.00000000")  # bản gốc không bị sửa
        empty = inject_fault_window(recs, fault_type="FT01_stale_feed", source="kraken", symbol=None,
                                    start_ts=start, end_ts=end)
        self.assertEqual(empty.ground_truth["affected_records"], 0)
        self.assertEqual(len(empty.records), len(recs))


class StrictStartTest(unittest.TestCase):
    def test_alert_exactly_at_start_is_not_a_detection(self):
        from evaluation.bench.mttd_harness import evaluate_mttd

        gt = [{"fault_type": "FT07_schema_drift", "source": "binance", "affected_asset": "finobs:raw.binance.trade",
               "start_ts": "2026-11-25T20:10:00.000Z", "end_ts": "2026-11-25T20:15:00.000Z"}]
        at_start = [{"asset": "finobs:raw.binance.trade", "source": "binance", "detected_at": "2026-11-25T20:10:00.000Z"}]
        self.assertTrue(evaluate_mttd(scenario_id="x", ground_truths=gt, alerts=at_start).detected)  # hành vi cũ
        strict = evaluate_mttd(scenario_id="x", ground_truths=gt, alerts=at_start, strict_after_start=True)
        self.assertFalse(strict.detected)
        self.assertEqual((strict.early_alerts, strict.false_positives), (1, 1))
        after = [{**at_start[0], "detected_at": "2026-11-25T20:11:00.000Z"}]
        self.assertEqual(evaluate_mttd(scenario_id="x", ground_truths=gt, alerts=after,
                                       strict_after_start=True).mttd_seconds, 60.0)


class RunnerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.data = make_day_pack(Path(cls.tmp.name))
        cls.checker = ContractChecker()
        cls.cfg = load_config()

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def _run(self, doc):
        return ev.evaluate(ev.prepare(doc, self.data, self.checker), self.cfg)["row"]

    def test_control_window_on_clean_data_has_no_false_alert(self):
        row = self._run(scenario(None, "coinbase"))
        self.assertFalse(row["is_incident"])
        self.assertEqual(row["false_alert_minutes"], 0, row["false_alert_detectors"])

    def test_detects_each_fault_family_without_ground_truth(self):
        cases = {"FT09_value_anomaly": "cross_source_c1", "FT10_cross_source_mismatch": "cross_source_c1",
                 "FT07_schema_drift": "rule_threshold", "FT03_duplicate_events": "rule_threshold",
                 "FT01_stale_feed": None}
        for fault, detector in cases.items():
            with self.subTest(fault=fault):
                row = self._run(scenario(fault, "binance", 0.4 if fault == "FT10_cross_source_mismatch" else 1.0))
                self.assertTrue(row["detected"], row)
                self.assertGreaterEqual(row["mttd_seconds"], 0)
                if detector:
                    self.assertIn(detector, row["detectors_matched"])
                self.assertEqual(row["false_alert_minutes"], 0, row["false_alert_detectors"])

    def test_prepare_never_passes_ground_truth_to_detectors(self):
        prepared = ev.prepare(scenario("FT09_value_anomaly"), self.data, self.checker)
        blob = json.dumps(prepared["window"] + prepared["history"])
        self.assertNotIn("FT09", blob)
        self.assertNotIn("ground_truth", blob)

    def test_summary(self):
        rows = []
        for doc in (scenario("FT07_schema_drift"), scenario(None)):
            row = self._run(doc)
            row["split"] = "eval"
            rows.append(row)
        summ = ev.summarize(rows)
        self.assertEqual((summ["incidents"], summ["controls"], summ["detected"]), (1, 1, 1))
        self.assertEqual(summ["recall"], 1.0)
        self.assertEqual(summ["scenario_confusion"], {"tp": 1, "fp": 0, "fn": 0, "tn": 1})
        self.assertEqual(summ["scenario_f1"], 1.0)
        self.assertIn("FT07_schema_drift", summ["by_fault_type"])

    def test_scenario_classification_metrics_include_controls(self):
        rows = [
            {"is_incident": True, "detected": True, "false_alert_minutes": 0,
             "mttd_seconds": 60, "window_hours": 1, "alerts": 1, "matched_alerts": 1,
             "fault_type": "fault", "first_detector": "rule", "false_alert_detectors": {}},
            {"is_incident": True, "detected": False, "false_alert_minutes": 0,
             "mttd_seconds": None, "window_hours": 1, "alerts": 0, "matched_alerts": 0,
             "fault_type": "fault", "first_detector": None, "false_alert_detectors": {}},
            {"is_incident": False, "detected": False, "false_alert_minutes": 2,
             "mttd_seconds": None, "window_hours": 1, "alerts": 2, "matched_alerts": 0,
             "fault_type": "control", "first_detector": None, "false_alert_detectors": {}},
            {"is_incident": False, "detected": False, "false_alert_minutes": 0,
             "mttd_seconds": None, "window_hours": 1, "alerts": 0, "matched_alerts": 0,
             "fault_type": "control", "first_detector": None, "false_alert_detectors": {}},
        ]
        report = ev.summarize(rows)
        self.assertEqual(report["scenario_confusion"], {"tp": 1, "fp": 1, "fn": 1, "tn": 1})
        self.assertEqual(report["scenario_precision"], 0.5)
        self.assertEqual(report["scenario_recall"], 0.5)
        self.assertEqual(report["scenario_f1"], 0.5)
        self.assertEqual(report["alert_precision"], round(1 / 3, 4))

    def test_rca_heuristic_on_scenario_world(self):
        from evaluation.bench import run_rca_eval as rca

        prepared = ev.prepare(scenario("FT09_value_anomaly", "kraken"), self.data, self.checker)
        out = ev.evaluate(prepared, self.cfg)
        world, violations = rca.build_world(prepared, out["alerts"])
        from agent.tools.readonly_tools import ReadOnlyToolkit

        tk = ReadOnlyToolkit.from_world(world, jobs=rca.JOBS, violation_store=violations)
        gt = prepared["ground_truths"][0]
        res = rca.diagnose_heuristic(tk, gt["start_ts"], gt["end_ts"])
        self.assertEqual(res["candidates"][0], "finobs:raw.kraken.trade")
        lineage = tk.call("read_lineage", {"asset": "finobs:gold.ohlcv_1m", "direction": "upstream"})
        self.assertIn("finobs:raw.kraken.trade", lineage["datasets"])
        series = tk.call("read_metrics", {"metric": "close_price", "start": prepared["window_start"],
                                          "end": prepared["window_end"], "group": {"source": "kraken"}})
        self.assertEqual(series["series"][0]["group"]["source"], "kraken")
        cv = tk.call("read_incident", {"start": gt["start_ts"], "end": gt["end_ts"], "source": "kraken"})
        self.assertEqual(cv["contract_violations"]["samples"], [])  # không có mẫu lỗi giả

    def test_missing_day_pack_is_an_error(self):
        doc = copy.deepcopy(scenario(None))
        doc["input"]["dataset"] = "data/real/2030-01-01"
        with self.assertRaises(FileNotFoundError):
            ev.prepare(doc, self.data, self.checker)

    def test_cache_invalidates_when_scenario_or_capture_changes(self):
        doc = scenario("FT07_schema_drift")
        with tempfile.TemporaryDirectory() as tmp:
            cache = Path(tmp)
            with mock.patch.object(ev, "prepare", return_value={"id": "prepared"}) as builder:
                self.assertEqual(ev.prepared_cached(doc, self.data, self.checker, cache), {"id": "prepared"})
                ev.prepared_cached(doc, self.data, self.checker, cache)
                self.assertEqual(builder.call_count, 1)
                modified = copy.deepcopy(doc)
                modified["injection"]["params"]["intensity"] = 0.5
                ev.prepared_cached(modified, self.data, self.checker, cache)
                self.assertEqual(builder.call_count, 2)
                capture = self.data / DAY / "binance.jsonl.gz"
                # Metadata change represents a replaced capture file; no need to rewrite a large fixture.
                import os

                stat = capture.stat()
                os.utime(capture, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))
                try:
                    ev.prepared_cached(doc, self.data, self.checker, cache)
                    self.assertEqual(builder.call_count, 3)
                finally:
                    os.utime(capture, ns=(stat.st_atime_ns, stat.st_mtime_ns))


if __name__ == "__main__":
    unittest.main()
