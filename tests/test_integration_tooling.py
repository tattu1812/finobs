"""Unit test cho công cụ integration test (tools/e2e) và các sửa đổi đi kèm.

Không cần Docker/Kafka/PostgreSQL: dùng producer, Trino, DB giả. Các test này KHÔNG thay thế E2E thật
(tools/e2e/run_e2e.py), chỉ khóa logic thuần để regression nhanh.
"""

from __future__ import annotations

import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
for extra in (ROOT, ROOT / "platform" / "ingest"):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

from sinks import ContractGate  # noqa: E402

from tools.e2e import synthetic  # noqa: E402

UTC = timezone.utc
T0 = datetime(2026, 12, 14, 3, 0, tzinfo=UTC)  # thứ Hai, trong phiên HOSE (10:00 giờ VN)
GATE = ContractGate()


class SyntheticGeneratorTest(unittest.TestCase):
    def test_golden_is_deterministic_and_matches_documented_expectations(self):
        a, info_a = synthetic.golden_dataset()
        b, info_b = synthetic.golden_dataset()
        self.assertEqual(synthetic.records_digest(a), synthetic.records_digest(b))
        self.assertEqual(info_a, info_b)
        exp = synthetic.expected_layers(a, GATE)
        self.assertEqual(
            {k: exp[k] for k in ("generated", "dlq", "bronze", "vnstock_bronze", "silver_late_dropped",
                                 "silver_duplicates_dropped", "silver", "gold_ohlcv_rows", "gold_spread_rows")},
            {"generated": 1087, "dlq": 2, "bronze": 1085, "vnstock_bronze": 41, "silver_late_dropped": 2,
             "silver_duplicates_dropped": 3, "silver": 1039, "gold_ohlcv_rows": 30, "gold_spread_rows": 10})
        self.assertEqual(len(info_a["cases"]["duplicate"]), 3)
        self.assertEqual(len(info_a["cases"]["invalid"]), 2)

    def test_golden_bytes_unchanged_by_time_anchored_ids(self):
        records, _ = synthetic.golden_dataset()
        self.assertTrue(synthetic.records_digest(records).startswith("ce8644227bc7460a"))

    def test_live_profile_ids_increase_across_consecutive_runs_without_gaps(self):
        """Hai lần chạy liên tiếp (seed khác) trên cùng mã: ID lần sau > lần trước (như sàn thật), ID liên tiếp.
        Trước khi sửa, ID cơ sở ngẫu nhiên theo seed -> collector báo trade_id_out_of_order hàng loạt (faults-2)."""
        from collections import defaultdict
        from datetime import timedelta

        sym = ROOT / "config" / "symbols.json"
        p = synthetic.PROFILES["smoke"]
        first, _, _ = synthetic.build_profile(p, seed=7, t0=T0, symbols_file=sym)
        second, _, _ = synthetic.build_profile(p, seed=11, t0=T0 + timedelta(minutes=30), symbols_file=sym)
        ids = defaultdict(lambda: ([], []))
        for k, recs in enumerate((first, second)):
            for r in recs:
                ids[(r["source"], r["symbol_native"])][k].append(int(r["sequence"]))
        self.assertTrue(ids)
        for key, (a, b) in ids.items():
            if not a or not b:
                continue
            with self.subTest(key=key):
                self.assertGreater(min(b), max(a))
                self.assertEqual(sorted(set(a)), list(range(min(a), max(a) + 1)))

    def test_golden_invalid_records_are_exactly_the_schema_drift_cases(self):
        records, info = synthetic.golden_dataset()
        invalid = {r["event_id"] for r in records if GATE.errors(r)}
        self.assertEqual(invalid, set(info["cases"]["invalid"]))

    def test_profile_seed_reproducible_and_seed_changes_data(self):
        p = synthetic.PROFILES["smoke"]
        sym = ROOT / "config" / "symbols.json"
        r1, t1, _ = synthetic.build_profile(p, seed=5, t0=T0, symbols_file=sym)
        r2, t2, _ = synthetic.build_profile(p, seed=5, t0=T0, symbols_file=sym)
        r3, _, _ = synthetic.build_profile(p, seed=6, t0=T0, symbols_file=sym)
        self.assertEqual(synthetic.records_digest(r1), synthetic.records_digest(r2))
        self.assertEqual(t1, t2)
        self.assertNotEqual(synthetic.records_digest(r1), synthetic.records_digest(r3))

    def test_faults_profile_only_intended_records_violate_contract(self):
        records, truth, meta = synthetic.build_profile(
            synthetic.PROFILES["faults"], seed=7, t0=T0, symbols_file=ROOT / "config" / "symbols.json")
        bad = {(r["source"], r["symbol_native"]) for r in records if GATE.errors(r)}
        self.assertEqual(bad, {("binance", "ETHUSDT"), ("kraken", "XRP/USD"), ("coinbase", "SOL-USD")})
        kinds = {g["fault_type"] for g in truth if g["kind"] == "data_incident"}
        self.assertEqual(len(kinds), 11)
        self.assertTrue(any(g["kind"] == "market_event" for g in truth))
        for g in truth:
            self.assertIn("scenario_id", g)
            self.assertIn("seed", g)
            self.assertIn("expected_detectors", g)
        self.assertEqual(meta["t0"], "2026-12-14T03:00:00.000Z")

    def test_all_four_sources_and_vnstock_only_in_session(self):
        records, _, _ = synthetic.build_profile(
            synthetic.PROFILES["normal"], seed=1, t0=T0, symbols_file=ROOT / "config" / "symbols.json")
        self.assertEqual({r["source"] for r in records}, {"binance", "coinbase", "kraken", "vnstock"})
        for r in records:
            if r["source"] == "vnstock":
                self.assertTrue(synthetic.in_hose_session(synthetic.parse_ts(r["event_time"])))
        self.assertFalse([r for r in records if GATE.errors(r)])
        # thứ tự gửi = thứ tự đến (ingest_time không giảm)
        ingest = [r["ingest_time"] for r in records]
        self.assertEqual(ingest, sorted(ingest))

    def test_cli_dry_run_writes_summary_without_sending(self):
        out = Path(os.environ.get("TMP", ".")) / "finobs-synth-test-summary.json"
        try:
            with mock.patch("sys.stdout"):
                rc = synthetic.main(["--profile", "smoke", "--t0", "2026-12-14T03:00:00Z", "--dry-run",
                                     "--summary-out", str(out)])
            self.assertEqual(rc, 0)
            data = json.loads(out.read_text(encoding="utf-8"))
            self.assertIsNone(data["send"])
            self.assertEqual(data["generated"], sum(data["generated_by_source"].values()))
        finally:
            out.unlink(missing_ok=True)


class FakeProducer:
    def __init__(self, deliver: bool = True):
        self.deliver = deliver
        self.sent: list[tuple[str, bytes, list | None]] = []
        self._pending = []

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None):
        self.sent.append((topic, value, headers))
        self._pending.append(on_delivery)

    def poll(self, _timeout=0):
        return 0

    def flush(self, _timeout=None):
        if self.deliver:
            for cb in self._pending:
                cb(None, None)
            self._pending = []
        return len(self._pending)


class KafkaSinkTest(unittest.TestCase):
    def setUp(self):
        from infra.replay.replayer import KafkaSink

        self.KafkaSink = KafkaSink
        records, _ = synthetic.golden_dataset()
        self.valid = next(r for r in records if r["source"] == "kraken" and not GATE.errors(r))
        self.invalid = next(r for r in records if GATE.errors(r))

    def test_valid_to_namespace_topic_invalid_to_dlq_with_errors_header(self):
        producer = FakeProducer()
        sink = self.KafkaSink("unused:9092", "synth", producer=producer, gate=GATE)
        sink.write(self.valid)
        sink.write(self.invalid)
        sink.close()
        topics = [t for t, _, _ in producer.sent]
        self.assertEqual(topics, ["synth.kraken.trade", "synth.dlq"])
        self.assertIsNone(producer.sent[0][2])
        self.assertEqual(producer.sent[1][2][0][0], "finobs.errors")
        summary = sink.summary()
        self.assertEqual((summary["sent"], summary["valid"], summary["invalid_to_dlq"], summary["delivered"]),
                         (2, 1, 1, 2))

    def test_rejects_production_namespace_and_foreign_topic(self):
        from infra.replay.replayer import ReplayNamespaceError

        with self.assertRaises(Exception):
            self.KafkaSink("unused:9092", "raw", producer=FakeProducer(), gate=GATE)
        sink = self.KafkaSink("unused:9092", "synth", producer=FakeProducer(), gate=GATE)
        with self.assertRaises(ReplayNamespaceError):
            sink.write(self.valid, topic="raw.kraken.trade")

    def test_close_fails_loudly_when_records_undelivered(self):
        sink = self.KafkaSink("unused:9092", "synth", producer=FakeProducer(deliver=False), gate=GATE,
                              flush_timeout_s=0.1)
        sink.write(self.valid)
        with self.assertRaises(RuntimeError):
            sink.close()


class SequenceMetricsTest(unittest.TestCase):
    def _item(self, at: datetime, tid: int, eid: str | None = None):
        return (at, {"event_id": eid or f"binance:BTCUSDT:{tid}", "sequence": tid, "symbol_canonical": "BTC-USDT",
                     "payload": {"t": tid}})

    def test_duplicate_out_of_order_and_gap_per_arrival_minute(self):
        from observability.collectors.run_loop import SEQUENCE_METRICS, sequence_rows

        m = datetime(2026, 12, 14, 3, 0, tzinfo=UTC)
        items = [self._item(m + timedelta(seconds=1), 100), self._item(m + timedelta(seconds=2), 101),
                 self._item(m + timedelta(seconds=3), 101),           # trùng event_id
                 self._item(m + timedelta(seconds=4), 105),           # hở 102..104 (3 ID), 103 lấp sau
                 self._item(m + timedelta(seconds=30), 103)]          # đến muộn > 2 s so với 105
        rows = sequence_rows({("binance", "BTCUSDT"): items}, m + timedelta(minutes=1), recompute=2)
        self.assertEqual(len(rows), 2 * len(SEQUENCE_METRICS))
        latest = {r["metric_name"]: r["value"] for r in rows if r["window_start"] == "2026-12-14T03:00:00Z"}
        self.assertEqual(latest, {"trade_id_duplicate_count_1m": 1.0, "trade_id_out_of_order_count_1m": 1.0,
                                  "trade_id_gap_missing_1m": 2.0})
        empty = {r["metric_name"]: r["value"] for r in rows if r["window_start"] == "2026-12-14T02:59:00Z"}
        self.assertEqual(set(empty.values()), {0.0})

    def test_runner_fetches_sequence_metrics_that_detector_rules_use(self):
        import yaml

        from observability.detectors.runner import METRICS

        cfg = yaml.safe_load((ROOT / "config" / "detectors.yaml").read_text(encoding="utf-8"))
        text = json.dumps(cfg)
        for metric in ("trade_id_duplicate_count_1m", "trade_id_out_of_order_count_1m", "trade_id_gap_missing_1m"):
            self.assertIn(metric, text, "luật detector phải dùng metric này")
            self.assertIn(metric, METRICS, "runner phải lấy metric này từ metric store")


class FakeTrino:
    def __init__(self, minutes: list[str]):
        self.minutes = minutes
        self.sql: list[str] = []

    def query(self, sql: str):
        self.sql.append(sql)
        if "c.minute - INTERVAL" in sql:
            return [{"source": "binance", "symbol_std": "BTC/USD", "minute": m, "bps": 1.0, "n": 10,
                     "close": 60000.0 + i} for i, m in enumerate(self.minutes)]
        if "cross_exchange_spread" in sql:
            return [{"symbol_std": "BTC/USD", "minute": m, "spread_bps": 2.0, "n_sources": 3} for m in self.minutes]
        return []


class TableMetricsTest(unittest.TestCase):
    def test_multi_minute_close_price_each_minute_own_window(self):
        from observability.collectors import table_metrics

        trino = FakeTrino(["2026-12-14 02:50:00.000000 UTC", "2026-12-14 02:51:00.000000 UTC"])
        rows = table_metrics.distribution(trino, datetime(2026, 12, 14, 3, 0, 30, tzinfo=UTC), minutes=10)
        close = sorted((r for r in rows if r["metric_name"] == "close_price_1m"), key=lambda r: r["window_start"])
        self.assertEqual([r["window_start"][:16] for r in close], ["2026-12-14T02:50", "2026-12-14T02:51"])
        self.assertEqual([r["value"] for r in close], [60000.0, 60001.0])
        self.assertTrue(any("c.minute >=" in s for s in trino.sql))

    def test_default_one_minute_still_supported(self):
        from observability.collectors import table_metrics

        trino = FakeTrino([])
        table_metrics.distribution(trino, datetime(2026, 12, 14, 3, 0, 30, tzinfo=UTC))
        self.assertTrue(trino.sql)


def _alert(aid: str, detector: str, source: str, ts: str, symbol: str = "ETH-USD", **extra) -> dict:
    return {"alert_id": aid, "detector": detector, "metric": "trade_count_1m", "source": source, "symbol": symbol,
            "asset": f"finobs:raw.{source}.trade", "ts": ts, "anomaly_ts": ts, "detected_at": ts,
            "severity": "high", "score": 5.0, "observed": 1.0, "baseline": 10.0, "evidence": extra, "status": "open"}


class LiveRcaTest(unittest.TestCase):
    def _rca(self, marquez_url=None):
        from observability.rca.live_rca import LiveRca

        rca = LiveRca(marquez_url=marquez_url, connect=lambda: None)
        obs = []
        base = datetime(2026, 12, 14, 2, 30, tzinfo=UTC)
        for k in range(40):
            ts = synthetic.iso_ms(base + timedelta(minutes=k))
            for src in ("binance", "coinbase", "kraken"):
                drop = src == "coinbase" and k >= 32
                obs.append({"ts": ts, "asset": f"finobs:raw.{src}.trade", "metric": "trade_count_1m",
                            "value": 2.0 if drop else 100.0 + k % 3})
        rca.observations = lambda start, end: obs
        return rca

    def test_incident_ranks_faulty_source_with_evidence_static_lineage(self):
        rca = self._rca()
        alerts = [_alert("a1", "zscore", "coinbase", "2026-12-14T03:02:00.000Z"),
                  _alert("a2", "rule_threshold", "coinbase", "2026-12-14T03:03:00.000Z")]
        out = rca.incidents(datetime(2026, 12, 14, 2, 30, tzinfo=UTC), datetime(2026, 12, 14, 3, 10, tzinfo=UTC),
                            alerts=alerts)
        self.assertEqual(out["lineage_source"], "static")
        self.assertEqual(len(out["incidents"]), 1)
        inc = out["incidents"][0]
        self.assertTrue(inc["candidates"])
        self.assertTrue(all(c["evidence"] for c in inc["candidates"]))
        self.assertIn("finobs:raw.coinbase.trade", [c["candidate_node"] for c in inc["candidates"][:3]])
        self.assertIn("finobs:bronze.trades_raw", inc["impacted_downstream"])

    def test_marquez_unavailable_falls_back_to_static_lineage(self):
        rca = self._rca(marquez_url="http://127.0.0.1:9")
        out = rca.incidents(datetime(2026, 12, 14, 2, 30, tzinfo=UTC), datetime(2026, 12, 14, 3, 10, tzinfo=UTC),
                            alerts=[_alert("a1", "zscore", "kraken", "2026-12-14T03:02:00.000Z")])
        self.assertEqual(out["lineage_source"], "static_fallback")
        self.assertTrue(out["lineage_error"])
        self.assertEqual(len(out["incidents"]), 1)

    def test_no_alerts_no_incidents(self):
        out = self._rca().incidents(datetime(2026, 12, 14, 2, 30, tzinfo=UTC),
                                    datetime(2026, 12, 14, 3, 10, tzinfo=UTC), alerts=[])
        self.assertEqual(out["incidents"], [])


class LineageNamesTest(unittest.TestCase):
    def test_static_lineage_jobs_match_names_emitted_by_pipeline(self):
        """RCA live dùng lineage tĩnh khi Marquez tắt: tên job phải đúng tên OpenLineage mà code thật phát."""
        import re

        from observability.rca.live_rca import STATIC_JOBS

        emitted = set()
        for path in (ROOT / "platform").rglob("*.py"):
            text = path.read_text(encoding="utf-8")
            emitted |= set(re.findall(r'lineage\.start\("([a-z_]+)"', text))
        streaming_jobs = emitted - {"silver_gold_rebuild"}  # job batch rebuild, không thuộc đồ thị streaming
        self.assertEqual(set(STATIC_JOBS), streaming_jobs)


class ApiLiveModeTest(unittest.TestCase):
    def _client(self, rca):
        from fastapi.testclient import TestClient

        import api.main as api_main

        real = api_main.LiveBackend

        def factory(dsn, lookback, marquez_url=None):
            backend = real(dsn, lookback, ttl_s=0, rca=rca)
            return backend

        env = {"FINOBS_API_MODE": "live", "FINOBS_METRIC_DSN": "postgresql://x:y@localhost:1/z"}
        patches = [mock.patch.dict(os.environ, env), mock.patch.object(api_main, "LiveBackend", factory)]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        client = TestClient(api_main.app)
        client.__enter__()
        self.addCleanup(client.__exit__, None, None, None)
        return client

    def test_live_incidents_trust_and_k_filter(self):
        rca = LiveRcaTest()._rca()
        alerts = [_alert("a1", "zscore", "coinbase", "2026-12-14T03:02:00.000Z"),
                  _alert("c1", "cross_source_c1", "coinbase", "2026-12-14T03:02:00.000Z", source_trust_score=0.2)]
        rca.alerts = lambda start, end: alerts

        class Conn:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def cursor(self):
                return self

            def execute(self, *_a):
                pass

            def fetchone(self):
                return (2,)

        rca._connect = Conn
        client = self._client(rca)
        h = client.get("/health").json()
        self.assertEqual((h["status"], h["mode"]), ("ok", "live"))
        incidents = client.get("/incidents").json()
        self.assertEqual(len(incidents), 1)
        one = client.get(f"/incidents/{incidents[0]['id']}", params={"k": 1}).json()
        self.assertTrue(all(c["rank"] <= 1 for c in one["candidates"]))
        self.assertEqual(client.get("/incidents/NOPE").status_code, 404)
        self.assertEqual(client.get(f"/incidents/{incidents[0]['id']}", params={"k": 0}).status_code, 422)
        trust = client.get("/sources/trust").json()
        self.assertEqual([(t["source"], t["trust_score"]) for t in trust], [("coinbase", 0.2)])

    def test_backend_down_gives_503_not_stale_data(self):
        rca = LiveRcaTest()._rca()

        def boom(*_a, **_k):
            raise ConnectionError("db down")

        rca.alerts = boom
        rca._connect = boom
        client = self._client(rca)
        self.assertEqual(client.get("/health").status_code, 503)
        self.assertEqual(client.get("/incidents").status_code, 503)

    def test_snapshot_mode_unchanged(self):
        from fastapi.testclient import TestClient

        import api.main as api_main

        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("FINOBS_API_MODE", None)
            with TestClient(api_main.app) as client:
                self.assertEqual(client.get("/health").json()["mode"], "synthetic_replay")
                self.assertTrue(client.get("/incidents").json())


class MatchAlertsTest(unittest.TestCase):
    def test_detected_missed_market_event_and_false_positive(self):
        from tools.e2e.run_e2e import match_alerts

        truth = [
            {"scenario_id": "f-01", "fault_type": "FT02_volume_loss", "kind": "data_incident", "source": "binance",
             "symbol": "XRPUSDT", "start_ts": "2026-12-14T03:00:00.000Z", "end_ts": "2026-12-14T03:03:00.000Z",
             "phase": "live", "expected_detectors": ["zscore"], "seed": 1},
            {"scenario_id": "f-02", "fault_type": "FT01_stale_feed", "kind": "data_incident", "source": "kraken",
             "symbol": "SOL/USD", "start_ts": "2026-12-14T03:03:00.000Z", "end_ts": "2026-12-14T03:09:00.000Z",
             "phase": "live", "expected_detectors": ["rule_threshold"], "seed": 2},
            {"scenario_id": "f-MKT", "fault_type": "MARKET_EVENT", "kind": "market_event", "source": "all",
             "symbol": "SOL", "start_ts": "2026-12-14T03:06:00.000Z", "end_ts": "2026-12-14T03:07:00.000Z",
             "phase": "live", "expected_detectors": [], "seed": 3},
        ]
        alerts = [
            {"alert_id": "a", "detector": "zscore", "source": "binance", "symbol": "XRP-USDT",
             "ts": "2026-12-14T03:01:00.000Z", "detected_at": "2026-12-14T03:01:40.000Z"},
            {"alert_id": "fp", "detector": "zscore", "source": "coinbase", "symbol": "BTC-USD",
             "ts": "2026-12-14T03:01:00.000Z", "detected_at": "2026-12-14T03:01:40.000Z"},
        ]
        rows, fps = match_alerts(truth, alerts)
        by = {r["scenario_id"]: r for r in rows}
        self.assertEqual(by["f-01"]["result"], "PASS")
        self.assertEqual(by["f-01"]["detection_latency_s"], 100.0)
        self.assertEqual((by["f-02"]["result"], by["f-02"]["false_negative"]), ("FAIL", 1))
        self.assertEqual(by["f-MKT"]["result"], "PASS")
        self.assertEqual([a["alert_id"] for a in fps], ["fp"])

    def test_offsets_filter_selects_one_run(self):
        from tools.e2e.run_e2e import delta, offsets_filter

        before = {"synth.binance.trade": {0: 5, 1: 7}}
        after = {"synth.binance.trade": {0: 9, 1: 7}}
        self.assertEqual(delta(before, after), {"synth.binance.trade": 4})
        sql = offsets_filter(before, after)
        self.assertIn("kafka_partition = 0 AND kafka_offset >= 5 AND kafka_offset < 9", sql)
        self.assertEqual(offsets_filter({}), "(1=0)")



class UnmatchedClassTest(unittest.TestCase):
    def test_classify_unmatched_alerts(self):
        from tools.e2e.run_e2e import classify_unmatched

        started = datetime(2026, 12, 13, 14, 31, 17, tzinfo=UTC)
        end = datetime(2026, 12, 13, 14, 40, 17, tzinfo=UTC)
        # detected_at = mốc dữ liệu; recorded_at = giờ thật. Alert thứ hai thuộc phần lịch sử gửi dồn:
        # detected_at (14:20) trước lúc bắt đầu nhưng được ghi sau -> KHÔNG phải pre_run.
        fps = [{"ts": "2026-12-13T14:18:00.000Z", "detected_at": "2026-12-13T14:18:00.000Z",
                "recorded_at": "2026-12-13T14:18:40.000Z"},
               {"ts": "2026-12-13T14:20:00.000Z", "detected_at": "2026-12-13T14:20:00.000Z",
                "recorded_at": "2026-12-13T14:33:00.000Z"},
               {"ts": "2026-12-13T14:40:00.000Z", "detected_at": "2026-12-13T14:40:00.000Z",
                "recorded_at": "2026-12-13T14:41:30.000Z"}]
        # alert độ tươi cho phút 14:31 (kết thúc trước lúc bắt đầu 14:31:17) ghi 5 s sau: mô tả khoảng im lặng trước
        fps.append({"ts": "2026-12-13T14:31:00.000Z", "detected_at": "2026-12-13T14:31:00.000Z",
                    "recorded_at": "2026-12-13T14:31:22.000Z", "metric": "last_live_trade_age_seconds"})
        got = classify_unmatched(fps, started, end)
        self.assertEqual({k: len(v) for k, v in got.items()}, {"pre_run": 2, "post_end": 1, "in_window": 1})
        self.assertEqual([a["unmatched_class"] for a in fps], ["pre_run", "in_window", "post_end", "pre_run"])


class PreflightIsolationTest(unittest.TestCase):
    def test_flags_real_data_telegram_and_wrong_project(self):
        from tools.e2e import preflight

        env = {"COMPOSE_PROJECT_NAME": "finobs", "TELEGRAM_BOT_TOKEN": "x",
               "RAW_DIR": preflight.REAL_DATA_DIRS[0] + "\\iceberg"}
        checks = preflight.check_isolation(env)
        fails = {c.name for c in checks if c.status == "FAIL"}
        self.assertIn("cách ly dữ liệu thật", fails)
        self.assertIn("project test", fails)
        self.assertIn("TELEGRAM_BOT_TOKEN trong .env.it", fails)

    def test_example_env_is_isolated(self):
        from tools.e2e import preflight

        env = preflight.read_env(preflight.ENV_IT_EXAMPLE)
        self.assertFalse([c for c in preflight.check_isolation(env) if c.status == "FAIL"])


class ComposeOverlayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import yaml

        class Loader(yaml.SafeLoader):
            pass

        for tag in ("!override", "!reset"):
            Loader.add_constructor(tag, lambda loader, node: (
                loader.construct_sequence(node) if isinstance(node, yaml.SequenceNode)
                else loader.construct_mapping(node) if isinstance(node, yaml.MappingNode)
                else loader.construct_scalar(node)))
        cls.it = yaml.load((ROOT / "infra" / "docker-compose.it.yml").read_text(encoding="utf-8"), Loader=Loader)

    def test_project_and_container_names_isolated(self):
        self.assertEqual(self.it["name"], "finobs-it")
        for name, svc in self.it["services"].items():
            if "container_name" in svc:
                self.assertTrue(svc["container_name"].startswith("finobs-it-"), name)

    def test_real_producer_disabled_and_no_telegram(self):
        services = self.it["services"]
        self.assertNotIn("default", services["producer"].get("profiles", ["default"]))
        self.assertTrue(services["producer"]["profiles"])
        am_env = services["alertmanager"]["environment"]
        for key in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "HEARTBEAT_URL"):
            self.assertEqual(am_env.get(key), "", key)
        am_cfg = (ROOT / "infra" / "configs" / "alertmanager" / "it" / "alertmanager.it.yml").read_text("utf-8")
        config_lines = [ln for ln in am_cfg.lower().splitlines() if not ln.lstrip().startswith("#")]
        self.assertFalse([ln for ln in config_lines if "telegram" in ln or "bot_token" in ln])

    def test_bronze_reads_only_synthetic_topics(self):
        env = self.it["services"]["bronze-stream"]["environment"]
        pattern = env["KAFKA_TOPIC_PATTERN"]
        self.assertTrue(pattern.startswith("synth"))
        self.assertNotIn("raw", pattern)



class RealDataPreflightTest(unittest.TestCase):
    """Bảng Iceberg giả tí hon trong thư mục tạm: kiểm logic đối chiếu snapshot ghim, KHÔNG chạm A:."""

    def setUp(self):
        try:
            import fastavro  # noqa: F401
        except ImportError:
            self.skipTest("cần fastavro (pip install fastavro)")
        import tempfile

        self.tmp = Path(tempfile.mkdtemp(prefix="finobs-rdp-"))
        self.addCleanup(__import__("shutil").rmtree, self.tmp, True)
        self.table = self.tmp / "realdata" / "snap" / "trades_raw"
        (self.table / "metadata").mkdir(parents=True)
        data = self.table / "data" / "source=binance"
        data.mkdir(parents=True)
        (data / "a.parquet").write_bytes(b"x" * 10)
        (data / "orphan.parquet").write_bytes(b"y" * 3)
        self._write_avro("m1-m0.avro", {"type": "record", "name": "e", "fields": [
            {"name": "status", "type": "int"},
            {"name": "data_file", "type": {"type": "record", "name": "df", "fields": [
                {"name": "file_path", "type": "string"}, {"name": "file_size_in_bytes", "type": "long"},
                {"name": "record_count", "type": "long"},
                {"name": "partition", "type": {"type": "record", "name": "p", "fields": [
                    {"name": "source", "type": "string"}]}}]}}]},
            [{"status": 1, "data_file": {"file_path": "s3://w/t/data/source=binance/a.parquet",
                                         "file_size_in_bytes": 10, "record_count": 7,
                                         "partition": {"source": "binance"}}}])
        self._write_avro("snap-11-1-x.avro", {"type": "record", "name": "ml", "fields": [
            {"name": "manifest_path", "type": "string"}]}, [{"manifest_path": "s3://w/t/metadata/m1-m0.avro"}])
        schema = {"schema-id": 0, "fields": [{"id": i, "name": n} for i, n in enumerate(
            __import__("tools.e2e.real_data_preflight", fromlist=["x"]).BRONZE_COLUMNS)]}
        meta = {"format-version": 2, "table-uuid": "u", "location": "s3://w/t", "current-schema-id": 0,
                "schemas": [schema], "partition-specs": [], "current-snapshot-id": 22, "snapshots": [
                    {"snapshot-id": 11, "sequence-number": 1, "timestamp-ms": 0, "manifest-list":
                     "s3://w/t/metadata/snap-11-1-x.avro", "summary": {"total-records": "7", "total-data-files": "1"}},
                    {"snapshot-id": 22, "sequence-number": 2, "timestamp-ms": 0, "manifest-list":
                     "s3://w/t/metadata/snap-22-1-missing.avro", "summary": {"total-records": "9"}}]}
        (self.table / "metadata" / "00002-abc.metadata.json").write_text(json.dumps(meta), encoding="utf-8")

    def _write_avro(self, name, schema, rows):
        import fastavro

        with open(self.table / "metadata" / name, "wb") as fh:
            fastavro.writer(fh, fastavro.parse_schema(schema), rows)

    def _run(self, *extra):
        from tools.e2e import real_data_preflight as rdp

        out = self.tmp / "report"
        with mock.patch("sys.stdout"):
            rc = rdp.main(["--table-dir", str(self.table), "--tar", str(self.tmp / "none.tar"),
                           "--out", str(out), *extra])
        return rc, json.loads((out / "real-data-preflight.json").read_text(encoding="utf-8"))

    def test_pinned_snapshot_verified_current_without_manifest_list_is_warn(self):
        rc, rep = self._run("--snapshot-id", "11")
        self.assertEqual((rc, rep["status"]), (0, "PASS"))
        v = rep["restorable_snapshot"]
        self.assertEqual((v["referenced_data_files"], v["missing_data_files"], v["records"]), (1, 0, 7))
        self.assertEqual(v["orphan_files_on_disk"], 1)
        self.assertTrue(rep["checks"]["current_snapshot"].startswith("WARN"))

    def test_missing_data_file_fails(self):
        (self.table / "data" / "source=binance" / "a.parquet").unlink()
        rc, rep = self._run("--snapshot-id", "11")
        self.assertEqual((rc, rep["status"]), (1, "FAIL"))
        self.assertEqual(rep["restorable_snapshot"]["missing_data_files"], 1)

    def test_pinned_snapshot_without_manifest_list_fails(self):
        rc, rep = self._run("--snapshot-id", "22")
        self.assertEqual(rep["status"], "FAIL")

    def test_refuses_report_inside_real_data_dir(self):
        from tools.e2e import real_data_preflight as rdp

        with mock.patch("sys.stderr"):
            rc = rdp.main(["--table-dir", str(self.table), "--out", str(self.table / "x")])
        self.assertEqual(rc, 2)
        self.assertFalse((self.table / "x").exists())



class SnapshotProfileTest(unittest.TestCase):
    """snapshot_index -> provenance -> profile đã đăng ký -> bronze_convert (thư mục giải nén và TAR thường)."""

    def setUp(self):
        try:
            import fastavro  # noqa: F401
            import pyarrow  # noqa: F401
        except ImportError:
            self.skipTest("cần fastavro + pyarrow")
        import struct
        import tempfile

        import fastavro
        import pyarrow as pa
        import pyarrow.parquet as pq

        from evaluation.bench import bronze_convert as cv

        self.cv = cv
        self.tmp = Path(tempfile.mkdtemp(prefix="finobs-snapidx-"))
        self.addCleanup(__import__("shutil").rmtree, self.tmp, True)
        self.root = self.tmp / "real" / "snap"
        self.table = self.root / "trades_raw"
        (self.table / "metadata").mkdir(parents=True)
        self.start = datetime(2026, 12, 5, 11, 0, tzinfo=UTC)
        micros = int(self.start.timestamp() * 1_000_000)
        bound = struct.pack("<q", micros)
        cols = ["source", "symbol", "symbol_canonical", "event_id", "event_ts", "ingest_ts", "payload",
                "kafka_topic", "kafka_partition", "kafka_offset", "kafka_ts", "bronze_ts"]
        ids = {c: i + 1 for i, c in enumerate(cols)}
        entries = []
        for source, symbol in (("binance", "BTCUSDT"), ("coinbase", "BTC-USD")):
            rel = f"data/source={source}/part-0.parquet"
            (self.table / rel).parent.mkdir(parents=True)
            env = {"source": source, "symbol_native": symbol, "event_id": "same",
                   "event_time": self.start.isoformat(), "ingest_time": self.start.isoformat()}
            row = {"source": source, "symbol": symbol, "event_ts": self.start,
                   "ingest_ts": self.start, "payload": json.dumps(env)}
            pq.write_table(pa.Table.from_pylist([row, row]), self.table / rel)
            bounds = [{"key": ids["ingest_ts"], "value": bound}, {"key": ids["event_ts"], "value": bound}]
            entries.append({"status": 1, "data_file": {
                "file_path": f"s3://w/t/{rel}", "file_size_in_bytes": (self.table / rel).stat().st_size,
                "record_count": 2, "partition": {"source": source}, "lower_bounds": bounds, "upper_bounds": bounds}})
        kv = {"type": "array", "items": {"type": "record", "name": "kv", "fields": [
            {"name": "key", "type": "int"}, {"name": "value", "type": "bytes"}]}}
        manifest_schema = {"type": "record", "name": "e", "fields": [
            {"name": "status", "type": "int"},
            {"name": "data_file", "type": {"type": "record", "name": "df", "fields": [
                {"name": "file_path", "type": "string"}, {"name": "file_size_in_bytes", "type": "long"},
                {"name": "record_count", "type": "long"},
                {"name": "partition", "type": {"type": "record", "name": "p", "fields": [
                    {"name": "source", "type": "string"}]}},
                {"name": "lower_bounds", "type": kv}, {"name": "upper_bounds", "type": kv}]}}]}
        manifest_schema["fields"][1]["type"]["fields"][-1]["type"] = {"type": "array", "items": "kv"}
        with open(self.table / "metadata" / "m-m0.avro", "wb") as fh:
            fastavro.writer(fh, fastavro.parse_schema(manifest_schema), entries)
        with open(self.table / "metadata" / "snap-1.avro", "wb") as fh:
            fastavro.writer(fh, fastavro.parse_schema({"type": "record", "name": "ml", "fields": [
                {"name": "manifest_path", "type": "string"}]}), [{"manifest_path": "s3://w/t/metadata/m-m0.avro"}])
        self.sid = int(cv.SNAPSHOT_ID)
        meta = {"format-version": 2, "location": "s3://w/t", "current-schema-id": 0,
                "schemas": [{"schema-id": 0, "fields": [{"id": ids[c], "name": c} for c in cols]}],
                "snapshots": [{"snapshot-id": self.sid, "sequence-number": 1, "timestamp-ms": 0, "schema-id": 0,
                               "manifest-list": "s3://w/t/metadata/snap-1.avro",
                               "summary": {"total-records": "4", "total-data-files": "2"}}]}
        (self.table / "metadata" / "00001-abc.metadata.json").write_text(json.dumps(meta), encoding="utf-8")

    def _profile(self, tar=None, name="test-profile"):
        from evaluation.bench import snapshot_index as si

        index, prov = si.build_index(self.table, self.sid, tar)
        self.assertTrue(prov["consistent"], prov)
        out = self.tmp / f"out-{name}"
        prov_path = si.write_outputs(index, prov, out, name)
        registry = self.tmp / f"registry-{name}.json"
        registry.write_text(json.dumps({"profiles": {name: {"provenance_sha256": si.file_hash(prov_path)}}}),
                            encoding="utf-8")
        return out / "active_index.csv", prov_path, registry, index

    def _convert(self, source_path, index, profile):
        target = self.tmp / f"pack-{profile['name']}"
        with mock.patch("observability.detectors.features.ContractChecker") as checker:
            checker.return_value.is_valid.return_value = True
            return target, self.cv.convert(source_path, index, target, self.start, self.start + timedelta(hours=1),
                                           {"binance": {"BTCUSDT"}, "coinbase": {"BTC-USD"}}, 0, profile=profile)

    def test_index_from_manifest_bounds_without_reading_parquet(self):
        _idx, _prov, _reg, rows = self._profile()
        self.assertEqual([r["path"] for r in rows], ["trades_raw/data/source=binance/part-0.parquet",
                                                     "trades_raw/data/source=coinbase/part-0.parquet"])
        self.assertEqual(rows[0]["ingest_min"], "2026-12-05T11:00:00.000000Z")
        self.assertEqual({r["present_in_archive"] for r in rows}, {"True"})

    def test_directory_profile_converts_and_records_provenance(self):
        index, prov, registry, _ = self._profile(name="dir-profile")
        profile = self.cv.load_profile(prov, registry)
        self.assertEqual(profile["kind"], "directory")
        target, manifest = self._convert(self.root, index, profile)
        self.assertEqual(manifest["dataset_profile"], "dir-profile")
        self.assertIsNone(manifest["archive_sha256"])
        self.assertEqual(len(manifest["data_file_sha256"]), 2)
        self.assertFalse(any("missing files" in s for s in manifest["limitations"]))
        from evaluation.bench.generate_bronze_scenarios import provenance_ok

        self.assertTrue(provenance_ok(manifest, registry))
        self.assertFalse(provenance_ok(dict(manifest, provenance_sha256="x"), registry))

    def test_plain_tar_profile_converts(self):
        import tarfile as tf

        tar = self.tmp / "snap.tar"
        with tf.open(tar, "w") as out:
            out.add(self.table, arcname="trades_raw")
        index, prov, registry, _ = self._profile(tar=tar, name="tar-profile")
        profile = self.cv.load_profile(prov, registry)
        self.assertEqual((profile["kind"], profile["tar_mode"]), ("archive", "r|"))
        _target, manifest = self._convert(tar, index, profile)
        self.assertEqual(manifest["archive_sha256"], self.cv.file_hash(tar))

    def test_unregistered_or_modified_provenance_rejected_and_legacy_untouched(self):
        _index, prov, registry, _ = self._profile(name="p")
        prov.write_text(prov.read_text(encoding="utf-8") + " ", encoding="utf-8")
        with self.assertRaises(ValueError):
            self.cv.load_profile(prov, registry)
        self.assertEqual(self.cv.legacy_profile()["archive_sha256"], self.cv.ARCHIVE_SHA256)
        self.assertEqual(self.cv.ARCHIVE_SHA256, "918ef36a46eab182fd7f9b98912ccddacef36cad594e43c79506950da221c3a8")



class RealPilotTest(unittest.TestCase):
    """tools/e2e/real_pilot.py: gói giả dựng từ fixture raw (không đụng dữ liệu thật)."""

    def _pack(self, tmp: Path, tamper: bool = False) -> Path:
        import gzip as gz

        from evaluation.bench.bronze_convert import file_hash

        pack = tmp / "pack"
        pack.mkdir()
        entries = {}
        for source in ("binance", "coinbase"):
            lines = (ROOT / "tests" / "fixtures" / "raw" / source / "sample.jsonl").read_text(encoding="utf-8")
            path = pack / f"{source}.jsonl.gz"
            with gz.open(path, "wt", encoding="utf-8") as fh:
                fh.write(lines)
            entries[source] = {"file": path.name, "sha256": "0" * 64 if tamper else file_hash(path)}
        (pack / "manifest.json").write_text(json.dumps({"classification": "bronze_reconstructed_capture",
                                                        "sources": entries, "dataset_profile": "t"}), encoding="utf-8")
        return pack

    def test_verify_computes_independent_expectations(self):
        import tempfile

        from tools.e2e import real_pilot

        with tempfile.TemporaryDirectory() as td:
            res = real_pilot.verify(self._pack(Path(td)))
        self.assertEqual(res["records"], 62)
        self.assertEqual(res["contract_invalid"], 0)
        self.assertEqual(res["expected"]["bronze"], 62)
        self.assertGreater(res["expected"]["gold_ohlcv_rows"], 0)

    def test_verify_rejects_checksum_mismatch_and_replay_needs_confirmation(self):
        import tempfile

        from tools.e2e import real_pilot

        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                real_pilot.verify(self._pack(Path(td), tamper=True))
            with self.assertRaises(PermissionError):
                real_pilot.replay(Path(td), confirm=False, run_dir=Path(td))

    def test_bounded_pack_matches_golden_and_replayer_order(self):
        import tempfile

        from tools.e2e import real_pilot

        with tempfile.TemporaryDirectory() as td:
            folder = Path(td)
            pack = self._pack(folder)
            records = list(real_pilot.iter_pack(pack))
            self.assertEqual(real_pilot.load_pack(pack)[1], records)
            ref = synthetic.expected_layers(records, GATE)
            got = real_pilot.verify(pack)["expected"]
            self.assertEqual(got, {k: ref[k] for k in got})
            with real_pilot.ordered_pack(pack, folder) as ordered:
                self.assertEqual(list(ordered), sorted(records, key=lambda r: (r["event_time"], int(r["sequence"]))))
            self.assertEqual(list(folder.iterdir()), [pack])

    def test_reconcile_waits_for_trade_count_and_spread(self):
        import tempfile

        from tools.e2e.real_pilot import reconcile

        with tempfile.TemporaryDirectory() as td, mock.patch("tools.e2e.run_e2e.Env") as env, \
                mock.patch("tools.e2e.run_e2e.time.sleep"):
            folder = Path(td)
            data = {"expected": {"bronze": 3, "silver": 3, "gold_ohlcv_rows": 2, "gold_spread_rows": 1, "dlq": 0},
                    "event_time_range": ["2026-12-05T11:00:01Z", "2026-12-05T11:00:10Z"]}
            state = {"returncode": 0, "before": {"synth.dlq": {"0": 5}, "synth.binance.trade": {"0": 1}},
                     "after": {"synth.dlq": {"0": 5}, "synth.binance.trade": {"0": 4}}}
            (folder / "verify.json").write_text(json.dumps(data))
            (folder / "replay-state.json").write_text(json.dumps(state))
            env.return_value.q1.side_effect = [3, 3, 0, 1]
            env.return_value.q.side_effect = [[{"bars": 2, "trades": 2}], [{"bars": 2, "trades": 3}]]
            self.assertEqual(reconcile(folder, 5)["status"], "PASS")
            self.assertEqual(env.return_value.q.call_count, 2)
            self.assertEqual(env.return_value.q1.call_count, 4)

    def test_pilot_replay_requires_unchanged_baseline(self):
        from tools.e2e import real_pilot

        env = mock.Mock(run_dir=ROOT)
        base = {"status": "PASS", "watermarks": {"synth.dlq": {"0": 3}}, "manifest_sha256": "one"}
        current = dict(base, watermarks={"synth.dlq": {0: 3}})
        with mock.patch("tools.e2e.real_audit.read_json", return_value=base), \
                mock.patch("tools.e2e.real_audit.validate_pack"), \
                mock.patch("tools.e2e.real_audit.baseline", return_value=current):
            self.assertEqual(real_pilot.check_baseline(ROOT, env), current["watermarks"])
            for change in ({"status": "FAIL"}, {"manifest_sha256": "two"}, {"watermarks": {}}):
                with mock.patch("tools.e2e.real_audit.baseline", return_value={**current, **change}):
                    with self.assertRaises(PermissionError):
                        real_pilot.check_baseline(ROOT, env)

    def test_symbol_std(self):
        from tools.e2e.real_pilot import _std

        self.assertEqual([_std("BTCUSDT"), _std("BTC-USD"), _std("ETHUSDC")], ["BTC/USD", "BTC/USD", "ETH/USD"])


if __name__ == "__main__":
    unittest.main()
