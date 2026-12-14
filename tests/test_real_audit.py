"""Kiểm logic đối soát pilot với gói tạm và bản ghi giả, không đọc snapshot hay gọi dịch vụ."""

import gzip
import json
import sys
import tempfile
import unittest
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest import mock

from tools.e2e import real_audit as audit
from tools.e2e.synthetic import make_trade

T = audit.START
TOPIC = "synth.binance.trade"


def record(source="binance", seq=1, price=100.01, side_buy=False):
    native = "BTCUSDT" if source == "binance" else "BTC-USD"
    return make_trade(source, native, "BTC", seq, T, T, price, 0.01, side_buy, 1)


def write_source(folder, source, events):
    path = folder / f"{source}.jsonl.gz"
    with gzip.open(path, "wt", encoding="utf-8") as stream:
        for event in events:
            stream.write(json.dumps(event) + "\n")
    return {"file": path.name, "sha256": audit.file_hash(path), "symbols": {events[0]["symbol_native"]: len(events)}}


class PilotBoundaryTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.pack = Path(temp.name) / "pack"
        self.pack.mkdir()
        self.env = mock.Mock(run_dir=Path(temp.name))
        self.env.watermarks.return_value = {topic: {0: 0, 1: 20, 2: 5} for topic in audit.TOPICS}
        name = "laptop-dir-20261212"
        profile = audit.read_json(audit.PROFILE_REGISTRY)["profiles"][name]
        sources = {s: write_source(self.pack, s, [record(s)]) for s in ("coinbase", "binance")}
        ids = {"dataset_profile": name, "snapshot_id": profile["snapshot_id"]}
        manifest = dict(ids, classification="bronze_reconstructed_capture", sources=sources, clock="ingest_time",
                        start=T.isoformat(), end_exclusive=audit.END.isoformat(),
                        provenance_sha256=profile["provenance_sha256"], index_sha256=profile["index_sha256"])
        (self.pack / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        self.verify = dict(ids, records=2, contract_invalid=0, by_symbol={"binance|BTCUSDT": 1, "coinbase|BTC-USD": 1},
                           event_time_range=[T.isoformat(), T.isoformat()])
        (self.env.run_dir / "verify.json").write_text(json.dumps(self.verify), encoding="utf-8")

    def test_verify_scope_checksum_and_unlisted_files(self):
        audit.validate_pack(self.pack, self.verify)
        for patch in ({"contract_invalid": 1}, {"records": 3}, {"snapshot_id": "other"}, {"by_symbol": {}}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                audit.validate_pack(self.pack, dict(self.verify, **patch))
        extra = self.pack / "other.jsonl"
        extra.touch()
        with self.assertRaises(ValueError):
            audit.validate_pack(self.pack, self.verify)
        extra.unlink()
        (self.pack / "coinbase.jsonl.gz").write_bytes(b"changed")
        with self.assertRaises(ValueError):
            audit.validate_pack(self.pack, self.verify)

    def test_storage_requires_success_and_full_watermarks(self):
        from tools.e2e.pilot_storage import checked_watermarks

        marks = json.loads(json.dumps(self.env.watermarks.return_value))
        state = {"returncode": 0, "after": marks}
        self.assertEqual(checked_watermarks({"status": "PASS"}, state), marks)
        with self.assertRaises(ValueError):
            checked_watermarks({"status": "FAIL"}, state)
        for patch in ({"returncode": 1}, {"after": {}}, {"after": {**marks, TOPIC: {"0": 1}}}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                checked_watermarks({"status": "PASS"}, dict(state, **patch))

    @mock.patch.object(audit, "catalog")
    def test_replay_requires_matching_input_audit(self, catalog):
        from tools.e2e.real_pilot import check_baseline

        catalog.return_value = {name: {"valid": True} for name in audit.TABLES}
        self.env.q.return_value = [{"n": 0}]
        base = audit.baseline(self.env, self.pack, self.verify)
        (self.env.run_dir / "baseline.json").write_text(json.dumps(base), encoding="utf-8")
        with self.assertRaises(FileNotFoundError):
            check_baseline(self.pack, self.env)
        path = self.env.run_dir / "input.json"
        good = {"status": "PASS", "manifest_sha256": base["manifest_sha256"]}
        for patch in ({"status": "FAIL"}, {"manifest_sha256": "other"}):
            path.write_text(json.dumps(dict(good, **patch)), encoding="utf-8")
            with self.assertRaises(PermissionError):
                check_baseline(self.pack, self.env)
        path.write_text(json.dumps(good), encoding="utf-8")
        self.assertEqual(check_baseline(self.pack, self.env), self.env.watermarks.return_value)

    def test_event_window_covers_minutes_outside_ingest_bounds(self):
        self.assertEqual(audit.event_window(self.verify), (T, audit.END))
        self.verify["event_time_range"] = ["2026-12-05T10:59:59.999Z", "2026-12-05T12:00:00.000Z"]
        self.assertEqual(audit.event_window(self.verify), (T - timedelta(minutes=1), audit.END + timedelta(minutes=1)))

    @mock.patch.object(audit, "catalog")
    def test_baseline_requires_empty_tables_and_complete_topology(self, catalog):
        catalog.return_value = {name: {"valid": True} for name in audit.TABLES}

        def status():
            return audit.baseline(self.env, self.pack, self.verify)["status"]

        self.env.q.return_value = [{"n": 0}]
        self.assertEqual(status(), "PASS")
        self.env.q.side_effect = [[{"n": n}] for n in (0, 0, 0, 1)]
        self.assertEqual(status(), "FAIL")
        self.env.q.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            status()
        self.env.q.side_effect = None
        self.env.watermarks.return_value.pop("synth.dlq")
        self.assertEqual(status(), "FAIL")

    @mock.patch.object(audit, "catalog")
    def test_detect_change_between_baseline_and_replay_before_querying(self, catalog):
        self.env.q.return_value = [{"n": 0}]
        catalog.return_value = {k: {"valid": True} for k in audit.TABLES}
        base = audit.baseline(self.env, self.pack, self.verify)
        (self.env.run_dir / "baseline.json").write_text(json.dumps(base), encoding="utf-8")
        self.env.q.reset_mock()
        state = self.env.run_dir / "replay-state.json"
        state.write_text(json.dumps({"before": {}, "returncode": 0}), encoding="utf-8")
        with self.assertRaises(ValueError):
            audit.check(self.env, self.pack, self.verify)
        state.write_text(json.dumps({"before": base["watermarks"], "returncode": 0}), encoding="utf-8")
        for path in (self.pack / "manifest.json", self.env.run_dir / "verify.json"):
            original = path.read_bytes()
            path.write_bytes(original + b" ")
            with self.subTest(path=path.name), self.assertRaises(ValueError):
                audit.check(self.env, self.pack, self.verify)
            path.write_bytes(original)
        self.env.q.assert_not_called()


class PilotValueTest(unittest.TestCase):
    def test_source_mapping_and_invalid_envelope(self):
        self.assertEqual(audit.parse_trade(record(), "binance").side, "sell")
        cb = record("coinbase", side_buy=True)
        cb["transport"]["is_snapshot"] = True
        trade = audit.parse_trade(cb, "coinbase")
        self.assertEqual((trade.side, trade.snapshot, trade.trade_id, trade.price), ("buy", True, 1, Decimal("100.01")))
        for patch in ({"source": "binance"}, {"event_id": "wrong"}, {"sequence": 2},
                      {"symbol_canonical": "BTC-USDT"}, {"ingest_time": audit.END.isoformat()}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                audit.parse_trade(dict(cb, **patch), "coinbase")

    def test_dedup_keeps_earliest_ingest_then_first_offset_and_600_seconds(self):
        trade = audit.parse_trade(record(), "binance")
        rows = [trade._replace(ingest=T + timedelta(seconds=2)), trade, trade,
                trade._replace(trade_id=2, ingest=T + timedelta(seconds=600)),
                trade._replace(trade_id=3, ingest=T + timedelta(seconds=600, milliseconds=1))]
        self.assertEqual(audit.dedup(rows), ({1, 3}, 1))

    def test_tie_break_and_decimal_precision_of_candle(self):
        events = [record("coinbase", seq, price) for seq, price in ((3, 100040.01), (1, 100040.02), (2, 100041.00))]
        for event in events:
            event["payload"]["size"] = "0.00000001"
        with tempfile.TemporaryDirectory() as tmp:
            write_source(Path(tmp), "coinbase", events)
            rows = audit.trades_for(Path(tmp), "coinbase")
        bar = audit.candles(rows, {0, 1, 2})[T]
        self.assertEqual((bar["open"], bar["close"]), (Decimal("100040.02"), Decimal("100040.01")))
        self.assertEqual(bar["quote_volume"], Decimal("0.003001"))
        self.assertEqual(bar["vwap"], Decimal("100040.343333333333333333"))
        wrong = dict(bar, vwap="100040.343333333333333332")
        self.assertEqual(audit.compare(wrong, bar), ["vwap"])

    def test_gold_detects_wrong_values_even_when_counts_match(self):
        trade = audit.parse_trade(record(), "binance")
        bar = audit.candles([trade], {0})[T]
        actual = dict(bar, minute=T.isoformat(), updated_at=T.isoformat(), source="binance",
                      symbol_canonical="BTC-USDT", volume="0.01", close="100.02")
        env = mock.Mock()
        env.q.side_effect = [[actual], []]
        gold = {"binance": {T: bar}, "coinbase": {}}
        result = audit.gold_audit(env, (T, audit.END), gold)["ohlcv"]
        self.assertEqual((result["expected"], result["actual"], result["errors"]), (1, 1, {"close": 1}))
        self.assertEqual(result["max_abs_error"], {"close": Decimal("0.01")})
        self.assertEqual(result["mismatches"][0]["fields"], ["close"])

    def test_spread_only_for_common_minutes(self):
        bar = {"close": Decimal("101")}
        data = {"binance": {T: bar, T + timedelta(minutes=1): bar}, "coinbase": {T: {"close": Decimal("99")}}}
        result = audit.spreads(data)
        self.assertEqual(set(result), {T})
        self.assertEqual((result[T]["median_price"], result[T]["spread_bps"]), (Decimal("100"), 200.0))

    def test_schema_and_partition_follow_current_ids(self):
        fields = {"symbol_std": "string", "minute": "timestamptz", "n_sources": "int", "spread_bps": "double",
                  "updated_at": "timestamptz", **dict.fromkeys(
                      ("price_binance", "price_coinbase", "price_kraken", "median_price"), "decimal(38, 18)")}
        columns = [{"id": i, "name": name, "type": kind} for i, (name, kind) in enumerate(fields.items(), 1)]
        part = {"source-id": 2, "transform": "day"}
        meta = {"table-uuid": "test", "format-version": 2, "current-schema-id": 7, "default-spec-id": 9,
                "schemas": [{"schema-id": 0, "fields": []}, {"schema-id": 7, "fields": columns}],
                "partition-specs": [{"spec-id": 0, "fields": []}, {"spec-id": 9, "fields": [part]}]}
        self.assertTrue(audit.table_info(meta, "spread")["valid"])
        part["transform"] = "hour"
        self.assertFalse(audit.table_info(meta, "spread")["valid"])
        part["transform"] = "day"
        columns[-1]["type"] = "double"
        self.assertFalse(audit.table_info(meta, "spread")["valid"])


class KafkaAuditTest(unittest.TestCase):
    def test_single_partition_and_lag_from_first_missing_offset(self):
        before = {"0": 20, "1": 15, "2": 0}
        state = {"before": {TOPIC: before}, "after": {TOPIC: {**before, "0": 24}}}
        part = audit.partition_for(state, "binance", 4)
        self.assertEqual((part["start"], part["end"], part["partition"]), (20, 24, 0))
        self.assertEqual(audit.count_lag(part, {20, 22, 23}), 3)
        self.assertEqual(audit.count_lag(part, {20, 21, 22, 23}), 0)
        state["after"][TOPIC] = {"0": 23, "1": 16, "2": 0}
        with self.assertRaises(ValueError):
            audit.partition_for(state, "binance", 4)

    def test_same_event_different_offsets_preserved_in_bronze_rejected_in_silver(self):
        trade = audit.parse_trade(record(), "binance")
        part = {"topic": TOPIC, "partition": 1, "start": 10, "end": 12}
        row = dict(event_id="binance:BTCUSDT:1", source="binance", symbol="BTCUSDT", symbol_canonical="BTC-USDT",
                   event_ts=T.isoformat(), ingest_ts=T.isoformat())
        bronze = dict(row, digest=trade.digest, kafka_ts=T.isoformat(), bronze_ts=T.isoformat())
        silver = dict(row, symbol_std="BTC/USD", quote_asset="USDT", trade_id=1, price="100.01", qty="0.01",
                      side="sell", is_snapshot=False, silver_ts=T.isoformat())
        env = mock.Mock()
        env.q.side_effect = [[dict(layer, kafka_offset=k) for k in (10, 11)] for layer in (bronze, silver)]
        args = (env, "binance", part, [trade, trade])
        raw = audit.trade_audit(*args, "bronze", {0}, [T, T])
        self.assertEqual((raw["errors"], raw["duplicate_keys"], raw["duplicate_offsets"], part["lag"]), ({}, 1, 0, 0))
        refined = audit.trade_audit(*args, "silver", {0}, [T, T])
        self.assertEqual(refined["errors"], {"rejected_by_dedup_or_time": 1})
        self.assertEqual(refined["duplicate_keys"], 1)

    def test_readonly_kafka_scan_detects_wrong_key_payload_and_offset(self):
        kafka = mock.Mock()
        reader = kafka.Consumer.return_value
        msg = reader.poll.return_value
        msg.error.return_value = None
        msg.offset.return_value = 43
        msg.key.return_value = b"ETHUSDT"
        msg.value.return_value = json.dumps(record(seq=2)).encode()
        msg.timestamp.return_value = (1, int(T.timestamp() * 1000))
        part = {"topic": TOPIC, "partition": 1, "start": 42, "end": 43}
        with mock.patch.dict(sys.modules, {"confluent_kafka": kafka}):
            result, stamps = audit.kafka_scan("unused", part, [audit.parse_trade(record(), "binance")])
        self.assertEqual(stamps, [T])
        self.assertEqual(result["errors"], {"offset": 1, "key": 1, "payload": 1})
        config = kafka.Consumer.call_args.args[0]
        self.assertFalse(config["enable.auto.commit"])
        self.assertFalse(config["enable.auto.offset.store"])
        kafka.TopicPartition.assert_called_once_with(TOPIC, 1, 42)
        reader.commit.assert_not_called()
        reader.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
