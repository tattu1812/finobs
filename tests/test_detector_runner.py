"""detector-runner (OB-2, Sprint 6): đọc metric store, chạy suite, ghi bảng alerts idempotent."""

from __future__ import annotations

import json
import unittest
from datetime import datetime, timedelta, timezone

from observability.detectors import runner
from observability.detectors.suite import load_config

NOW = datetime(2026, 11, 25, 18, 0, tzinfo=timezone.utc)


class MemorySource:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def fetch(self, metrics, start, end):
        self.calls.append((tuple(metrics), start, end))
        out = []
        for name, dims, ts, value in self.rows:
            if name in metrics and start <= ts < end:
                obs = runner.row_to_observation(name, dims, ts, value)
                if obs:
                    out.append(obs)
        return out


class MemorySink:
    def __init__(self):
        self.ids: dict[str, dict] = {}

    def write(self, alerts):
        new = [a for a in alerts if a["alert_id"] not in self.ids]
        for a in new:
            self.ids[a["alert_id"]] = a
        return len(new)


def _rows():
    rows = []
    for m in range(180):
        ts = NOW - timedelta(minutes=180 - m)
        for src, sym in (("binance", "BTC"), ("coinbase", "BTC"), ("kraken", "BTC")):
            price = 58000.0 * (1 + 0.0001 * (m % 7))
            if src == "binance" and m >= 175:
                price *= 1000  # sai đơn vị 5 phút cuối
            rows.append(("close_price_1m", {"source": src, "symbol_std": sym}, ts, price))
        rows.append(("contract_violation_count_1m", {"source": "coinbase"}, ts, 4 if m == 178 else 0))
        rows.append(("unrelated_metric", {"source": "coinbase"}, ts, 1))
    return rows


class RunnerTest(unittest.TestCase):
    def test_row_mapping(self):
        obs = runner.row_to_observation("close_price_1m", {"source": "kraken", "symbol_std": "ETH"}, NOW, 3000)
        self.assertEqual((obs["metric"], obs["symbol"], obs["asset"]), ("close_price", "ETH", "finobs:raw.kraken.trade"))
        self.assertIsNone(runner.row_to_observation("unrelated_metric", {"source": "x"}, NOW, 1))
        self.assertIsNone(runner.row_to_observation("trade_count_1m", {}, NOW, 1))  # thiếu source

    def test_run_once_detects_and_is_idempotent(self):
        source, sink = MemorySource(_rows()), MemorySink()
        cfg = load_config()
        first = runner.run_once(source, sink, cfg, NOW)
        self.assertGreater(first["inserted"], 0)
        detectors = {a["detector"] for a in sink.ids.values()}
        self.assertIn("cross_source_c1", detectors)
        self.assertIn("rule_threshold", detectors)
        self.assertEqual({a["source"] for a in sink.ids.values() if a["detector"] == "cross_source_c1"}, {"binance"})
        # chu kỳ sau (cửa sổ chồng lấn) không ghi trùng
        again = runner.run_once(source, sink, cfg, NOW + timedelta(seconds=30))
        self.assertEqual(again["inserted"], 0)
        self.assertTrue(all(a["alert_id"].startswith("AL-") for a in sink.ids.values()))

    def test_only_reads_needed_metrics(self):
        source = MemorySource(_rows())
        runner.run_once(source, MemorySink(), load_config(), NOW)
        self.assertNotIn("unrelated_metric", source.calls[0][0])

    def test_publish_c1_diagnostics_keeps_latest_classification(self):
        class FakeChild:
            def __init__(self, values, labels):
                self.values = values
                self.labels_value = labels

            def set(self, value):
                self.values[self.labels_value] = value

        class FakeGauge:
            def __init__(self):
                self.values = {}

            def labels(self, **labels):
                key = tuple(sorted(labels.items()))
                return FakeChild(self.values, key)

        gauges = {name: FakeGauge() for name in ("trust", "robust_z", "change_probability", "classification")}
        stats = {
            "diagnostics": [
                {
                    "asset_std": "BTC",
                    "ts": "2026-11-25T18:00:00.000Z",
                    "classification": "market_event",
                    "sources": {
                        "binance": {"trust_score": 0.9, "robust_z": 0.2, "change_probability": 0.1},
                    },
                },
                {
                    "asset_std": "BTC",
                    "ts": "2026-11-25T18:01:00.000Z",
                    "classification": "normal",
                    "sources": {
                        "binance": {"trust_score": 0.95, "robust_z": 0.1, "change_probability": 0.05},
                    },
                },
            ],
        }

        runner._publish_c1_diagnostics(stats, gauges)

        self.assertEqual(gauges["classification"].values[("asset", "BTC"), ("classification", "normal")], 1)
        self.assertEqual(gauges["classification"].values[("asset", "BTC"), ("classification", "market_event")], 0)
        self.assertEqual(gauges["trust"].values[("asset", "BTC"), ("source", "binance")], 0.95)


class LogSummaryTest(unittest.TestCase):
    def test_log_line_is_small_and_has_no_diagnostic_list(self):
        stats = runner.run_once(MemorySource(_rows()), MemorySink(), load_config(), NOW)
        self.assertGreater(len(stats["diagnostics"]), 100)
        line = json.dumps(runner.log_summary(stats))
        self.assertLess(len(line), 1000)  # trước đây ~128 KB mỗi tài sản mỗi chu kỳ
        summary = runner.log_summary(stats)
        self.assertEqual(summary["diagnostics"], len(stats["diagnostics"]))
        self.assertIn("BTC", summary["c1_latest"])
        self.assertEqual(summary["inserted"], stats["inserted"])

    def test_detector_runner_logs_are_rotated(self):
        import yaml
        from pathlib import Path

        compose = yaml.safe_load((Path(runner.ROOT) / "infra" / "docker-compose.yml").read_text(encoding="utf-8"))
        opts = compose["services"]["detector-runner"]["logging"]["options"]
        self.assertIn("max-size", opts)
        self.assertIn("max-file", opts)


class FakeCursor:
    def __init__(self, log):
        self.log, self.rowcount = log, 1

    def execute(self, sql, params=None):
        self.log.append((" ".join(sql.split()), params))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeConnection:
    def __init__(self, log):
        self.log = log

    def cursor(self):
        return FakeCursor(self.log)

    def commit(self):
        self.log.append(("COMMIT", None))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class PostgresSinkTest(unittest.TestCase):
    def test_insert_uses_on_conflict_and_extracts_observed_baseline(self):
        log = []
        sink = runner.PostgresAlertSink(connect=lambda: FakeConnection(log))
        alert = {"alert_id": "AL-1", "detector": "zscore_single", "metric": "trade_count_1m", "source": "binance",
                 "symbol": "BTCUSDT", "asset": "finobs:raw.binance.trade", "ts": "2026-11-25T18:00:00.000Z",
                 "detected_at": "2026-11-25T18:00:00.000Z", "severity": "high", "score": 7.5,
                 "evidence": {"value": 0.0, "center": 120.0}}
        self.assertEqual(sink.write([alert]), 1)
        sql, params = log[0]
        self.assertIn("ON CONFLICT ON CONSTRAINT unique_alert_id DO NOTHING", sql)
        self.assertEqual(params[10:12], (0.0, 120.0))
        self.assertEqual(json.loads(params[12]), alert["evidence"])
        self.assertEqual(log[-1][0], "COMMIT")
        self.assertEqual(sink.write([]), 0)


if __name__ == "__main__":
    unittest.main()
