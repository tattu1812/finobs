"""Detector Sprint 6 (OB): C1 đối chứng chéo, luật ngưỡng, chiều z-score, dựng feature, suite."""

from __future__ import annotations

import copy
import random
import unittest
from datetime import datetime, timedelta, timezone

from observability.detectors.cross_source import CrossSourceDetector, base_asset
from observability.detectors.features import ContractChecker, records_to_observations
from observability.detectors.rules import RuleThresholdDetector
from observability.detectors.suite import load_config, run_suite
from observability.detectors.zscore_single import ZScoreSingleSourceDetector

T0 = datetime(2026, 11, 25, 15, 0, tzinfo=timezone.utc)
SYMBOLS = {"binance": "BTCUSDT", "coinbase": "BTC-USD", "kraken": "BTC/USD"}


def _ts(minute: int) -> str:
    return (T0 + timedelta(minutes=minute)).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _prices(n=90, seed=1, shock_at=None, shock_bps=0.0):
    """Giá đóng cửa 3 sàn cùng một random walk + nhiễu basis nhỏ; shock thị trường tác động cả 3."""
    rng = random.Random(seed)
    price, out = 58000.0, []
    basis = {"binance": 1.0003, "coinbase": 1.0, "kraken": 0.9998}
    for m in range(n):
        price *= 1 + rng.gauss(0, 0.0004)
        if shock_at is not None and m == shock_at:
            price *= 1 + shock_bps / 1e4
        for src, b in basis.items():
            out.append({"ts": _ts(m), "source": src, "symbol": SYMBOLS[src], "metric": "close_price",
                        "value": price * b * (1 + rng.gauss(0, 0.00005)), "asset": f"finobs:raw.{src}.trade"})
    return out


class CrossSourceTest(unittest.TestCase):
    def test_base_asset(self):
        for sym in ("BTCUSDT", "BTC-USD", "BTC/USD", "BTC-USDT"):
            self.assertEqual(base_asset(sym), "BTC")

    def test_scale_error_on_one_source_is_attributed_to_it(self):
        obs = _prices()
        for o in obs:  # binance x1000 trong 5 phút
            if o["source"] == "binance" and _ts(60) <= o["ts"] < _ts(65):
                o["value"] *= 1000
        alerts = CrossSourceDetector().detect(obs)
        self.assertTrue(alerts)
        self.assertEqual({a.source for a in alerts}, {"binance"})
        self.assertEqual({a.ts for a in alerts if "level" in a.evidence}, {_ts(m) for m in range(60, 65)})
        self.assertEqual(alerts[0].evidence["attribution"], "cross_sectional_median")

    def test_persistent_two_percent_drift(self):
        obs = _prices()
        for o in obs:
            if o["source"] == "coinbase" and o["ts"] >= _ts(70):
                o["value"] *= 1.02
        alerts = CrossSourceDetector().detect(obs)
        self.assertEqual({a.source for a in alerts}, {"coinbase"})
        self.assertGreaterEqual(len({a.ts for a in alerts}), 15)  # cả đoạn lệch, không chỉ điểm đầu

    def test_market_shock_moving_all_sources_is_not_alerted(self):
        alerts = CrossSourceDetector().detect(_prices(shock_at=60, shock_bps=300))
        self.assertEqual(alerts, [])

    def test_two_sources_ambiguous_attribution(self):
        obs = [o for o in _prices() if o["source"] != "kraken"]
        for o in obs:
            if o["source"] == "coinbase" and o["ts"] == _ts(60):
                o["value"] *= 1.05
        alerts = CrossSourceDetector().detect(obs)
        self.assertTrue(alerts)
        self.assertEqual(alerts[0].evidence["attribution"], "ambiguous_2_sources")
        self.assertEqual(alerts[0].source, "coinbase")
        # 2 sàn: bằng chứng không được khẳng định "data_incident" (trước đây ghi cứng).
        self.assertEqual(alerts[0].evidence["classification"], "ambiguous")
        self.assertIn("diagnostic_classification", alerts[0].evidence)

    def test_three_sources_alert_is_data_incident(self):
        obs = _prices()
        for o in obs:
            if o["source"] == "binance" and o["ts"] == _ts(60):
                o["value"] *= 1000
        alert = CrossSourceDetector().detect(obs)[0]
        self.assertEqual(alert.evidence["classification"], "data_incident")
        self.assertEqual(alert.evidence["attribution"], "cross_sectional_median")

    def test_single_source_never_alerts(self):
        obs = [o for o in _prices() if o["source"] == "binance"]
        for o in obs[50:]:
            o["value"] *= 1000
        self.assertEqual(CrossSourceDetector().detect(obs), [])


class RuleAndDirectionTest(unittest.TestCase):
    def test_rule_threshold(self):
        obs = [{"ts": _ts(m), "source": "binance", "symbol": "BTCUSDT", "metric": "contract_violation_count_1m",
                "value": 3.0 if m == 5 else 0.0} for m in range(10)]
        alerts = RuleThresholdDetector().detect(obs)
        self.assertEqual([a.ts for a in alerts], [_ts(5)])
        self.assertEqual(alerts[0].asset, "finobs:raw.binance.trade")
        with self.assertRaises(ValueError):
            RuleThresholdDetector([{"metric": "x", "op": "~", "threshold": 1}])

    def test_zscore_direction_down_ignores_bursts(self):
        base = [{"ts": _ts(m), "source": "coinbase", "symbol": "BTC-USD", "metric": "trade_count_1m",
                 "value": 100.0 + (m % 5)} for m in range(40)]
        burst = copy.deepcopy(base)
        burst[30]["value"] = 900.0
        drop = copy.deepcopy(base)
        drop[30]["value"] = 0.0
        det = ZScoreSingleSourceDetector(threshold=3.5, directions={"trade_count_1m": "down"})
        self.assertEqual(det.detect(burst), [])
        self.assertEqual([a.ts for a in det.detect(drop)], [_ts(30)])
        with self.assertRaises(ValueError):
            ZScoreSingleSourceDetector(directions={"x": "sideways"})


def _record(src: str, tid: int, at: datetime, price="58000.00000000", delay_ms=50) -> dict:
    sym = SYMBOLS[src]
    et = at - timedelta(milliseconds=delay_ms)
    iso = lambda d: d.strftime("%Y-%m-%dT%H:%M:%S.") + f"{d.microsecond // 1000:03d}Z"  # noqa: E731
    return {"event_id": f"{src}:{sym}:{tid}", "source": src, "symbol_native": sym, "sequence": tid,
            "event_time": iso(et), "ingest_time": iso(at), "payload": {"t": tid, "p": price}}


class FeatureBuilderTest(unittest.TestCase):
    def test_metrics_per_minute(self):
        recs = [_record("binance", 1000 + i, T0 + timedelta(seconds=i * 6)) for i in range(20)]  # 2 phút
        recs.append(copy.deepcopy(recs[3]))                                   # trùng
        recs.append(_record("binance", 1030, T0 + timedelta(seconds=130)))    # hở 1020..1029
        recs.append(_record("binance", 1005, T0 + timedelta(seconds=140)))    # đến muộn (ID cũ)
        recs[-1]["event_id"] = "binance:BTCUSDT:1005-late"
        obs = records_to_observations(recs, start=T0, end=T0 + timedelta(minutes=5))
        get = lambda metric, ts: next(o["value"] for o in obs if o["metric"] == metric and o["ts"] == ts)  # noqa: E731
        self.assertEqual(get("trade_count_1m", _ts(1)), 10)
        self.assertEqual(get("trade_count_1m", _ts(4)), 0)       # phút im lặng vẫn có observation
        self.assertEqual(get("trade_id_gap_missing_1m", _ts(3)), 10)
        self.assertEqual(get("trade_id_out_of_order_count_1m", _ts(3)), 1)
        self.assertEqual(sum(o["value"] for o in obs if o["metric"] == "trade_id_duplicate_count_1m"), 1)
        self.assertGreater(get("last_live_trade_age_seconds", _ts(5)), 100)
        self.assertAlmostEqual(get("ingest_delay_p95_ms", _ts(1)), 50, delta=1)
        self.assertTrue(all(o["ts"] > o["ts"][:17] for o in obs))  # ts là cuối phút
        self.assertEqual(min(o["ts"] for o in obs), _ts(1))

    def test_batches_newest_first_are_not_out_of_order_or_gaps(self):
        """Coinbase market_trades: mỗi lô 5 trade, ID giảm dần trong lô, đến cùng lúc (dữ liệu thật 25/11)."""
        recs = []
        for b in range(30):
            at = T0 + timedelta(seconds=4 * b)
            for k in range(5):
                recs.append(_record("coinbase", 1000 + 5 * b + (4 - k), at))
        obs = records_to_observations(recs, start=T0, end=T0 + timedelta(minutes=2))
        total = lambda m: sum(o["value"] for o in obs if o["metric"] == m)  # noqa: E731
        self.assertEqual(total("trade_id_out_of_order_count_1m"), 0)
        self.assertEqual(total("trade_id_gap_missing_1m"), 0)
        self.assertEqual(total("trade_count_1m"), 150)

    def test_truly_late_record_is_counted(self):
        recs = [_record("binance", 1000 + i, T0 + timedelta(seconds=i)) for i in range(30)]  # 1000..1029
        recs.append(_record("binance", 1035, T0 + timedelta(seconds=30)))   # 1030..1034 chưa tới
        recs.append(_record("binance", 1031, T0 + timedelta(seconds=40)))   # tới sau 1035 tận 10 s
        recs.append(_record("binance", 1032, T0 + timedelta(seconds=31)))   # sau 1 s: trong dung sai
        obs = records_to_observations(recs, start=T0, end=T0 + timedelta(minutes=1))
        total = lambda m: sum(o["value"] for o in obs if o["metric"] == m)  # noqa: E731
        self.assertEqual(total("trade_id_out_of_order_count_1m"), 1)
        self.assertEqual(total("trade_id_gap_missing_1m"), 3)  # 1030, 1033, 1034 (1031, 1032 đã lấp)

    def test_contract_checker_flags_schema_drift(self):
        checker = ContractChecker()
        good = {"schema_version": "1.0.0", "event_id": "binance:BTCUSDT:5", "source": "binance",
                "symbol_native": "BTCUSDT", "symbol_canonical": "BTC-USDT", "event_type": "trade",
                "event_time": "2026-11-25T15:00:00.000Z", "ingest_time": "2026-11-25T15:00:00.050Z",
                "sequence": 5, "transport": {"batch_size": 1, "raw_bytes": 150, "msg_seq": None},
                "payload": {"e": "trade", "E": 1795618800000, "s": "BTCUSDT", "t": 5, "p": "58000.00000000",
                            "q": "0.10000000", "T": 1795618800000, "m": True, "M": True}}
        self.assertTrue(checker.is_valid(good))
        bad = copy.deepcopy(good)
        bad["payload"]["price"] = bad["payload"].pop("p")
        self.assertFalse(checker.is_valid(bad))


class SuiteTest(unittest.TestCase):
    def test_suite_uses_repo_config_and_history_warmup(self):
        cfg = load_config()
        self.assertIn("cross_source_c1", cfg)
        history = _prices(n=60)
        window = [o for o in _prices(n=90) if o["ts"] >= _ts(60)]
        for o in window:
            if o["source"] == "kraken" and o["ts"] == _ts(75):
                o["value"] *= 1000
        alerts = run_suite(window, cfg, history=history)
        c1 = [a for a in alerts if a["detector"] == "cross_source_c1"]
        self.assertTrue(c1)
        self.assertTrue(all(a["detected_at"] >= _ts(60) for a in alerts))
        self.assertEqual({a["source"] for a in c1}, {"kraken"})

    def test_disabled_detectors_are_skipped(self):
        cfg = {"zscore_single": {"enabled": False}, "cross_source_c1": {"enabled": False}, "rules": []}
        self.assertEqual(run_suite(_prices(), cfg), [])


if __name__ == "__main__":
    unittest.main()
