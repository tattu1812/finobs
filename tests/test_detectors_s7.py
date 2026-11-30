"""Regression tests for C1 diagnostics added around the Sprint 6 detector."""

from __future__ import annotations

import unittest

from observability.detectors.cross_source import CrossSourceDetector
from observability.detectors.suite import run_suite
from tests.test_detectors_s6 import _prices, _ts


class C1DiagnosticsTest(unittest.TestCase):
    def test_common_market_move_is_classified_as_market_event(self):
        detector = CrossSourceDetector(
            bocpd_min_samples=10,
            market_return_threshold_bps=80.0,
            market_dispersion_threshold_bps=20.0,
        )

        self.assertEqual(detector.detect(_prices(shock_at=60, shock_bps=300)), [])
        diagnostic = next(item for item in detector.last_diagnostics if item["ts"] == _ts(60))
        self.assertEqual(diagnostic["classification"], "market_event")
        self.assertEqual(diagnostic["attribution"], "market")

    def test_single_source_drift_is_classified_as_data_incident(self):
        observations = _prices()
        for observation in observations:
            if observation["source"] == "coinbase" and observation["ts"] >= _ts(70):
                observation["value"] *= 1.02

        detector = CrossSourceDetector(bocpd_min_samples=10)
        detector.detect(observations)
        diagnostic = next(
            item for item in detector.last_diagnostics
            if item["ts"] >= _ts(70) and item["classification"] == "data_incident"
        )

        self.assertEqual(diagnostic["attribution"], "coinbase")
        self.assertGreaterEqual(diagnostic["sources"]["coinbase"]["trust_score"], 0.0)
        self.assertLessEqual(diagnostic["sources"]["coinbase"]["trust_score"], 1.0)

    def test_market_event_can_be_emitted_as_a_low_severity_alert(self):
        detector = CrossSourceDetector(
            bocpd_min_samples=10,
            emit_market_events=True,
            market_return_threshold_bps=80.0,
            market_dispersion_threshold_bps=20.0,
        )

        alerts = detector.detect(_prices(shock_at=60, shock_bps=300))

        market_alerts = [alert for alert in alerts if alert.source == "market"]
        self.assertTrue(market_alerts)
        self.assertEqual(market_alerts[0].severity, "low")
        self.assertEqual(market_alerts[0].evidence["classification"], "market_event")

    def test_suite_can_return_diagnostics_without_changing_alert_shape(self):
        diagnostics = []
        config = {
            "zscore_single": {"enabled": False},
            "historical_bounds": {"enabled": False},
            "cross_source_c1": {
                "enabled": True,
                "bocpd_min_samples": 10,
                "market_return_threshold_bps": 80.0,
                "market_dispersion_threshold_bps": 20.0,
            },
            "rules": [],
        }

        alerts = run_suite(_prices(shock_at=60, shock_bps=300), config, diagnostics=diagnostics)

        self.assertEqual(alerts, [])
        self.assertTrue(any(item["classification"] == "market_event" for item in diagnostics))


if __name__ == "__main__":
    unittest.main()
