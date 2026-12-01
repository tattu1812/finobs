"""Unit tests for the Sprint 7 BOCPD primitive."""

from __future__ import annotations

import random
import unittest

from observability.detectors.bocpd import BOCPD


class BocpdTest(unittest.TestCase):
    def test_stable_stream_does_not_emit_change(self):
        detector = BOCPD(min_samples=10, change_threshold=0.6, prior_scale=10.0)
        rng = random.Random(7)
        results = [detector.update(rng.gauss(0.0, 2.0)) for _ in range(100)]

        self.assertFalse(any(result["changed"] for result in results[10:]))
        self.assertLess(max(result["change_probability"] for result in results[10:]), 0.6)

    def test_step_change_resets_run_length(self):
        detector = BOCPD(min_samples=10, change_threshold=0.6, prior_scale=10.0)
        for _ in range(30):
            detector.update(0.0)

        result = detector.update(50.0)

        self.assertTrue(result["changed"])
        self.assertEqual(result["run_length"], 0)
        self.assertGreaterEqual(result["change_probability"], 0.6)

    def test_non_finite_observation_is_rejected(self):
        detector = BOCPD()
        with self.assertRaises(ValueError):
            detector.update(float("nan"))


if __name__ == "__main__":
    unittest.main()
