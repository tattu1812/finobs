"""Acceptance checks for denominators, exposure and train/eval separation."""
import unittest

from evaluation.bench.sprint8_fixture import by_fault, distribution_observations
from evaluation.bench.sprint8_results import detector_rate, load, rca_table, routing


class Sprint8Tests(unittest.TestCase):
    def test_capture_scores_include_misses_and_unavailable_methods(self):
        cases = load("rca_eval.json")["rows"]
        table = rca_table(cases, [])
        rows = {r["method"]: r for r in table if r["scope"] == "capture_preliminary"
                and r["subset"] == "all_incidents"}
        self.assertEqual(rows["heuristic"]["n"], 44)
        self.assertAlmostEqual(rows["heuristic"]["ac1"], 36/44, places=5)
        self.assertIsNone(rows["hybrid"]["avg5"])
        self.assertEqual(rows["llm"]["status"], "not_run")

    def test_tuning_selects_before_holdout(self):
        archive = load("bench_all.json")["results"]
        train = [r for r in archive if r["split"] == "tuning"]
        holdout = [r for r in archive if r["split"] == "eval"]
        def chosen(rows):
            return [r["suppressed"] for r in routing(train, rows) if r["selected"] and r["split"] == "eval"]
        self.assertEqual(chosen(holdout), chosen(train))
        self.assertEqual(detector_rate(holdout)[0]["scenario_hours"], 7.0)

    def test_p95_excludes_misses_from_latency_but_includes_them_in_recall(self):
        rows = [{"fault": "x", "arm": "a", "mttd_s": t} for t in (10, None, 20)]
        out, = by_fault(rows)
        self.assertEqual(out["p95_s"], 20)
        self.assertEqual(out["median_s"], 15)
        self.assertAlmostEqual(out["recall"], 2/3)

    def test_price_distribution_uses_own_previous_price(self):
        def price(source, t, v):
            return dict(ts=t, source=source, symbol="BTC", metric="close_price", value=v)
        h, w = distribution_observations([price("a", "01", 100), price("b", "01", 200)],
                                         [price("a", "02", 101), price("b", "02", 200)])
        self.assertEqual(len(h), 2)
        vals = {o["source"]: o["value"] for o in w if o["metric"] == "return_bps"}
        self.assertAlmostEqual(vals["a"], 100)
        self.assertEqual(vals["b"], 0)
