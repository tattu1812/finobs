import unittest

from agent.react_agent import verify_evidence
from observability.rca.methods import diagnose, hit_at, ranking


class RankingTests(unittest.TestCase):
    def test_methods_find_single_source_shift(self):
        edges = {(node, "bronze") for node in ("a", "b", "c")}
        obs = [dict(ts=f"{i:02}", metric="price", symbol="BTCUSD", asset=node,
                    value=(i % 3) + 100 * (i >= 10 and node == "b"))
               for i in range(20) for node, _ in edges]
        for method, result in diagnose(obs, "10", edges, {"b": "10"}).items():
            self.assertEqual(result[0]["candidate_node"], "b", method)

    def test_ties_share_credit(self):
        result = ranking({"z": (2, []), "a": (2, [])})
        self.assertEqual(hit_at(result, "z", 1), 0.5)
        self.assertEqual(hit_at(result, "a", 2), 1)
        self.assertEqual(hit_at(result, "missing", 5), 0)

    def test_fake_provider_malformed_citation(self):
        for obj in [None, {"evidence": [1]}, {"evidence": [{"excerpt": None}]}]:
            verified, errors = verify_evidence([obj], {"x": "fixture"})
            self.assertFalse(verified)
            self.assertTrue(errors)

