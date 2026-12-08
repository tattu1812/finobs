import unittest

from fastapi.testclient import TestClient
from api.main import app


class ApiTests(unittest.TestCase):
    def test_demo_end_to_end(self):
        with TestClient(app) as client:
            self.assertEqual(client.get("/health").json()["mode"], "synthetic_replay")
            incidents = client.get("/incidents").json()
            row = client.get("/incidents/" + incidents[0]["id"], params={"k": 1}).json()
            self.assertEqual(row["candidates"][0]["candidate_node"], "finobs:raw.coinbase.trade")
            self.assertTrue(row["alert_evidence"])
            self.assertEqual(len(client.get("/sources/trust").json()), 3)
            self.assertTrue(client.get("/slo").json())
            self.assertEqual(client.get("/incidents/unknown").status_code, 404)
            self.assertEqual(client.post("/incidents").status_code, 405)

