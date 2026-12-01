"""Tests for benchmark artifact integrity and RCA metric naming."""

import copy
import json
import tempfile
import unittest
from pathlib import Path

from evaluation.bench import audit_artifact, run_rca_eval, run_sprint6_eval
from evaluation.bench.generate_scenarios import ROOT


class ArtifactAuditTest(unittest.TestCase):
    def test_historical_report_is_consistent_but_has_no_provenance(self):
        report = json.loads((ROOT / "reports/sprint6/bench_all.json").read_text(encoding="utf-8"))
        self.assertEqual(audit_artifact.audit(report, require_provenance=False), [])
        self.assertTrue(any("provenance" in x for x in audit_artifact.audit(report)))

    def test_duplicate_and_wrong_denominator_are_detected(self):
        report = json.loads((ROOT / "reports/sprint6/bench_all.json").read_text(encoding="utf-8"))
        report["results"].append(copy.deepcopy(report["results"][0]))
        errors = audit_artifact.audit(report, require_provenance=False)
        self.assertIn("duplicate scenario_id", errors)
        self.assertTrue(any("inconsistent" in error for error in errors))

    def test_missing_affected_records_is_rejected(self):
        report = json.loads((ROOT / "reports/sprint6/bench_all.json").read_text(encoding="utf-8"))
        report["results"][0]["affected_records"] = 0
        self.assertTrue(any("without affected" in e for e in audit_artifact.audit(report, False)))

    def test_rca_runtime_is_not_incident_to_diagnosis(self):
        rows = [{"detected": True, "heuristic": {"candidates": ["x"], "ac1": True,
                 "ac3": True, "elapsed_s": 0.25}}, {"detected": False}]
        result = run_rca_eval.summarize(rows, False, 0)
        self.assertEqual(result["heuristic"]["algorithm_runtime_median_s"], 0.25)
        self.assertIsNone(result["heuristic"]["mttdiag_median_s"])
        self.assertEqual(result["heuristic"]["ac1_end_to_end"], 0.5)
        self.assertIn("oracle", result["evaluation_scope"])

    def test_new_provenance_hashes_manifest_and_does_not_claim_coverage(self):
        with tempfile.TemporaryDirectory() as tmp:
            day = Path(tmp) / "2026-11-25"
            day.mkdir()
            (day / "manifest.json").write_text('{"sources": {}}', encoding="utf-8")
            meta = run_sprint6_eval.build_provenance(Path(tmp), {"frozen": True}, [])
            self.assertEqual(len(meta["manifest_sha256_by_day"]["2026-11-25"]), 64)
            self.assertEqual(len(meta["config_sha256"]), 64)
            self.assertFalse(meta["coverage_verified"])
            self.assertFalse(meta["capture_sha256_verified"])

    def test_scenario_confusion_mismatch_is_rejected(self):
        report = json.loads((ROOT / "reports/sprint6/bench_all.json").read_text(encoding="utf-8"))
        report["splits"]["eval"]["scenario_confusion"] = {"tp": 999, "fp": 0, "fn": 0, "tn": 0}
        errors = audit_artifact.audit(report, require_provenance=False)
        self.assertTrue(any("inconsistent scenario confusion" in error for error in errors))

    def test_cached_incident_with_no_effect_is_not_scored(self):
        with self.assertRaisesRegex(ValueError, "zero records"):
            run_sprint6_eval.evaluate({"id": "S_NOOP", "is_incident": True, "affected_records": 0}, {})
