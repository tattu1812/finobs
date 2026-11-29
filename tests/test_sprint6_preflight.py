"""Read-only preflight must distinguish valid scenarios from available capture data."""

import json
import gzip
import hashlib
import tempfile
import unittest
from pathlib import Path

import yaml

from evaluation.bench import preflight_s6


class PreflightTest(unittest.TestCase):
    def test_committed_inventory_without_local_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = preflight_s6.check(preflight_s6.gen.OUT_DIR, preflight_s6.gen.SPLIT_PATH, Path(tmp))
        self.assertTrue(result["scenario_contract_ok"], result["errors"])
        self.assertEqual(result["scenario_count"], 132)
        self.assertEqual(result["incident_count"], 110)
        self.assertEqual(result["control_count"], 22)
        self.assertEqual(result["fault_type_count"], 11)
        self.assertFalse(result["inputs_present"])
        self.assertEqual(result["required_days"], ["2026-11-25", "2026-11-26"])

    def test_rejects_overlap_and_unassigned_ids(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            split = yaml.safe_load(preflight_s6.gen.SPLIT_PATH.read_text(encoding="utf-8"))
            split["eval"].append(split["tuning"][0])
            path = root / "split.yaml"
            path.write_text(yaml.safe_dump(split), encoding="utf-8")
            result = preflight_s6.check(preflight_s6.gen.OUT_DIR, path, root)
            self.assertFalse(result["scenario_contract_ok"])
            self.assertTrue(any("overlap" in e for e in result["errors"]))

    def test_accepts_present_capture_files_without_modifying_them(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for day in ("2026-11-25", "2026-11-26"):
                folder = root / day
                folder.mkdir()
                for source in preflight_s6.gen.SOURCES:
                    with gzip.open(folder / f"{source}.jsonl.gz", "wt", encoding="utf-8") as stream:
                        stream.write("{}\n")
                (folder / "manifest.json").write_text(json.dumps({"sources": {
                    source: {"file": f"{source}.jsonl.gz", "sha256": hashlib.sha256(
                        (folder / f"{source}.jsonl.gz").read_bytes()).hexdigest()}
                    for source in preflight_s6.gen.SOURCES
                }}), encoding="utf-8")
            result = preflight_s6.check(preflight_s6.gen.OUT_DIR, preflight_s6.gen.SPLIT_PATH, root,
                                        verify_sha256=True)
            self.assertTrue(result["inputs_present"], result)
            self.assertEqual(result["sha256_verified_files"], 6)
            self.assertFalse(list(root.rglob("_index")))
            with (root / "2026-11-25" / "binance.jsonl.gz").open("ab") as stream:
                stream.write(b"tampered")
            bad = preflight_s6.check(preflight_s6.gen.OUT_DIR, preflight_s6.gen.SPLIT_PATH, root,
                                     verify_sha256=True)
            self.assertFalse(bad["inputs_present"])
            self.assertTrue(any("SHA-256 mismatch" in e for e in bad["errors"]))


if __name__ == "__main__":
    unittest.main()
