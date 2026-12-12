"""Validate saved benchmark results; historical reports lack new provenance."""

from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path


def audit(report: dict, require_provenance: bool = True) -> list[str]:
    errors: list[str] = []
    rows = report.get("results")
    if not isinstance(rows, list) or not rows:
        return ["results must be a non-empty list"]
    ids = [r.get("scenario_id") for r in rows]
    if any(not isinstance(sid, str) or not sid for sid in ids):
        errors.append("missing scenario_id")
    if len(set(ids)) != len(ids):
        errors.append("duplicate scenario_id")
    for row in rows:
        sid = row.get("scenario_id", "unknown")
        if row.get("split") not in ("tuning", "eval") or not isinstance(row.get("is_incident"), bool):
            errors.append(f"invalid split or incident label: {sid}")
        if not isinstance(row.get("detected"), bool):
            errors.append(f"invalid detected flag: {sid}")
        if row.get("is_incident") and (not isinstance(row.get("affected_records"), int)
                                       or row["affected_records"] <= 0):
            errors.append(f"incident without affected records: {sid}")
        if row.get("is_incident") is False and row.get("detected"):
            errors.append(f"control marked detected: {sid}")
    for split, summary in report.get("splits", {}).items():
        subset = [r for r in rows if r.get("split") == split]
        incidents = [r for r in subset if r.get("is_incident") is True]
        actual = {"scenarios": len(subset), "incidents": len(incidents),
                  "controls": len(subset) - len(incidents),
                  "detected": sum(r.get("detected") is True for r in incidents)}
        for key, value in actual.items():
            if summary.get(key) != value:
                errors.append(f"{split}: inconsistent {key}")
        recall = round(actual["detected"] / len(incidents), 4) if incidents else None
        if summary.get("recall") != recall:
            errors.append(f"{split}: inconsistent recall")
        if "scenario_confusion" in summary:
            controls = [r for r in subset if r.get("is_incident") is False]
            tp = actual["detected"]
            fn = len(incidents) - tp
            fp = sum(bool(r.get("false_alert_minutes")) for r in controls)
            tn = len(controls) - fp
            if summary["scenario_confusion"] != {"tp": tp, "fp": fp, "fn": fn, "tn": tn}:
                errors.append(f"{split}: inconsistent scenario confusion")
            for key, value in {
                "scenario_precision": tp / (tp + fp) if tp + fp else None,
                "scenario_recall": tp / (tp + fn) if tp + fn else None,
                "scenario_f1": 2 * tp / (2 * tp + fp + fn) if 2 * tp + fp + fn else None,
            }.items():
                if summary.get(key) != (round(value, 4) if value is not None else None):
                    errors.append(f"{split}: inconsistent {key}")
    present_splits = set(Counter(r.get("split") for r in rows))
    if present_splits != set(report.get("splits", {})):
        errors.append("split summaries do not match results")
    if require_provenance:
        provenance = report.get("provenance") or {}
        for field in ("revision", "working_tree_dirty", "run_at_utc", "python", "runner",
                      "cache_version", "config_sha256", "manifest_sha256_by_day", "scenario_days"):
            if provenance.get(field) is None or provenance.get(field) in ("", {}, []):
                errors.append(f"missing provenance: {field}")
        if provenance.get("profile") == "bronze_two_sources":
            if provenance.get("data_classification") != "bronze_reconstructed_capture":
                errors.append("bronze profile missing reconstructed capture classification")
            if not provenance.get("git_diff_sha256"):
                errors.append("bronze profile missing uncommitted diff hash")
        if set(provenance.get("scenario_days", [])) - set(provenance.get("manifest_sha256_by_day", {})):
            errors.append("scenario day is missing manifest provenance")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument("--legacy", action="store_true", help="allow historical reports without provenance")
    args = parser.parse_args()
    report = json.loads(args.artifact.read_text(encoding="utf-8"))
    errors = audit(report, require_provenance=not args.legacy)
    print(json.dumps({"valid": not errors, "errors": errors}, ensure_ascii=False, indent=2))
    return int(bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
