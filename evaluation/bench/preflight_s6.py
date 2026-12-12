"""Read-only readiness check for the Sprint 6 benchmark.

Checks the scenario inventory and the *presence* of required captured-day files.
It never indexes capture files, starts services, or changes the repository.

    python -m evaluation.bench.preflight_s6
    python -m evaluation.bench.preflight_s6 --data /path/to/real --json
"""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

import yaml

from evaluation.bench import generate_scenarios as gen  # noqa: F401
from evaluation.bench.profiles import PROFILES, get_profile
from evaluation.scenarios.validate import check_file, load_validators


def check(scenario_dir: Path, split_path: Path, data_root: Path, verify_sha256: bool = False,
          verify_coverage: bool = False, min_records: int | None = None,
          max_missing_minutes: int | None = None, progress: bool = False,
          profile_name: str = "legacy_three_sources") -> dict:
    profile = get_profile(profile_name)
    errors: list[str] = []
    warnings: list[str] = []
    docs: dict[str, dict] = {}
    validators = load_validators()
    for path in sorted(scenario_dir.glob("S*.yaml")):
        try:
            errors.extend(f"{path.name}: {message}" for message in check_file(path, validators))
            doc = yaml.safe_load(path.read_text(encoding="utf-8"))
            sid = doc["id"]
            if sid in docs:
                errors.append(f"duplicate scenario id: {sid}")
            if path.stem != sid:
                errors.append(f"filename/id mismatch: {path.name} != {sid}")
            docs[sid] = doc
        except (OSError, ValueError, KeyError, yaml.YAMLError, TypeError) as exc:
            errors.append(f"invalid scenario {path.name}: {exc}")

    try:
        splits = yaml.safe_load(split_path.read_text(encoding="utf-8"))
        tuning, evaluation = splits["tuning"], splits["eval"]
        for name, ids in (("tuning", tuning), ("eval", evaluation)):
            if len(ids) != len(set(ids)):
                errors.append(f"duplicate ids in {name} split")
        overlap = set(tuning) & set(evaluation)
        if overlap:
            errors.append(f"tuning/eval overlap: {sorted(overlap)}")
        assigned = set(tuning) | set(evaluation)
        if assigned != set(docs):
            errors.append(f"split mismatch: missing={sorted(set(docs) - assigned)}, unknown={sorted(assigned - set(docs))}")
        if tuning and evaluation and assigned == set(docs):
            tune_end = max(docs[s]["input"]["window"]["end"] for s in tuning)
            eval_start = min(docs[s]["input"]["window"]["start"] for s in evaluation)
            if profile.name == "bronze_two_sources":
                eval_start = min((datetime.fromisoformat(docs[s]["input"]["window"]["start"].replace("Z", "+00:00"))
                                  - timedelta(minutes=45)).isoformat() for s in evaluation)
                tune_end = max(datetime.fromisoformat(docs[s]["input"]["window"]["end"].replace("Z", "+00:00")).isoformat()
                               for s in tuning)
            if tune_end > eval_start:
                errors.append(f"time leakage including warm-up: tuning ends {tune_end} after eval starts {eval_start}")
    except (OSError, ValueError, KeyError, yaml.YAMLError, TypeError) as exc:
        errors.append(f"invalid split file: {exc}")
        tuning, evaluation = [], []

    incidents = [d for d in docs.values() if d.get("ground_truth", {}).get("is_incident")]
    controls = len(docs) - len(incidents)
    faults = Counter(d.get("fault_type", "unknown") for d in incidents)
    if len(docs) < 100:
        errors.append(f"at least 100 scenarios required; found {len(docs)}")
    if len(faults) < 8:
        errors.append(f"at least 8 incident fault types required; found {len(faults)}")
    if not controls:
        errors.append("no control scenarios")

    required: dict[str, set[str]] = {}
    for doc in docs.values():
        try:
            day = Path(doc["input"]["dataset"]).name
            if not (len(day) == 10 and day[4] == "-" and day[7] == "-"):
                errors.append(f"invalid dataset day in {doc['id']}: {day}")
                continue
            if doc["input"]["sources"][0] not in profile.sources:
                errors.append(f"target source outside profile: {doc['id']}")
            required.setdefault(day, set()).update(profile.sources)
        except (KeyError, TypeError) as exc:
            errors.append(f"missing dataset in scenario {doc.get('id')}: {exc}")

    scenario_errors = list(errors)
    missing_data: list[str] = []
    manifest_metadata: dict[str, dict] = {}
    data_issues: list[dict] = []
    verified_files = 0
    unverified_files = 0
    sha_status: dict[tuple[str, str], str] = {}
    for day, sources in sorted(required.items()):
        day_dir = data_root / day
        manifest_path = day_dir / "manifest.json"
        if not manifest_path.is_file():
            missing_data.append(str(manifest_path))
            continue
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest_digest = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
            if profile.name == "bronze_two_sources":
                if manifest.get("classification") != "bronze_reconstructed_capture":
                    errors.append(f"invalid capture classification for {day}")
                for doc in docs.values():
                    if Path(doc["input"]["dataset"]).name == day and (
                            f"manifest_sha256_{manifest_digest}" not in doc.get("tags", [])):
                        errors.append(f"manifest provenance mismatch for {doc['id']}")
            manifest_metadata[day] = {"clock": manifest.get("clock"), "sources": {
                source: {key: entry.get(key) for key in ("symbols", "first_event", "last_event", "gaps", "minutes_covered", "truncated_files")}
                for source, entry in manifest.get("sources", {}).items() if isinstance(entry, dict)}}
            for doc in docs.values():
                if Path(doc["input"]["dataset"]).name != day:
                    continue
                source = doc["input"]["sources"][0]
                symbols = manifest.get("sources", {}).get(source, {}).get("symbols")
                for symbol in doc["input"].get("symbols", []):
                    if isinstance(symbols, dict) and symbol not in symbols:
                        data_issues.append({"scenario_id": doc["id"], "kind": "symbol_missing", "source": source, "symbol": symbol})
            for source in sorted(sources):
                entry = manifest.get("sources", {}).get(source, {})
                filename = entry.get("file", f"{source}.jsonl.gz")
                # Don't allow a crafted manifest to escape the day folder.
                if Path(filename).name != filename:
                    errors.append(f"unsafe manifest file name for {day}/{source}: {filename}")
                elif not (day_dir / filename).is_file() or (day_dir / filename).stat().st_size == 0:
                    missing_data.append(str(day_dir / filename))
                elif verify_sha256:
                    sha_status[(day, source)] = "NOT_VERIFIED"
                    expected = entry.get("sha256")
                    if not isinstance(expected, str) or len(expected) != 64:
                        unverified_files += 1
                        errors.append(f"missing SHA-256 for {day}/{source}")
                    else:
                        digest = hashlib.sha256()
                        with (day_dir / filename).open("rb") as stream:
                            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                                digest.update(chunk)
                        if digest.hexdigest() != expected:
                            sha_status[(day, source)] = "FAIL"
                            errors.append(f"SHA-256 mismatch for {day}/{source}")
                        else:
                            sha_status[(day, source)] = "PASS"
                            verified_files += 1
                else:
                    unverified_files += 1
        except PermissionError as exc:
            data_issues.append({"kind": "permission_denied", "day": day, "detail": str(exc)})
        except (OSError, ValueError, TypeError, AttributeError) as exc:
            errors.append(f"invalid manifest {manifest_path}: {exc}")

    if missing_data:
        warnings.append("captured-day files are missing; end-to-end benchmark cannot run here")
    result = {
        # This is only input presence, NOT validation of record coverage or an E2E pass.
        "profile": profile.name, "required_sources": list(profile.sources),
        "inputs_present": not errors and not missing_data and not data_issues,
        "scenario_contract_ok": not scenario_errors,
        "scenario_count": len(docs),
        "incident_count": len(incidents),
        "control_count": controls,
        "fault_type_count": len(faults),
        "split_counts": {"tuning": len(tuning), "eval": len(evaluation)},
        "required_days": sorted(required),
        "sha256_checked": verify_sha256,
        "sha256_verified_files": verified_files,
        "sha256_unverified_files": unverified_files,
        "missing_data": missing_data,
        "data_issues": data_issues,
        "manifest_metadata": manifest_metadata,
        "coverage_status": "NOT_VERIFIED",  # symbol presence and day bounds cannot prove per-window coverage
        "capture_sha256_status": ("FAIL" if any("SHA-256 mismatch" in e for e in errors) else
                                  "PASS" if verify_sha256 and verified_files and not errors and not missing_data
                                  and not data_issues
                                  else "NOT_VERIFIED"),
        "errors": errors,
        "warnings": warnings,
    }
    if verify_coverage:
        from evaluation.bench.coverage_s6 import scan

        # An explicitly selected policy always requires at least one record in
        # history, window and target injection, even if only a gap limit is set.
        if min_records is None and max_missing_minutes is not None:
            min_records = 1
        result["coverage"] = scan(list(docs.values()), {"tuning": tuning, "eval": evaluation}, data_root,
                                  min_records, max_missing_minutes, progress,
                                  sha_status if verify_sha256 else None, sources=profile.sources)
        summary = result["coverage"]["summary"]
        result["coverage_status"] = ("FAIL" if summary["fail"] else
                                     "NOT_VERIFIED" if summary["not_verified"] or not summary["total"]
                                     else "PASS")
        if verify_sha256 and result["capture_sha256_status"] != "PASS":
            result["warnings"].append("checksum verification incomplete or failed; coverage is not trusted")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=PROFILES, default="legacy_three_sources")
    parser.add_argument("--scenarios", type=Path, default=None)
    parser.add_argument("--split-file", type=Path, default=None)
    parser.add_argument("--data", type=Path, default=None)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--verify-sha256", action="store_true", help="stream and verify every capture checksum")
    parser.add_argument("--verify-coverage", action="store_true", help="stream capture data, read-only")
    parser.add_argument("--min-records", type=int, help="opt-in minimum per pair for history, window and injection")
    parser.add_argument("--max-missing-minutes", type=int, help="opt-in maximum per pair across history and window")
    args = parser.parse_args()
    if not args.verify_coverage and (args.min_records is not None or args.max_missing_minutes is not None):
        parser.error("coverage thresholds require --verify-coverage")
    if args.min_records is not None and args.min_records < 1:
        parser.error("--min-records must be >= 1")
    if args.max_missing_minutes is not None and args.max_missing_minutes < 0:
        parser.error("--max-missing-minutes must be >= 0")
    profile = get_profile(args.profile)
    result = check(args.scenarios or profile.scenarios, args.split_file or profile.split, args.data or profile.data,
                   verify_sha256=args.verify_sha256,
                   verify_coverage=args.verify_coverage, min_records=args.min_records,
                   max_missing_minutes=args.max_missing_minutes, progress=args.verify_coverage, profile_name=profile.name)
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        print(f"Scenarios: {result['scenario_count']} ({result['incident_count']} incidents, "
              f"{result['control_count']} controls); fault types: {result['fault_type_count']}")
        print(f"Scenario contract: {'PASS' if result['scenario_contract_ok'] else 'FAIL'}")
        print(f"Capture files present (not E2E validation): {'YES' if result['inputs_present'] else 'NO'}")
        for message in result["errors"] + result["missing_data"]:
            print(f"  - {message}")
    if args.verify_coverage:
        if result["errors"] or result["coverage_status"] == "FAIL":
            return 1
        if not result["inputs_present"] or result["coverage_status"] != "PASS":
            return 2
    return 0 if result["inputs_present"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
