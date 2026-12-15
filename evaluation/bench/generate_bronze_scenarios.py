"""Create an isolated two-source scenario set only from verified capture windows.

Window coverage policy is explicitly supplied by the operator and is provisional.
No generated scenario or split is overwritten.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

from evaluation.bench import generate_scenarios as gen
from evaluation.bench.bronze_convert import ARCHIVE_SHA256, LEGACY_PROFILE, PROFILE_REGISTRY, SNAPSHOT_ID, file_hash
from evaluation.bench.profiles import get_profile


def stamp(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("timestamps must be timezone-aware")
    return dt.astimezone(timezone.utc)


def provenance_ok(manifest: dict, registry: Path | None = None) -> bool:
    """Gói từ archive gốc (checksum ghim) hoặc từ dataset profile ĐÃ ĐĂNG KÝ (snapshot_profiles.json)."""
    profile = manifest.get("dataset_profile") or LEGACY_PROFILE
    if profile == LEGACY_PROFILE:
        return manifest.get("archive_sha256") == ARCHIVE_SHA256
    entries = json.loads((registry or PROFILE_REGISTRY).read_text(encoding="utf-8")).get("profiles", {})
    entry = entries.get(profile)
    if entry is None or manifest.get("provenance_sha256") != entry.get("provenance_sha256"):
        return False
    return entry.get("archive_sha256") in (None, manifest.get("archive_sha256"))


def validate_pack(pack: Path, starts: list[str], assets: list[str], min_per_minute: int):
    if min_per_minute < 1 or not starts or not assets:
        raise ValueError("non-empty windows/assets and positive provisional coverage policy required")
    manifest_path = pack / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if (manifest.get("classification") != "bronze_reconstructed_capture"
            or manifest.get("snapshot_id") != SNAPSHOT_ID or not provenance_ok(manifest)):
        raise ValueError("capture provenance does not match the verified Bronze snapshot")
    sources = get_profile("bronze_two_sources").sources
    native = gen.native_symbols()
    for source in sources:
        entry = manifest["sources"][source]
        if entry["file"] != f"{source}.jsonl.gz" or file_hash(pack / entry["file"]) != entry["sha256"]:
            raise ValueError(f"invalid capture checksum or filename: {source}")
        for asset in assets:
            if asset not in native[source] or native[source][asset] not in entry.get("symbols", {}):
                raise ValueError(f"missing asset {asset} on {source}")
    coverage = manifest["records_per_minute"]
    windows = []
    for value in starts:
        start = stamp(value)
        if start.second or start.microsecond:
            raise ValueError("scenario window must start on a UTC minute")
        first, end = start - timedelta(minutes=45), start + timedelta(seconds=gen.WINDOW_S)
        if first.date().isoformat() != pack.name or end.date().isoformat() != pack.name:
            raise ValueError("runner requires history and window in one capture day")
        if first < stamp(manifest["start"]) or end > stamp(manifest["end_exclusive"]):
            raise ValueError("history/window outside reconstructed capture")
        minute = first
        while minute < end:
            for asset in assets:
                for source in sources:
                    key = "|".join((source, native[source][asset], minute.isoformat()))
                    if coverage.get(key, 0) < min_per_minute:
                        raise ValueError(f"provisional minute coverage failed: {key}")
            minute += timedelta(minutes=1)
        windows.append(start)
    return windows, file_hash(manifest_path), native


def build(tuning_pack, eval_pack, tuning_starts, eval_starts, assets, min_per_minute, seed=6, eval_assets=None,
          fault_review=None):
    if not isinstance(fault_review, dict) or set(fault_review) != set(gen.FAULTS):
        raise ValueError("fault review must explicitly cover every supported fault type")
    for fault, evidence in fault_review.items():
        if (not isinstance(evidence, dict) or evidence.get("status") not in {"PASS", "FAIL", "NOT_VERIFIED"}
                or not isinstance(evidence.get("evidence"), str) or not evidence["evidence"].strip()):
            raise ValueError(f"fault review requires status and evidence: {fault}")
    accepted_faults = [fault for fault in gen.FAULTS if fault_review[fault]["status"] == "PASS"]
    if len(accepted_faults) < 8:
        raise ValueError("fewer than eight fault types have verified suitability evidence")
    eval_assets = assets if eval_assets is None else eval_assets
    tune, tune_hash, native = validate_pack(tuning_pack, tuning_starts, assets, min_per_minute)
    evaluate, eval_hash, _ = validate_pack(eval_pack, eval_starts, eval_assets, min_per_minute)
    if max(t + timedelta(seconds=gen.WINDOW_S) for t in tune) > min(e - timedelta(minutes=45) for e in evaluate):
        raise ValueError("tuning/eval data overlap, including warm-up")
    sources = get_profile("bronze_two_sources").sources
    docs, split = [], {"tuning": [], "eval": [], "metadata": {
        "profile": "bronze_two_sources", "seed": seed, "minimum_records_per_minute": min_per_minute,
        "policy_status": "provisional_not_group_approved",
        "tuning_manifest_sha256": tune_hash, "eval_manifest_sha256": eval_hash,
        "tuning_assets": list(assets), "eval_assets": list(eval_assets),
        "tuning_starts_utc": [value.isoformat() for value in tune],
        "eval_starts_utc": [value.isoformat() for value in evaluate],
        "leakage_check": "full 45-minute warm-up through scenario window end",
        "fault_review": fault_review,
    }}
    sid = 1000
    for fault_index, fault in enumerate(accepted_faults):
        for i in range(10):
            which = "tuning" if i < 6 else "eval"
            windows = tune if which == "tuning" else evaluate
            pack_hash = tune_hash if which == "tuning" else eval_hash
            source = sources[(fault_index + i) % len(sources)]
            chosen_assets = assets if which == "tuning" else eval_assets
            asset = chosen_assets[(fault_index + i // len(sources)) % len(chosen_assets)]
            heavy = bool((i // len(sources) + fault_index) % 2)
            intensity = gen.FAULTS[fault][2][int(heavy)]
            doc = gen.incident(sid, fault, source, asset, native[source][asset], windows[i % len(windows)],
                               intensity, heavy, which, seed + sid)
            doc["input"]["dataset"] = f"data/bronze_two_sources/{windows[i % len(windows)]:%Y-%m-%d}"
            doc["tags"] += ["bronze_reconstructed_capture", f"manifest_sha256_{pack_hash}"]
            docs.append(doc)
            split[which].append(doc["id"])
            sid += 1
    for which, windows, pack_hash in (("tuning", tune, tune_hash), ("eval", evaluate, eval_hash)):
        for i in range(11):
            source = sources[i % len(sources)]
            chosen_assets = assets if which == "tuning" else eval_assets
            asset = chosen_assets[(i // len(sources)) % len(chosen_assets)]
            start = windows[i % len(windows)]
            doc = gen.control(sid, source, asset, native[source][asset], start, which, seed + sid,
                              "bronze reconstructed capture; no injection")
            doc["input"]["dataset"] = f"data/bronze_two_sources/{start:%Y-%m-%d}"
            doc["tags"] += ["bronze_reconstructed_capture", f"manifest_sha256_{pack_hash}"]
            docs.append(doc)
            split[which].append(doc["id"])
            sid += 1
    return docs, split


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--tuning-pack", type=Path, required=True)
    p.add_argument("--eval-pack", type=Path, required=True)
    p.add_argument("--tuning-start", action="append", required=True)
    p.add_argument("--eval-start", action="append", required=True)
    p.add_argument("--asset", action="append", required=True, help="asset in tuning; also eval by default")
    p.add_argument("--eval-asset", action="append", help="override assets for eval; disclose the distribution shift")
    p.add_argument("--min-records-per-minute", type=int, required=True,
                   help="temporary policy; not an approved acceptance threshold")
    p.add_argument("--seed", type=int, default=6)
    p.add_argument("--fault-review", type=Path, required=True,
                   help="JSON evidence and PASS/FAIL/NOT_VERIFIED for each supported fault")
    args = p.parse_args()
    profile = get_profile("bronze_two_sources")
    if profile.scenarios.exists() or profile.split.exists():
        raise FileExistsError("refusing to overwrite scenario directory or split")
    docs, split = build(args.tuning_pack, args.eval_pack, args.tuning_start, args.eval_start,
                        args.asset, args.min_records_per_minute, args.seed, args.eval_asset,
                        json.loads(args.fault_review.read_text(encoding="utf-8")))
    profile.scenarios.mkdir(parents=True, exist_ok=False)
    for doc in docs:
        (profile.scenarios / f"{doc['id']}.yaml").write_text(
            yaml.safe_dump(doc, allow_unicode=True, sort_keys=False), encoding="utf-8")
    profile.split.write_text(yaml.safe_dump(split, sort_keys=False), encoding="utf-8")
    print(f"Generated {len(docs)} scenarios; provisional policy is not benchmark acceptance.")


if __name__ == "__main__":
    main()
