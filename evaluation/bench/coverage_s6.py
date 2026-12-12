"""Streaming, read-only input coverage for Sprint 6 capture day packs.

Counts raw records (including duplicates) by ingest_time, as the runner does.
A policy is opt-in and never implies benchmark or detector acceptance.
"""
from __future__ import annotations

import gzip
import json
import re
import sys
import zlib
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from evaluation.bench.run_sprint6_eval import HISTORY, SOURCES, natives_for
from observability.detectors.cross_source import base_asset


def _time(value):
    if not isinstance(value, str) or not re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:", value):
        raise ValueError("timestamp cannot be indexed by runner")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("timestamp has no UTC offset")
    if dt.utcoffset() != timedelta(0):
        raise ValueError("non-UTC offset may be indexed in the wrong hour by runner")
    return dt.astimezone(timezone.utc)


def _iso(value):
    return value.isoformat().replace("+00:00", "Z")


def _minutes(start, end):
    minute = start.replace(second=0, microsecond=0)
    while minute < end:
        yield _iso(minute)
        minute += timedelta(minutes=1)


def scan(docs, splits, data_root: Path, min_records=None, max_missing_minutes=None, progress=False,
         sha_status=None, sources=SOURCES):
    """Read each required source/day once; store counters only for requested windows.

    min_records applies separately to each pair's history and scenario window and
    to the target injection window. max_missing_minutes applies to each pair's
    combined history/window. Missing minutes may reflect naturally sparse trading.
    """
    if min_records is not None and min_records < 1:
        raise ValueError("min_records must be >= 1")
    if max_missing_minutes is not None and max_missing_minutes < 0:
        raise ValueError("max_missing_minutes must be >= 0")
    if min_records is None and max_missing_minutes is not None:
        min_records = 1
    policy = min_records is not None or max_missing_minutes is not None
    states = []
    needed = defaultdict(list)
    for doc in docs:
        inp = doc["input"]
        start, end = _time(inp["window"]["start"]), _time(inp["window"]["end"])
        history = start - HISTORY
        day = Path(inp["dataset"]).name
        target_source, target_symbol = inp["sources"][0], inp["symbols"][0]
        native = natives_for(base_asset(target_symbol), sources)
        inj = doc.get("injection")
        inj_start = start + timedelta(seconds=inj["start_offset_s"]) if inj else None
        inj_end = inj_start + timedelta(seconds=inj["duration_s"]) if inj else None
        state = {"scenario_id": doc["id"], "dataset_day": day,
                 "split": "tuning" if doc["id"] in splits.get("tuning", []) else "eval"
                 if doc["id"] in splits.get("eval", []) else "unassigned",
                 "is_incident": bool(doc["ground_truth"]["is_incident"]),
                 "required_sources": list(sources), "required_symbols": native,
                 "window_start": _iso(start), "window_end": _iso(end), "history_start": _iso(history),
                 "observation_last_bucket_start": _iso((end - timedelta(minutes=1)).replace(second=0, microsecond=0)),
                 "injection_start": _iso(inj_start) if inj else None,
                 "injection_end": _iso(inj_end) if inj else None,
                 "records_in_window": {}, "missing_minutes": {}, "pairs": {}, "issues": [],
                 "coverage_status": "NOT_VERIFIED", "_start": start, "_end": end,
                 "_history": history, "_inj_start": inj_start, "_inj_end": inj_end,
                 "_target": (target_source, target_symbol)}
        if len(native) != len(sources) or native.get(target_source) != target_symbol:
            state["issues"].append("required source/symbol mapping is incomplete or differs from target")
        if history.date().isoformat() != day or end.date().isoformat() != day:
            state["issues"].append("runner does not support this cross-day history/window")
        for source in sources:
            symbol = native.get(source)
            if symbol:
                state["pairs"][source] = {"symbol": symbol, "history_records": 0, "window_records": 0,
                                          "injection_records": 0 if (source, symbol) == state["_target"] and inj else None,
                                          "minutes": Counter()}
                needed[(day, source, symbol)].append(state)
        states.append(state)

    # Many scenarios reuse the same source/symbol and time intervals. Count each
    # distinct set of intervals once, then copy the counters to each scenario.
    # This does not deduplicate input records: every JSONL line is still counted.
    aliases = []
    for key, window_states in needed.items():
        source = key[1]
        grouped = {}
        for state in window_states:
            target_injection = state["pairs"][source]["injection_records"] is not None
            group_key = (state["_history"], state["_start"], state["_end"],
                         state["_inj_start"] if target_injection else None,
                         state["_inj_end"] if target_injection else None)
            grouped.setdefault(group_key, []).append(state)
        needed[key] = [group[0] for group in grouped.values()]
        aliases.extend((source, group) for group in grouped.values() if len(group) > 1)

    issues_by_source = defaultdict(list)
    for day, source in sorted({(day, source) for day, source, _ in needed}):
        folder = data_root / day
        try:
            manifest_path = folder / "manifest.json"
            with manifest_path.open(encoding="utf-8") as f:
                manifest = json.load(f)
            entry = manifest.get("sources", {}).get(source)
            if not isinstance(entry, dict):
                raise ValueError("missing source in manifest")
            name = entry.get("file")
            if name != f"{source}.jsonl.gz":
                raise ValueError("manifest filename differs from runner source filename")
            path = folder / name
            if progress:
                print(f"Scanning {day}/{source} (read-only)...", file=sys.stderr, flush=True)
            with gzip.open(path, "rt", encoding="utf-8") as fh:
                for line_no, line in enumerate(fh, 1):
                    if progress and line_no % 250000 == 0:
                        print(f"  {day}/{source}: {line_no} records", file=sys.stderr, flush=True)
                    try:
                        rec = json.loads(line)
                        if not isinstance(rec, dict) or rec.get("source") != source:
                            raise ValueError("invalid source or record")
                        symbol = rec["symbol_native"]
                        if not isinstance(symbol, str):
                            raise ValueError("invalid symbol")
                        ts = _time(rec["ingest_time"])
                    except (KeyError, TypeError, ValueError, AttributeError, json.JSONDecodeError) as exc:
                        if not issues_by_source[(day, source)]:
                            issues_by_source[(day, source)].append(
                                f"invalid record at line {line_no}: {type(exc).__name__}; further errors omitted")
                        continue
                    for state in needed.get((day, source, symbol), []):
                        if state["_history"] <= ts < state["_end"]:
                            pair = state["pairs"][source]
                            pair["minutes"][_iso(ts.replace(second=0, microsecond=0))] += 1
                            if ts < state["_start"]:
                                pair["history_records"] += 1
                            else:
                                pair["window_records"] += 1
                            if pair["injection_records"] is not None and state["_inj_start"] <= ts < state["_inj_end"]:
                                pair["injection_records"] += 1
        except FileNotFoundError as exc:
            issues_by_source[(day, source)].append(f"missing manifest or capture: {exc.filename}")
        except PermissionError:
            issues_by_source[(day, source)].append("permission denied reading manifest or capture")
        except (OSError, EOFError, UnicodeError, ValueError, TypeError, AttributeError, zlib.error) as exc:
            issues_by_source[(day, source)].append(f"unreadable or invalid manifest/capture: {type(exc).__name__}: {exc}")

    for source, group in aliases:
        representative = group[0]["pairs"][source]
        for state in group[1:]:
            state["pairs"][source] = {**representative, "minutes": representative["minutes"].copy()}

    for state in states:
        day = state["dataset_day"]
        failures = []
        for source, pair in state["pairs"].items():
            problems = issues_by_source[(day, source)]
            if problems:
                state["issues"].append(f"{source}: {problems[0]} (issues={len(problems)})")
            if sha_status is not None and sha_status.get((day, source)) != "PASS":
                state["issues"].append(f"{source}: checksum {sha_status.get((day, source), 'NOT_VERIFIED')}")
            minutes = pair["minutes"]
            missing = [m for m in _minutes(state["_history"], state["_end"]) if m not in minutes]
            state["records_in_window"][source] = pair["window_records"]
            state["missing_minutes"][source] = missing
            pair["records_per_minute"] = dict(sorted(minutes.items()))
            del pair["minutes"]
            if min_records is not None:
                for key in ("history_records", "window_records", "injection_records"):
                    value = pair[key]
                    if value is not None and value < min_records:
                        failures.append(f"{source}: {key}={value} < {min_records}")
            if max_missing_minutes is not None and len(missing) > max_missing_minutes:
                failures.append(f"{source}: missing_minutes={len(missing)} > {max_missing_minutes}")
        if state["issues"]:
            state["coverage_status"] = "NOT_VERIFIED"
        elif failures:
            state["coverage_status"] = "FAIL"
            state["issues"].extend(failures)
        elif policy:
            state["coverage_status"] = "PASS"
        else:
            state["issues"].append("no coverage policy selected; observations are not acceptance")
        for key in list(state):
            if key.startswith("_"):
                del state[key]
    counts = Counter(s["coverage_status"] for s in states)
    passed = [s for s in states if s["coverage_status"] == "PASS"]
    return {"policy": {"min_records": min_records, "max_missing_minutes": max_missing_minutes,
                       "official_acceptance": False, "duplicates": "raw records counted including duplicates",
                       "time_field": "ingest_time", "interval": "[history_start, window_end)"},
            "summary": {"total": len(states), "pass": counts["PASS"], "fail": counts["FAIL"],
                        "not_verified": counts["NOT_VERIFIED"], "runnable_by_policy": len(passed),
                        "tuning_pass": sum(s["split"] == "tuning" for s in passed),
                        "eval_pass": sum(s["split"] == "eval" for s in passed),
                        "incident_pass": sum(s["is_incident"] for s in passed),
                        "control_pass": sum(not s["is_incident"] for s in passed),
                        "at_least_100": (True if len(passed) >= 100 else
                                         False if len(passed) + counts["NOT_VERIFIED"] < 100 else None)},
            "blocked": [{"scenario_id": s["scenario_id"], "status": s["coverage_status"], "issues": s["issues"]}
                        for s in states if s["coverage_status"] != "PASS"], "scenarios": states}
