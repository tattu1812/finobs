"""Đánh giá Sprint 6 (EV-2/EV-5): FinObs-Bench trên DỮ LIỆU THẬT đã export.

Mỗi kịch bản (evaluation/scenarios/generated/):
  1. đọc bản ghi thật của tài sản đó ở CẢ 3 sàn trong [window.start - 45 phút, window.end) từ gói
     ``data/real/<ngày>`` (platform/batch/export_day.py; lần đầu tự chia theo (nguồn, mã, giờ));
  2. kịch bản sự cố: tiêm lỗi đúng khoảng khai báo bằng ``inject_fault_window`` (bản sao, dry-run);
  3. dựng metric theo phút (``observability.detectors.features``), giống collector thật;
  4. chạy ``run_suite`` với ``config/detectors.yaml``; 45 phút trước cửa sổ chỉ để khởi động;
  5. khớp cảnh báo với ground truth bằng ``mttd_harness.evaluate_mttd``.

Detector KHÔNG nhận ground truth hay fault_type (khác runner Sprint 5, xem docs/sprint6/summary.md).
Cảnh báo ở nguồn khác hay ngoài khoảng sự cố đều tính là báo giả.

    python evaluation/bench/run_sprint6_eval.py --split all          # cache vào data/bench_cache/
    python evaluation/bench/run_sprint6_eval.py --split eval --out reports/sprint6
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import re
import platform
import subprocess
import statistics
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from evaluation.bench.mttd_harness import evaluate_mttd  # noqa: E402
from evaluation.injector.injector_v2 import inject_fault_window  # noqa: E402
from observability.detectors.cross_source import base_asset  # noqa: E402
from observability.detectors.features import ContractChecker, iso_ms, parse_ts, records_to_observations  # noqa: E402
from observability.detectors.suite import load_config, run_suite  # noqa: E402

SCENARIO_DIR = ROOT / "evaluation" / "scenarios" / "generated"
SPLIT_PATH = ROOT / "evaluation" / "bench" / "benchmark_split_s6.yaml"
CACHE_DIR = ROOT / "data" / "bench_cache"
HISTORY = timedelta(minutes=45)
SOURCES = ("binance", "coinbase", "kraken")


# ---------------------------------------------------------------------------- dữ liệu
_SYM_RE = re.compile(r'"symbol_native"\s*:\s*"([^"]+)"')
_ING_RE = re.compile(r'"ingest_time"\s*:\s*"\d{4}-\d{2}-\d{2}T(\d{2}):')


def _safe(symbol: str) -> str:
    return symbol.replace("/", "_").replace("-", "_")


def index_day(day_dir: Path) -> Path:
    """Chia <source>.jsonl.gz thành _index/<source>/<mã>/<HH>.jsonl.gz (một lần), giữ thứ tự đến."""
    index = day_dir / "_index"
    done = index / ".done"
    if done.is_file():
        return index
    for src_file in sorted(day_dir.glob("*.jsonl.gz")):
        source = src_file.name.split(".")[0]
        writers: dict[tuple[str, str], Any] = {}
        try:
            with gzip.open(src_file, "rt", encoding="utf-8") as fh:
                for line in fh:
                    # Luồng + regex (không json.loads 5 triệu dòng, không giữ cả ngày trong RAM).
                    sym, ing = _SYM_RE.search(line), _ING_RE.search(line)
                    if not sym or not ing:
                        continue
                    key = (sym.group(1), ing.group(1))
                    out = writers.get(key)
                    if out is None:
                        path = index / source / _safe(key[0]) / f"{key[1]}.jsonl.gz"
                        path.parent.mkdir(parents=True, exist_ok=True)
                        out = writers[key] = gzip.open(path, "wt", encoding="utf-8", compresslevel=1)
                    out.write(line)
        finally:
            for out in writers.values():
                out.close()
    done.parent.mkdir(parents=True, exist_ok=True)
    done.write_text("ok", encoding="utf-8")
    return index


def load_series(index: Path, source: str, symbol: str, start: datetime, end: datetime) -> list[dict]:
    """Bản ghi (source, symbol) có ingest_time trong [start, end), theo thứ tự đến.
    Gói export là theo NGÀY: cửa sổ phải nằm trong ngày của gói (kịch bản Sprint 6 đều vậy)."""
    out = []
    hour = start.replace(minute=0, second=0, microsecond=0)
    while hour < end and hour.date() == start.date():
        path = index / source / _safe(symbol) / f"{hour:%H}.jsonl.gz"
        if path.is_file():
            with gzip.open(path, "rt", encoding="utf-8") as fh:
                for line in fh:
                    rec = json.loads(line)
                    if start <= parse_ts(rec["ingest_time"]) < end:
                        out.append(rec)
        hour += timedelta(hours=1)
    return out


def natives_for(asset: str) -> dict[str, str]:
    cfg = json.loads((ROOT / "config" / "symbols.json").read_text(encoding="utf-8"))
    return {src: s for src in SOURCES for s in cfg[src] if base_asset(s) == asset}


# ---------------------------------------------------------------------------- một kịch bản
_VALIDITY: dict[str, bool] = {}


class MemoChecker:
    """Kiểm contract có nhớ cho bản ghi GỐC (kiểm jsonschema chiếm ~70 % thời gian bench).

    Bản ghi ngoài khoảng tiêm là dữ liệu thật không đổi giữa các kịch bản: nhớ kết quả theo
    event_id. Bản ghi có ingest_time trong khoảng tiêm (+10 s dự phòng) có thể đã bị sửa (giữ nguyên
    event_id) nên LUÔN kiểm lại đầy đủ và không ghi vào bộ nhớ."""

    def __init__(self, checker: ContractChecker, fresh: tuple[datetime, datetime] | None) -> None:
        self.checker, self.fresh = checker, fresh

    def is_valid(self, rec: dict) -> bool:
        if self.fresh is not None and self.fresh[0] <= parse_ts(rec["ingest_time"]) < self.fresh[1]:
            return self.checker.is_valid(rec)
        key = str(rec.get("event_id"))
        cached = _VALIDITY.get(key)
        if cached is None:
            cached = _VALIDITY[key] = self.checker.is_valid(rec)
        return cached


def prepare(doc: dict, data_root: Path, checker: ContractChecker) -> dict[str, Any]:
    """Đọc dữ liệu, tiêm lỗi, dựng observation. Kết quả cache được (không phụ thuộc tham số detector)."""
    inp = doc["input"]
    w_start, w_end = parse_ts(inp["window"]["start"]), parse_ts(inp["window"]["end"])
    h_start = w_start - HISTORY
    target_src, target_sym = inp["sources"][0], inp["symbols"][0]
    day_dir = data_root / Path(inp["dataset"]).name
    if not (day_dir / "manifest.json").is_file():
        raise FileNotFoundError(f"thiếu gói ngày {day_dir} (chạy platform/batch/export_day.py)")
    index = index_day(day_dir)

    gt_list, n_affected = [], 0
    observations: list[dict] = []
    for src, native in natives_for(base_asset(target_sym)).items():
        records = load_series(index, src, native, h_start, w_end)
        if src == target_src and native == target_sym and doc["injection"]:
            inj = doc["injection"]
            start = w_start + timedelta(seconds=inj["start_offset_s"])
            end = start + timedelta(seconds=inj["duration_s"])
            out = inject_fault_window(records, fault_type=doc["fault_type"], source=src, symbol=native,
                                      start_ts=iso_ms(start), end_ts=iso_ms(end),
                                      intensity=float(inj["params"]["intensity"]), seed=int(inp.get("seed", 42)))
            records, n_affected = out.records, out.ground_truth["affected_records"]
            if n_affected == 0:
                raise ValueError(f"injection affected zero records: {doc['id']}")
        use_checker = None
        if src == target_src:
            fresh = None
            if doc["injection"]:
                inj = doc["injection"]
                f0 = w_start + timedelta(seconds=inj["start_offset_s"])
                fresh = (f0, f0 + timedelta(seconds=inj["duration_s"] + 10))
            use_checker = MemoChecker(checker, fresh)
        observations += records_to_observations(records, start=h_start, end=w_end - timedelta(minutes=1),
                                                checker=use_checker, check_from=w_start)

    gt = doc["ground_truth"]
    if gt["is_incident"]:
        gt_list.append({
            "fault_type": gt["fault_type"], "source": target_src,
            "affected_asset": gt["root_cause"]["asset"],
            "start_ts": iso_ms(w_start + timedelta(seconds=gt["start_offset_s"])),
            "end_ts": iso_ms(w_start + timedelta(seconds=gt["end_offset_s"])),
        })
    w_iso = iso_ms(w_start)
    return {
        "id": doc["id"], "fault_type": doc["fault_type"] if gt["is_incident"] else "control",
        "is_incident": gt["is_incident"], "source": target_src, "symbol": target_sym,
        "window_start": w_iso, "window_end": iso_ms(w_end),
        "detect_within_s": float(doc["evaluation"].get("detect_within_s", 300)),
        "affected_records": n_affected, "ground_truths": gt_list,
        "history": [o for o in observations if o["ts"] <= w_iso],
        "window": [o for o in observations if o["ts"] > w_iso],
        "tags": doc.get("tags", []),
    }


def evaluate(prepared: dict, config: dict) -> dict[str, Any]:
    if prepared["is_incident"] and prepared["affected_records"] <= 0:
        raise ValueError(f"injection affected zero records: {prepared['id']}")
    alerts = run_suite(prepared["window"], config, history=prepared["history"])
    res = evaluate_mttd(scenario_id=prepared["id"], ground_truths=prepared["ground_truths"], alerts=alerts,
                        detect_grace_s=prepared["detect_within_s"], strict_after_start=True).as_dict()
    gt = prepared["ground_truths"][0] if prepared["ground_truths"] else None
    matched, false_alerts = [], []
    for a in alerts:
        ok = bool(gt) and a["source"] == gt["source"] and gt["start_ts"] < a["detected_at"] <= iso_ms(
            parse_ts(gt["end_ts"]) + timedelta(seconds=prepared["detect_within_s"]))
        (matched if ok else false_alerts).append(a)
    first = min(matched, key=lambda a: a["detected_at"]) if matched else None
    res.update({
        "is_incident": prepared["is_incident"], "source": prepared["source"], "symbol": prepared["symbol"],
        "alerts": len(alerts), "matched_alerts": len(matched),
        "false_alert_minutes": len({(a["source"], a["detected_at"]) for a in false_alerts}),
        "false_alert_detectors": dict(Counter(a["detector"] for a in false_alerts)),
        "first_detector": first["detector"] if first else None,
        "detectors_matched": sorted({a["detector"] for a in matched}),
        "affected_records": prepared["affected_records"],
        "window_hours": (parse_ts(prepared["window_end"]) - parse_ts(prepared["window_start"])).total_seconds() / 3600,
        "tags": prepared["tags"],
    })
    return {"row": res, "alerts": alerts}


# ---------------------------------------------------------------------------- tổng hợp
def summarize(rows: list[dict]) -> dict[str, Any]:
    inc = [r for r in rows if r["is_incident"]]
    ctl = [r for r in rows if not r["is_incident"]]
    # Binary *scenario-level* decision: any unmatched alert in a control is a false alarm.
    # Keep separate from alert_precision (which counts individual detector alerts).
    tp = sum(bool(r["detected"]) for r in inc)
    fn = len(inc) - tp
    fp = sum(bool(r["false_alert_minutes"]) for r in ctl)
    tn = len(ctl) - fp
    scenario_precision = tp / (tp + fp) if tp + fp else None
    scenario_recall = tp / (tp + fn) if tp + fn else None
    scenario_f1 = (2 * tp / (2 * tp + fp + fn)) if 2 * tp + fp + fn else None
    mttds = [r["mttd_seconds"] for r in inc if r["mttd_seconds"] is not None]
    hours = sum(r["window_hours"] for r in rows)
    ctl_hours = sum(r["window_hours"] for r in ctl)
    total_alerts = sum(r["alerts"] for r in rows)
    by_fault = {}
    for ft in sorted({r["fault_type"] for r in inc}):
        sub = [r for r in inc if r["fault_type"] == ft]
        m = [r["mttd_seconds"] for r in sub if r["mttd_seconds"] is not None]
        by_fault[ft] = {"n": len(sub), "detected": sum(r["detected"] for r in sub),
                        "recall": round(sum(r["detected"] for r in sub) / len(sub), 3),
                        "mttd_median_s": round(statistics.median(m), 1) if m else None,
                        "first_detectors": dict(Counter(r["first_detector"] for r in sub if r["first_detector"]))}
    return {
        "scenarios": len(rows), "incidents": len(inc), "controls": len(ctl),
        "scenario_confusion": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
        "scenario_precision": round(scenario_precision, 4) if scenario_precision is not None else None,
        "scenario_recall": round(scenario_recall, 4) if scenario_recall is not None else None,
        "scenario_f1": round(scenario_f1, 4) if scenario_f1 is not None else None,
        "detected": sum(r["detected"] for r in inc),
        "recall": round(sum(r["detected"] for r in inc) / len(inc), 4) if inc else None,
        "mttd_mean_s": round(statistics.fmean(mttds), 1) if mttds else None,
        "mttd_median_s": round(statistics.median(mttds), 1) if mttds else None,
        "mttd_p90_s": round(sorted(mttds)[int(0.9 * (len(mttds) - 1))], 1) if mttds else None,
        "alert_precision": round(sum(r["matched_alerts"] for r in rows) / total_alerts, 4) if total_alerts else None,
        "scenarios_with_false_alert": sum(1 for r in rows if r["false_alert_minutes"]),
        "false_alert_minutes_per_hour": round(sum(r["false_alert_minutes"] for r in rows) / hours, 3) if hours else None,
        "control_false_alert_minutes_per_hour": (
            round(sum(r["false_alert_minutes"] for r in ctl) / ctl_hours, 3) if ctl_hours else None),
        "controls_with_false_alert": sum(1 for r in ctl if r["false_alert_minutes"]),
        "false_alert_detectors": dict(sum((Counter(r["false_alert_detectors"]) for r in rows), Counter())),
        "by_fault_type": by_fault,
    }


def load_scenarios(split: str, scenario_dir: Path = SCENARIO_DIR, split_path: Path = SPLIT_PATH):
    split_doc = yaml.safe_load(split_path.read_text(encoding="utf-8"))
    wanted = set(split_doc["tuning"]) | set(split_doc["eval"]) if split == "all" else set(split_doc[split])
    which = {sid: name for name in ("tuning", "eval") for sid in split_doc[name]}
    docs = []
    for path in sorted(scenario_dir.glob("S*.yaml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        if doc["id"] in wanted:
            docs.append((which[doc["id"]], doc))
    return docs


def prepared_cached(doc: dict, data_root: Path, checker: ContractChecker, cache_dir: Path) -> dict:
    # Cache depends on scenario contents, captured-day manifest and capture file
    # metadata. A fixed scenario ID is not a safe cache key after regenerating
    # scenarios or replacing a day pack. Bump version when feature logic changes.
    day_dir = data_root / Path(doc["input"]["dataset"]).name
    manifest_path = day_dir / "manifest.json"
    manifest_bytes = manifest_path.read_bytes()  # also fail if capture data is missing
    manifest = json.loads(manifest_bytes)
    captures = []
    for src, entry in sorted(manifest.get("sources", {}).items()):
        filename = entry.get("file", f"{src}.jsonl.gz")
        capture = day_dir / filename
        stat = capture.stat()
        captures.append((src, filename, stat.st_size, stat.st_mtime_ns))
    payload = json.dumps({"version": 2, "doc": doc, "data_root": str(data_root.resolve()),
                          "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
                          "captures": captures}, sort_keys=True, ensure_ascii=False).encode("utf-8")
    digest = hashlib.sha256(payload).hexdigest()[:20]
    path = cache_dir / f"{doc['id']}-{digest}.json.gz"
    if path.is_file():
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            return json.load(fh)
    prepared = prepare(doc, data_root, checker)
    cache_dir.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        json.dump(prepared, fh)
    return prepared


def run(split: str, data_root: Path, config: dict, cache_dir: Path = CACHE_DIR,
        progress: bool = True) -> tuple[list[dict], dict[str, list[dict]]]:
    checker = ContractChecker()
    rows, alerts_by_id = [], {}
    docs = load_scenarios(split)
    t0 = time.perf_counter()
    for i, (which, doc) in enumerate(docs, 1):
        prepared = prepared_cached(doc, data_root, checker, cache_dir)
        out = evaluate(prepared, config)
        out["row"]["split"] = which
        rows.append(out["row"])
        alerts_by_id[doc["id"]] = out["alerts"]
        if progress:
            r = out["row"]
            print(f"[{i:>3}/{len(docs)}] {doc['id']:<40} detected={str(r['detected']):<5} "
                  f"mttd={r['mttd_seconds']} false_min={r['false_alert_minutes']} "
                  f"({time.perf_counter() - t0:.0f}s)", flush=True)
    return rows, alerts_by_id


def build_provenance(data_root: Path, config: dict, rows: list[dict]) -> dict:
    """Identify inputs without exposing local paths or claiming coverage validation."""
    try:
        revision = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True,
                                  text=True, check=True, timeout=10).stdout.strip()
        dirty = bool(subprocess.run(["git", "status", "--porcelain"], cwd=ROOT, capture_output=True,
                                    text=True, check=True, timeout=10).stdout.strip())
    except (OSError, subprocess.SubprocessError):
        revision, dirty = None, None
    selected_ids = {row["scenario_id"] for row in rows}
    days = sorted({Path(doc["input"]["dataset"]).name for _, doc in load_scenarios("all")
                   if doc["id"] in selected_ids})
    manifests = {}
    for day_dir in sorted(data_root.iterdir()) if data_root.is_dir() else []:
        path = day_dir / "manifest.json"
        if path.is_file():
            manifests[day_dir.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    canonical = json.dumps(config, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return {"revision": revision, "working_tree_dirty": dirty,
            "run_at_utc": datetime.now(timezone.utc).isoformat(), "python": platform.python_version(),
            "runner": "evaluation/bench/run_sprint6_eval.py", "cache_version": 2,
            "config_sha256": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
            "manifest_sha256_by_day": manifests, "scenario_days": days,
            "coverage_verified": False, "capture_sha256_verified": False}


def write_reports(rows: list[dict], out_dir: Path, config: dict, label: str,
                  provenance: dict | None = None) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = {
        "label": label,
        "is_preliminary": True,
        "data_source": "real_capture_replayed",
        "data_period": "not supplied; see manifest provenance",
        "provenance": provenance or {},
        "config_frozen": bool(config.get("frozen")),
        "config_frozen_at": config.get("frozen_at"),
        "splits": {name: summarize([r for r in rows if r["split"] == name])
                   for name in ("tuning", "eval") if any(r["split"] == name for r in rows)},
        "results": rows,
    }
    (out_dir / f"{label}.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    fields = ["scenario_id", "split", "fault_type", "source", "symbol", "is_incident", "detected", "mttd_seconds",
              "first_detector", "alerts", "matched_alerts", "false_alert_minutes", "affected_records"]
    with open(out_dir / f"{label}.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--split", choices=["tuning", "eval", "all"], default="eval")
    ap.add_argument("--data", default=str(ROOT / "data" / "real"))
    ap.add_argument("--config", default=str(ROOT / "config" / "detectors.yaml"))
    ap.add_argument("--out", default=str(ROOT / "reports" / "sprint6"))
    ap.add_argument("--label", default=None)
    args = ap.parse_args(argv)
    config = load_config(Path(args.config))
    rows, _ = run(args.split, Path(args.data), config)
    label = args.label or f"bench_{args.split}"
    summary = write_reports(rows, Path(args.out), config, label, build_provenance(Path(args.data), config, rows))
    print(json.dumps({k: v for k, v in summary.items() if k != "results"}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
