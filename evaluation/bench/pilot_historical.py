"""Đánh giá hồi cứu gói BTC 1 giờ của bronze_convert, không kết nối dịch vụ.

    python -m evaluation.bench.pilot_historical --pack data/pilot/<tên gói>

Ở mỗi nguồn chỉ giữ envelope đầy đủ cho đoạn sẽ tiêm lỗi. Không đổi dữ liệu
gốc, không phát lại và không ghi metric_store. Thời gian đều là UTC.
"""
from __future__ import annotations

import argparse
import gzip
import json
import sys
from collections import Counter
from datetime import datetime, timedelta
from itertools import chain
from pathlib import Path

from evaluation.bench.bronze_convert import PROFILE_REGISTRY, SNAPSHOT_ID, file_hash, utc
from evaluation.injector.injector_v2 import inject_fault
from observability.collectors.freshness import is_live
from observability.detectors.features import BUCKET, ContractChecker, iso_ms, records_to_observations
from observability.detectors.runner import alert_id
from observability.detectors.suite import CONFIG_PATH, build_detectors, load_config, run_suite
from observability.rca.incident_grouper import group_alerts, load_grouping_config
from observability.rca.live_rca import static_lineage_edges
from observability.rca.methods import diagnose

ROOT = Path(__file__).resolve().parents[2]
GROUPING = ROOT / "config" / "incident_grouping.yaml"
SYMBOLS = {"binance": "BTCUSDT", "coinbase": "BTC-USD"}
WARMUP = 40 * BUCKET
FAULT_START, FAULT_END = 45 * BUCKET, 50 * BUCKET
SEED = 37
DELAY = "ingest_delay_p95_ms"
FAULTS = {
    "FT01_stale_feed": ("rule_threshold", "last_live_trade_age_seconds"),
    "FT02_volume_loss": ("rule_threshold", "trade_id_gap_missing_1m"),
    "FT03_duplicate_events": ("rule_threshold", "trade_id_duplicate_count_1m"),
    "FT06_clock_skew": ("historical_bounds", DELAY),
    "FT07_schema_drift": ("rule_threshold", "contract_violation_count_1m"),
    "FT10_cross_source_mismatch": ("cross_source_c1", "close_price"),
}


def _read_manifest(pack: Path) -> dict:
    manifest = json.loads((pack / "manifest.json").read_text(encoding="utf-8"))
    registry = json.loads(PROFILE_REGISTRY.read_text(encoding="utf-8"))["profiles"]
    profile = registry.get(manifest.get("dataset_profile"))
    if (manifest.get("classification") != "bronze_reconstructed_capture"
            or manifest.get("clock") != "ingest_time" or manifest.get("snapshot_id") != SNAPSHOT_ID
            or not profile or any(manifest.get(k) != profile[k] for k in ("provenance_sha256", "index_sha256"))):
        raise ValueError("unverified pack provenance")
    start, end = utc(manifest["start"]), utc(manifest["end_exclusive"])
    if start.second or start.microsecond or end - start != timedelta(hours=1):
        raise ValueError("expected one hour aligned to whole minutes")
    if set(manifest["sources"]) != set(SYMBOLS):
        raise ValueError("expected both BTC sources")
    for source, entry in manifest["sources"].items():
        if set(entry["symbols"]) != {SYMBOLS[source]} or entry["file"] != f"{source}.jsonl.gz":
            raise ValueError("unexpected pack layout or symbol")
        if file_hash(pack / entry["file"]) != entry["sha256"]:
            raise ValueError(f"SHA-256 mismatch for {source}")
    return manifest


def _compact(record: dict) -> dict:
    row = {key: record[key] for key in
           ("source", "symbol_native", "event_id", "sequence", "ingest_time", "event_time")}
    # Hai cặp nguồn/mã đã được kiểm tra. Tránh giữ gần nửa triệu bản sao chuỗi.
    row["source"] = sys.intern(row["source"])
    row["symbol_native"] = SYMBOLS[row["source"]]
    row["payload"] = {k: v for k, v in record["payload"].items() if k in {"p", "price"}}
    return row


def _source_cases(pack: Path, entry: dict, source: str, start: datetime, checker: ContractChecker):
    """Bucket theo event_time, tiêm theo ingest_time ban đầu như injector v2."""
    end = start + 60 * BUCKET
    before, target, after = [], [], []
    symbol = SYMBOLS[source]
    counts = {"read": 0, "snapshots": 0, "outside_event_window": 0, "eligible": 0}
    previous = start
    with gzip.open(pack / entry["file"], "rt", encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            counts["read"] += 1
            received, event = utc(row["ingest_time"]), utc(row["event_time"])
            if not (previous <= received < end and row["source"] == source
                    and row["symbol_native"] == symbol and checker.is_valid(row)):
                raise ValueError(f"invalid original record, order or window for {source}")
            previous = received
            if not is_live(row):
                counts["snapshots"] += 1
            elif not start <= event < end:
                counts["outside_event_window"] += 1
            elif received < start + FAULT_START:
                before.append(_compact(row))
            elif received < start + FAULT_END:
                target.append(row)
            else:
                after.append(_compact(row))
    if counts["read"] != entry["symbols"][symbol] or not target or not before or not after:
        raise ValueError(f"missing pilot coverage or inconsistent manifest for {source}")
    counts["eligible"] = len(target)

    def features(segment: list[dict], *, validate: bool) -> list[dict]:
        # Giống collector, đếm lỗi trước khi khử trùng,
        # loại bản ghi vi phạm khỏi metric giao dịch.
        violations = Counter()
        valid = []
        for row in segment:
            if validate and not checker.is_valid(row):
                minute = utc(row["event_time"]).replace(second=0, microsecond=0)
                violations[iso_ms(minute + BUCKET)] += 1
            else:
                valid.append(_compact(row))
        obs = records_to_observations(chain(before, valid, after), start=start,
                                      end=end - BUCKET, bucket_clock="event_time")
        return obs + [
            dict(o, metric="contract_violation_count_1m", value=float(violations[o["ts"]]))
            for o in obs if o["metric"] == "trade_count_1m"
        ]

    control = features(target, validate=False)
    cases = {}
    for fault in FAULTS:
        injected = inject_fault(target, fault_type=fault, source=source, symbol=symbol,
                                duration_count=len(target), intensity=0.5, seed=SEED, measure_actual=True)
        changed = injected.ground_truth["actual_affected_records"]
        if not injected.dry_run or not changed:
            raise ValueError(f"invalid injection {source} {fault}")
        # FT01–03 chỉ xóa hoặc nhân bản các record gốc đã qua kiểm tra.
        mutated = fault not in {"FT01_stale_feed", "FT02_volume_loss", "FT03_duplicate_events"}
        cases[fault] = (features(injected.records, validate=mutated), changed)
        del injected  # giải phóng envelope trước khi sao chép phần tiêm lần sau
    return counts, control, cases


def _diagnose(alerts: list[dict], observations: list[dict]) -> list[dict]:
    edges = static_lineage_edges()
    window = load_grouping_config(GROUPING)["grouping"]["window_seconds"]
    incidents = []
    for group in group_alerts(alerts, window_seconds=window):
        anomalies = {}
        for alert in group.alerts:
            anomalies.setdefault(alert["asset"], alert["ts"])
        cutoff = iso_ms(utc(group.ended_at) + 5 * BUCKET)
        ranks = diagnose([o for o in observations if o["ts"] <= cutoff], group.started_at, edges, anomalies)
        incidents.append({
            "start": group.started_at, "end": group.ended_at,
            "alerts": len(group.alerts), "reasons": group.grouping_reasons,
            "sources": group.sources,
            "top": {k: [r["candidate_node"] for r in ranked if r["rank"] == 1] for k, ranked in ranks.items()},
        })
    return incidents


def _evaluate(observations: list[dict], config: dict, start: datetime, scenario: str):
    split = iso_ms(start + WARMUP)
    history = [o for o in observations if o["ts"] <= split]
    window = [o for o in observations if o["ts"] > split]
    diagnostics = []
    alerts = run_suite(window, config, history=history, diagnostics=diagnostics)
    for alert in alerts:
        alert["alert_id"] = alert_id(alert)
    counts = Counter((a["source"], a["metric"], a["ts"]) for a in alerts)
    rows = []
    for o in observations:
        if scenario == "control" or o["ts"] > split:
            rows.append({k: o[k] for k in ("ts", "metric", "source", "symbol", "value")} | {
                "scenario": scenario, "alerts": counts[o["source"], o["metric"], o["ts"]]})
    for d in diagnostics:
        if scenario == "control" or d["ts"] > split:
            for source, detail in d["sources"].items():
                rows.append({"source": source, "symbol": SYMBOLS[source], "ts": d["ts"],
                             "metric": "source_trust_score", "value": detail["trust_score"],
                             "scenario": scenario, "alerts": 0})
    return rows, alerts, _diagnose(alerts, observations)


def _alg01(control: list[dict], affected: list[dict], start: datetime, config: dict) -> dict:
    """A/B offline. Chỉ dùng điểm đã báo trong quá khứ để thử lọc nền."""
    def detector():
        return next(d for name, d, _ in build_detectors(config) if name == "historical_bounds")

    split = iso_ms(start + WARMUP)
    history = [o for o in control if o["metric"] == DELAY and o["ts"] <= split]
    clean = [o for o in control if o["metric"] == DELAY and o["ts"] > split]
    fault = [o for o in affected if o["metric"] == DELAY
             and iso_ms(start + FAULT_START) < o["ts"] <= iso_ms(start + FAULT_END)]
    if not history or not clean or not fault:
        raise ValueError("insufficient delay data for ALG-01")
    first, last = iso_ms(start + 20 * BUCKET), iso_ms(start + 24 * BUCKET)
    prior = [dict(o, value=o["value"] - 3000) if first < o["ts"] <= last else o for o in history]
    past = [o for o in prior if o["ts"] <= first]
    flagged = {a.ts for a in detector().fit(past).detect([o for o in prior if o["ts"] > first])}

    def measure(train):
        fitted = detector().fit(train)
        bounds = fitted.get_bounds(history[0]["source"], history[0]["symbol"], DELAY)
        if bounds is None:
            raise ValueError("insufficient baseline to fit historical_bounds")
        return {"samples": len(train), "bounds_ms": list(bounds),
                "control_alerts": len(fitted.detect(clean)), "fault_alerts": len(fitted.detect(fault))}

    return {"control_points": len(clean), "fault_points": len(fault), "prior_flags": sorted(flagged),
            "original": measure(history), "contaminated": measure(prior),
            "exclude_prior_alerts": measure([o for o in prior if o["ts"] not in flagged])}


def evaluate(pack: Path) -> dict:
    manifest = _read_manifest(pack)
    start = utc(manifest["start"])
    checker = ContractChecker()
    config = load_config()
    coverage, control, cases = {}, {}, {}
    for source, entry in manifest["sources"].items():
        coverage[source], control[source], cases[source] = _source_cases(pack, entry, source, start, checker)
    original = [o for source in SYMBOLS for o in control[source]]
    rows, baseline, incidents = _evaluate(original, config, start, "control")
    existing = {a["alert_id"] for a in baseline}
    results, alg01 = {}, {}
    lo, hi = iso_ms(start + FAULT_START), iso_ms(start + FAULT_END)
    for source, variants in cases.items():
        for fault, (changed, n) in variants.items():
            label = f"{fault}.{source}"
            obs = [o for src in SYMBOLS for o in (changed if src == source else control[src])]
            derived, alerts, groups = _evaluate(obs, config, start, label)
            rows.extend(derived)
            delta = [a for a in alerts if a["alert_id"] not in existing]
            hits = [a for a in delta if a["source"] == source and a["symbol"] == SYMBOLS[source]
                    and (a["detector"], a["metric"]) == FAULTS[fault] and lo < a["ts"] <= hi]
            results[label] = {
                "changed_records": n, "expected": FAULTS[fault], "alerts": len(alerts),
                "delta_by_signal": dict(Counter(
                    f"{a['source']}.{a['detector']}.{a['metric']}" for a in delta
                )),
                "new_alerts": len(delta), "matches": len(hits), "first_match": hits[0]["ts"] if hits else None,
                "ambiguous": sum(a["evidence"].get("classification") == "ambiguous" for a in hits),
                "incidents": groups, "result": "PASS" if hits else "FAIL",
            }
            if fault == "FT06_clock_skew":
                alg01[source] = _alg01(control[source], changed, start, config)

    return {
        "dataset_profile": manifest["dataset_profile"], "snapshot_id": SNAPSHOT_ID,
        "provenance_sha256": manifest["provenance_sha256"], "index_sha256": manifest["index_sha256"],
        "manifest_sha256": file_hash(pack / "manifest.json"), "detectors_sha256": file_hash(CONFIG_PATH),
        "grouping_sha256": file_hash(GROUPING),
        "start": iso_ms(start), "end": iso_ms(start + 60 * BUCKET), "warmup_end": iso_ms(start + WARMUP),
        "clock": "event_time", "injection_clock": "original_ingest_time",
        "injection_window": [lo, hi], "intensity": 0.5, "seed": SEED, "coverage": coverage,
        "control_alerts": dict(Counter(f"{a['source']}.{a['metric']}" for a in baseline)),
        "control_incidents": incidents, "scenarios": results, "alg01": alg01,
        "rows": sorted(rows, key=lambda r: (r["ts"], r["scenario"], r["source"], r["metric"])),
    }


def summarize(report: dict) -> dict:
    """Bằng chứng có thể chia sẻ, không đính kèm chuỗi giá hoặc metric từng phút."""
    summary = {key: value for key, value in report.items() if key != "rows"}
    summary["metric_rows"] = len(report["rows"])
    summary["control"] = {}
    for source in SYMBOLS:
        series = {}
        for row in report["rows"]:
            if row["scenario"] == "control" and row["source"] == source:
                series.setdefault(row["metric"], []).append(row["value"])
        trades = series["trade_count_1m"]
        missing = sum(series["trade_id_gap_missing_1m"])
        summary["control"][source] = {
            "nonempty_minutes": sum(n > 0 for n in trades),
            "unique": int(sum(trades)), "missing_ids": int(missing),
            "duplicates": int(sum(series["trade_id_duplicate_count_1m"])),
            "out_of_order": int(sum(series["trade_id_out_of_order_count_1m"])),
            "contract_invalid": int(sum(series["contract_violation_count_1m"])),
            "null_price": int(sum(series["null_price_count_1m"])),
            **{metric: {"samples": len(values), "min": min(values), "max": max(values)}
               for metric, values in series.items()
               if metric in (DELAY, "last_live_trade_age_seconds", "source_trust_score")},
        }

    # Chấm rank 1 trên sự cố chứa cảnh báo khớp đầu tiên, chia điểm khi đồng hạng.
    summary["hybrid_hit_at_1"] = {}
    for scenario, data in report["scenarios"].items():
        source = scenario.rsplit(".", 1)[1]
        ts = data["first_match"]
        group = next((g for g in data["incidents"] if ts and source in g["sources"]
                      and g["start"] <= ts <= g["end"]), None)
        top = group["top"]["hybrid"] if group else []
        hit = 1 / len(top) if f"finobs:raw.{source}.trade" in top else 0.0
        summary["hybrid_hit_at_1"][scenario] = hit
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Offline event-time evaluation of the one-hour BTC pilot.")
    parser.add_argument("--pack", required=True, type=Path)
    args = parser.parse_args()
    path = ROOT / "reports" / "integration" / f"pilot-{args.pack.name}" / "historical.json"
    if path.exists():
        raise FileExistsError(path)
    report = evaluate(args.pack)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(report, stream, allow_nan=False, ensure_ascii=False, separators=(",", ":"))
    results = {name: r["result"] for name, r in report["scenarios"].items()}
    print(json.dumps({"rows": len(report["rows"]), "scenarios": results, "alg01": report["alg01"]}))
    return int("FAIL" in results.values())


if __name__ == "__main__":
    raise SystemExit(main())
