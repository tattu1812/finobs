"""Sinh FinObs-Bench Sprint 6 (EV-1): >= 100 kịch bản trên dữ liệu thật đã export.

Mỗi kịch bản sự cố = (loại lỗi x nguồn x tài sản x cường độ x thời điểm), tiêm vào gói ngày thật
``data/real/<ngày>`` (platform/batch/export_day.py) bằng ``inject_fault_window``. Kịch bản đối
chứng không tiêm gì: đo báo giả (M2) trên dữ liệu thật, kể cả lúc thị trường biến động.

Tách tuning / eval THEO THỜI GIAN (không theo ngẫu nhiên) để không rò rỉ: tuning dùng cửa sổ
17:10–19:30 UTC ngày 25/11, eval dùng 19:30–23:30 UTC cùng ngày, cộng các đối chứng ngày 26/11
(ngày đồng hồ máy thu lệch ~2 s: kiểm detector có báo giả khi đồng hồ sai không). Khi có đủ
14 ngày: tuning = ngày 1–7, eval = ngày 8–14 (chỉ cần đổi DAYS/SLOTS bên dưới).

    python evaluation/bench/generate_scenarios.py            # ghi evaluation/scenarios/generated/
    python evaluation/scenarios/validate.py --in evaluation/scenarios/generated
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

OUT_DIR = ROOT / "evaluation" / "scenarios" / "generated"
SPLIT_PATH = ROOT / "evaluation" / "bench" / "benchmark_split_s6.yaml"
SOURCES = ("binance", "coinbase", "kraken")
ASSETS = ("BTC", "ETH", "SOL", "XRP", "ADA", "DOGE")  # có ở cả 3 sàn (config/symbols.json)
WINDOW_S = 1800
FIRST_ID = 200
PER_FAULT = 10
EVAL_PER_FAULT = 4

DAY = "2026-11-25"
SLOTS = {  # (ngày, giờ bắt đầu đầu tiên, giờ kết thúc cuối cùng) — mốc là window.start
    # 17:10: đồng hồ máy thu nhảy -0,5..+3 s trong 15:01–16:12 (ops log NTP); tránh cả 45' khởi động.
    "tuning": (DAY, "17:10", "19:00"),
    "eval": (DAY, "19:30", "23:00"),
}
STRESS_DAY = ("2026-11-26", "08:20", "10:30")  # đối chứng trên ngày lệch đồng hồ (chỉ eval)

# loại lỗi -> (tên ngắn, thời lượng s, cường độ nhẹ/nặng, metric kỳ vọng, chiều, thành phần, giải thích)
FAULTS = {
    "FT01_stale_feed": ("stale", 300, (1.0, 1.0), "trade_count_1m", "down",
                        "kết nối WebSocket {src}", "Feed {sym} của {src} ngừng phát, bảng phía sau cũ dần."),
    "FT02_volume_loss": ("volloss", 600, (0.3, 0.8), "trade_id_gap_missing_1m", "up",
                         "adapter {src}", "Mất ngẫu nhiên một phần trade {sym}: trade ID nhảy cóc, khối lượng hụt."),
    "FT03_duplicate_events": ("dup", 300, (0.2, 0.6), "trade_id_duplicate_count_1m", "up",
                              "producer {src}", "Bản ghi {sym} bị gửi lặp (retry không idempotent)."),
    "FT04_history_replay": ("replay", 300, (0.4, 1.0), "trade_id_duplicate_count_1m", "up",
                            "producer {src}", "Trade cũ của {sym} bị phát lại sau khi kết nối lại."),
    "FT05_late_out_of_order": ("late", 600, (0.5, 1.0), "ingest_delay_p95_ms", "up",
                               "mạng / hàng đợi {src}", "Bản ghi {sym} đến trễ vài giây và đảo thứ tự."),
    "FT06_clock_skew": ("skew", 600, (1.0, 1.0), "ingest_delay_p95_ms", "down",
                        "đồng hồ máy thu {src}", "Đồng hồ máy thu lùi 3 s khi nhận {sym}: độ trễ âm."),
    "FT07_schema_drift": ("schema", 300, (1.0, 1.0), "contract_violation_count_1m", "up",
                          "adapter {src}", "Trường giá của {sym} bị đổi tên, vi phạm data contract."),
    "FT08_type_precision": ("precision", 300, (1.0, 1.0), "contract_violation_count_1m", "up",
                            "bộ parse giá {src}", "Giá {sym} sai định dạng (số chữ số thập phân, mũ, kiểu số)."),
    "FT09_value_anomaly": ("x1000", 180, (1.0, 1.0), "close_price", "up",
                           "bộ parse giá {src}", "Giá {sym} bị nhân 1000 (sai đơn vị), lệch hẳn các sàn khác."),
    "FT10_cross_source_mismatch": ("mismatch", 900, (0.2, 0.4), "close_price", "shift",
                                   "ánh xạ tỷ giá {src}", "Giá {sym} trượt đều vài phần trăm so với các sàn khác."),
    "FT12_null_spike": ("null", 300, (1.0, 1.0), "null_price_count_1m", "up",
                        "adapter {src}", "Giá {sym} rỗng (null) hàng loạt."),
}


def native_symbols() -> dict[str, dict[str, str]]:
    from observability.detectors.cross_source import base_asset

    cfg = json.loads((ROOT / "config" / "symbols.json").read_text(encoding="utf-8"))
    return {src: {base_asset(s): s for s in cfg[src]} for src in SOURCES}


def _slot_times(day: str, first: str, last: str, n: int, rng: random.Random) -> list[datetime]:
    lo = datetime.fromisoformat(f"{day}T{first}:00+00:00")
    hi = datetime.fromisoformat(f"{day}T{last}:00+00:00")
    span = int((hi - lo).total_seconds() // 60)
    return [lo + timedelta(minutes=rng.randrange(0, span + 1)) for _ in range(n)]


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def incident(sid: int, fault: str, src: str, asset: str, native: str, start: datetime,
             intensity: float, heavy: bool, split: str, seed: int) -> dict:
    short, dur, _, metric, direction, component, explanation = FAULTS[fault]
    offset = 600  # 10 phút đầu cửa sổ sạch để thấy rõ ranh giới
    name = f"S{sid:03d}_{src}_{short}_{asset.lower()}"
    return {
        "scenario_version": 2,
        "id": name,
        "title": f"{src} {native}: {fault} ({'nặng' if heavy else 'nhẹ'}, {dur // 60} phút) trên dữ liệu thật",
        "fault_type": fault,
        "severity": "high" if heavy else "medium",
        "description": f"Sinh tự động (Sprint 6). {explanation.format(src=src, sym=native)} "
                       f"Tiêm vào gói ngày thật {start:%Y-%m-%d}, cường độ {intensity}.",
        "tags": ["sprint6", "generated", "real_data", split, src, short],
        "input": {
            "mode": "replay",
            "dataset": f"data/real/{start:%Y-%m-%d}",
            "sources": [src],
            "symbols": [native],
            "window": {"start": _iso(start), "end": _iso(start + timedelta(seconds=WINDOW_S))},
            "seed": seed,
        },
        "injection": {
            "injector": "inject_fault_window",
            "target": {"layer": "source", "asset": f"finobs:raw.{src}.trade", "source": src, "symbols": [native]},
            "start_offset_s": offset,
            "duration_s": dur,
            "params": {"fault_type": fault, "intensity": intensity},
        },
        "ground_truth": {
            "is_incident": True,
            "fault_type": fault,
            "start_offset_s": offset,
            "end_offset_s": offset + dur,
            "root_cause": {
                "asset": f"finobs:raw.{src}.trade",
                "component": component.format(src=src),
                "explanation": explanation.format(src=src, sym=native),
            },
            "affected_assets": [f"finobs:raw.{src}.trade", "finobs:silver.trades"],
            "expected_signals": [{"metric": metric, "group": {"source": src}, "direction": direction}],
        },
        "evaluation": {
            "detect_within_s": 300,
            "diagnose_within_s": 300,
            "rca_top_k": 3,
            "metrics": ["MTTD", "MTTDiag", "precision", "recall", "AC@k"],
        },
    }


def control(sid: int, src: str, asset: str, native: str, start: datetime, split: str, seed: int, note: str) -> dict:
    name = f"S{sid:03d}_control_{src}_{asset.lower()}"
    return {
        "scenario_version": 2,
        "id": name,
        "title": f"Đối chứng {src} {native} lúc {start:%Y-%m-%d %H:%M} (không tiêm lỗi)",
        "fault_type": "FT09_value_anomaly",
        "severity": "low",
        "description": f"Sinh tự động (Sprint 6). Cửa sổ dữ liệu thật không tiêm lỗi: {note}",
        "tags": ["sprint6", "generated", "real_data", "control", split, src],
        "input": {
            "mode": "replay",
            "dataset": f"data/real/{start:%Y-%m-%d}",
            "sources": [src],
            "symbols": [native],
            "window": {"start": _iso(start), "end": _iso(start + timedelta(seconds=WINDOW_S))},
            "seed": seed,
        },
        "injection": None,
        "ground_truth": {
            "is_incident": False,
            "must_not_alert": [{"metric": "close_price", "group": {"source": src},
                                "note": "Biến động thị trường hợp lệ không được báo động"}],
        },
        "evaluation": {"metrics": ["false_positive_count"]},
    }


def generate(seed: int = 6) -> tuple[list[dict], dict[str, list[str]]]:
    rng = random.Random(seed)
    natives = native_symbols()
    scenarios, split = [], {"tuning": [], "eval": []}
    sid = FIRST_ID
    for f_idx, fault in enumerate(FAULTS):
        light, heavy = FAULTS[fault][2]
        times = {
            "tuning": _slot_times(*SLOTS["tuning"], PER_FAULT - EVAL_PER_FAULT, rng),
            "eval": _slot_times(*SLOTS["eval"], EVAL_PER_FAULT, rng),
        }
        for i in range(PER_FAULT):
            which = "tuning" if i < PER_FAULT - EVAL_PER_FAULT else "eval"
            start = times[which].pop(0)
            src = SOURCES[(i + f_idx) % 3]
            asset = ASSETS[(i * 5 + f_idx) % len(ASSETS)]
            is_heavy = i % 2 == 1
            doc = incident(sid, fault, src, asset, natives[src][asset], start,
                           heavy if is_heavy else light, is_heavy, which, seed=sid)
            scenarios.append(doc)
            split[which].append(doc["id"])
            sid += 1
    for which, n in (("tuning", 8), ("eval", 8)):
        for k, start in enumerate(_slot_times(*SLOTS[which], n, rng)):
            src, asset = SOURCES[k % 3], ASSETS[(k * 7 + 1) % len(ASSETS)]
            doc = control(sid, src, asset, natives[src][asset], start, which, sid, "giờ giao dịch bình thường")
            scenarios.append(doc)
            split[which].append(doc["id"])
            sid += 1
    for k, start in enumerate(_slot_times(*STRESS_DAY, 6, rng)):
        src, asset = SOURCES[k % 3], ASSETS[k % len(ASSETS)]
        doc = control(sid, src, asset, natives[src][asset], start, "eval", sid,
                      "ngày 26/11, đồng hồ máy thu lệch ~2 s (kiểm báo giả do đồng hồ)")
        doc["tags"].append("clock_skewed_day")
        scenarios.append(doc)
        split["eval"].append(doc["id"])
        sid += 1
    return scenarios, split


def write(scenarios: list[dict], split: dict, out_dir: Path = OUT_DIR, split_path: Path = SPLIT_PATH) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("S*.yaml"):
        old.unlink()
    for doc in scenarios:
        (out_dir / f"{doc['id']}.yaml").write_text(
            "# Sinh tự động bởi evaluation/bench/generate_scenarios.py — đừng sửa tay.\n"
            + yaml.safe_dump(doc, allow_unicode=True, sort_keys=False, width=110),
            encoding="utf-8")
    header = ("# Tách tuning/eval của FinObs-Bench Sprint 6 (sinh bởi generate_scenarios.py).\n"
              "# Tách THEO THỜI GIAN: tuning = 25/11 17:10–19:30 UTC; eval = 25/11 19:30–23:30 UTC\n"
              "# + đối chứng 26/11 (đồng hồ lệch). Chỉ tune trên tuning; eval chỉ để báo cáo.\n")
    split_path.write_text(header + yaml.safe_dump(split, sort_keys=False), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", type=int, default=6)
    args = ap.parse_args(argv)
    scenarios, split = generate(args.seed)
    write(scenarios, split)
    n_inc = sum(1 for s in scenarios if s["ground_truth"]["is_incident"])
    print(f"{len(scenarios)} kịch bản ({n_inc} sự cố, {len(scenarios) - n_inc} đối chứng); "
          f"tuning {len(split['tuning'])}, eval {len(split['eval'])} "
          f"({100 * len(split['eval']) / len(scenarios):.0f}%) -> {OUT_DIR.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
