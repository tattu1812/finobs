"""Tune tham số detector CHỈ trên tập tuning, rồi đóng băng (OB-3, Sprint 6).

Coordinate descent trên lưới tham số nhỏ: mỗi lượt đổi một tham số, giữ các tham số khác, chọn giá
trị tối đa hoá

    J = số sự cố tuning phát hiện được - FP_WEIGHT x số kịch bản tuning có báo giả

(FP_WEIGHT = 1: một báo giả "đắt" bằng một lần bỏ sót, vì mục tiêu M2 là <= 1 báo giả / ngày).
Dùng observation đã cache bởi run_sprint6_eval.py (không đọc lại dữ liệu thô), nên mỗi lần thử
chỉ chạy lại detector.

Kết quả: ghi ``config/detectors.yaml`` với ``frozen: true`` và ``reports/sprint6/tuning.md``.
Tập eval KHÔNG được đọc ở đây.

    python evaluation/bench/tune_detectors.py
"""

from __future__ import annotations

import argparse
import copy
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from evaluation.bench.run_sprint6_eval import CACHE_DIR, evaluate, load_scenarios, prepared_cached  # noqa: E402
from observability.detectors.features import ContractChecker  # noqa: E402
from observability.detectors.suite import CONFIG_PATH, load_config  # noqa: E402

FP_WEIGHT = 1.0

# (đường dẫn trong config, các giá trị thử)
GRID = [
    (("zscore_single", "threshold"), [3.0, 3.5, 4.5, 6.0, 8.0, 12.0]),
    (("zscore_single", "window"), [20, 30, 60]),
    # Trên dữ liệu thật 25/11 gần như mọi báo giả chưa tune đến từ z-score trên độ trễ ingest (jitter
    # mạng); cho phép bỏ metric đó và để tuning cân với việc bắt FT05/FT06.
    (("zscore_single", "metrics"), [["trade_count_1m", "ingest_delay_p95_ms"], ["trade_count_1m"]]),
    (("cross_source_c1", "level_threshold_bps"), [50.0, 100.0, 150.0, 300.0]),
    (("cross_source_c1", "return_threshold_bps"), [25.0, 40.0, 80.0, 150.0]),
    (("cross_source_c1", "k_mad"), [6.0, 8.0, 12.0]),
    (("historical_bounds", "enabled"), [False, True]),
    (("historical_bounds", "margin_factor"), [0.25, 0.5, 1.0]),
    (("rules", "trade_id_gap_missing_1m"), [0, 20, 50, 200, 1000]),
    (("rules", "last_live_trade_age_seconds"), [60, 120, 180, 300, 600]),
    (("rules", "trade_id_duplicate_count_1m"), [0, 5, 20]),
    (("rules", "trade_id_out_of_order_count_1m"), [0, 5, 20]),
]


def get_param(cfg: dict, path: tuple[str, str]):
    section, key = path
    if section == "rules":
        return next(r["threshold"] for r in cfg["rules"] if r["metric"] == key)
    return cfg[section][key]


def set_param(cfg: dict, path: tuple[str, str], value) -> dict:
    out = copy.deepcopy(cfg)
    section, key = path
    if section == "rules":
        for rule in out["rules"]:
            if rule["metric"] == key:
                rule["threshold"] = value
    else:
        out[section][key] = value
    return out


def score(prepared: list[dict], cfg: dict) -> tuple[float, int, int, int]:
    detected = false_scen = 0
    incidents = sum(1 for p in prepared if p["is_incident"])
    for p in prepared:
        row = evaluate(p, cfg)["row"]
        detected += bool(row["is_incident"] and row["detected"])
        false_scen += bool(row["false_alert_minutes"])
    return detected - FP_WEIGHT * false_scen, detected, false_scen, incidents


def tune(prepared: list[dict], cfg: dict, passes: int = 2) -> tuple[dict, list[dict]]:
    best = copy.deepcopy(cfg)
    best_score = score(prepared, best)
    log = [{"step": "start", "J": best_score[0], "detected": best_score[1], "false_scenarios": best_score[2]}]
    for p in range(passes):
        changed = False
        for path, values in GRID:
            current = get_param(best, path)
            for value in values:
                if value == current:
                    continue
                cand = set_param(best, path, value)
                s = score(prepared, cand)
                if s[0] > best_score[0]:
                    best, best_score, changed = cand, s, True
                    log.append({"step": f"pass{p + 1}", "param": ".".join(path), "value": value,
                                "J": s[0], "detected": s[1], "false_scenarios": s[2]})
            print(f"pass {p + 1} {'.'.join(path)} = {get_param(best, path)}  J={best_score[0]} "
                  f"(phát hiện {best_score[1]}/{best_score[3]}, kịch bản có báo giả {best_score[2]})", flush=True)
        if not changed:
            break
    return best, log


HEADER = """# Cấu hình detector (OB). Sprint 5: hai baseline. Sprint 6: thêm C1 đối chứng chéo, luật ngưỡng,
# chiều cảnh báo theo metric. Dùng chung cho service detector-runner và bench offline
# (observability/detectors/suite.py).
#
# ĐÃ ĐÓNG BĂNG bởi evaluation/bench/tune_detectors.py: tham số chỉ được chọn trên tập TUNING
# (evaluation/bench/benchmark_split_s6.yaml). Mọi thay đổi sau ngày đóng băng phải ghi lý do trong
# docs/sprint6/summary.md và chạy lại toàn bộ eval. Báo cáo tuning: reports/sprint6/tuning.md.
"""


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", default=str(ROOT / "data" / "real"))
    ap.add_argument("--passes", type=int, default=2)
    ap.add_argument("--out", default=str(ROOT / "reports" / "sprint6"))
    ap.add_argument("--no-write-config", action="store_true")
    args = ap.parse_args(argv)

    checker = ContractChecker()
    prepared = [prepared_cached(doc, Path(args.data), checker, CACHE_DIR) for _, doc in load_scenarios("tuning")]
    start_cfg = load_config()
    best, log = tune(prepared, start_cfg, args.passes)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    best.update({"frozen": True, "frozen_at": now,
                 "tuned_on": f"benchmark_split_s6.yaml: tuning ({len(prepared)} kịch bản), J = phát hiện - "
                             f"{FP_WEIGHT:g} x kịch bản có báo giả"})
    if not args.no_write_config:
        CONFIG_PATH.write_text(HEADER + yaml.safe_dump(best, allow_unicode=True, sort_keys=False), encoding="utf-8")

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    lines = ["# Tuning detector — Sprint 6 (chỉ tập tuning)", "",
             f"- Kịch bản tuning: **{len(prepared)}** ({sum(p['is_incident'] for p in prepared)} sự cố)",
             f"- Hàm mục tiêu: J = số sự cố phát hiện được − {FP_WEIGHT:g} × số kịch bản có báo giả",
             f"- Đóng băng lúc: {now}", "", "| Bước | Tham số | Giá trị | J | Phát hiện | Kịch bản có báo giả |",
             "|---|---|---|---|---|---|"]
    for entry in log:
        lines.append(f"| {entry['step']} | {entry.get('param', '—')} | {entry.get('value', '—')} | {entry['J']:g} | "
                     f"{entry['detected']} | {entry['false_scenarios']} |")
    lines += ["", "Tham số cuối cùng: xem `config/detectors.yaml`.", ""]
    (out / "tuning.md").write_text("\n".join(lines), encoding="utf-8")
    (out / "tuning_log.json").write_text(json.dumps(log, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(log[-1], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
