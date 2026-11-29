"""Thử khả năng mở rộng bằng replay (PL-6, Sprint 6) — CHỈ chạy trên máy không thu dữ liệu.

Với mỗi số mã (10 -> 100 -> 500, nhân bản mã tổng hợp SYNTHxxx từ dữ liệu thật):
  1. replay ở tốc độ tối đa vào DryRunSink (không gửi Kafka): throughput, RAM đỉnh, CPU;
  2. dựng metric phút + chạy bộ detector Sprint 6 trên cùng dữ liệu: thời gian xử lý mỗi phút dữ
     liệu. detector-runner chạy mỗi 60 s, nên "giây xử lý / phút dữ liệu" phải << 60.

Không đo được độ trễ Kafka -> bronze ở đây (cần stack đầy đủ và không được chạy trên máy đang thu);
ghi rõ trong báo cáo.

    python infra/replay/scalability.py --input data/real/2026-11-25 --minutes 10 --out reports/sprint6
"""

from __future__ import annotations

import argparse
import gzip
import json
import sys
import time
import tracemalloc
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from infra.replay.replayer import DryRunSink, ReplayConfig, _expand_symbols, load_raw_records, replay_records  # noqa: E402
from observability.detectors.features import parse_ts, records_to_observations  # noqa: E402
from observability.detectors.suite import load_config, run_suite  # noqa: E402


def load_minutes(path: Path, minutes: int, start: str | None) -> list[dict]:
    """Lấy `minutes` phút đầu tiên (hoặc từ `start`) của gói ngày/thư mục raw."""
    if path.is_dir() and (path / "manifest.json").is_file():
        # Gói ngày: đọc LUỒNG và chỉ giữ khoảng cần đo (cả ngày ~6,6 triệu bản ghi không vừa RAM).
        if not start:
            raise SystemExit("gói ngày cần --start (vd. 2026-11-25T20:00:00.000Z)")
        t0 = parse_ts(start)
        t1 = t0 + timedelta(minutes=minutes)
        out = []
        for f in sorted(path.glob("*.jsonl.gz")):
            with gzip.open(f, "rt", encoding="utf-8") as fh:
                for line in fh:
                    rec = json.loads(line)
                    if t0 <= parse_ts(rec["ingest_time"]) < t1:
                        out.append(rec)
        return out
    records = load_raw_records(path)
    if not records:
        return []
    t0 = parse_ts(start) if start else min(parse_ts(r["ingest_time"]) for r in records)
    t1 = t0 + timedelta(minutes=minutes)
    return [r for r in records if t0 <= parse_ts(r["ingest_time"]) < t1]


def measure(records: list[dict], num_symbols: int, minutes: int, config: dict) -> dict:
    res = replay_records(records, ReplayConfig(namespace="replay", speed=0.0, num_symbols=num_symbols, seed=6),
                         DryRunSink())
    expanded, _ = _expand_symbols(records, num_symbols, 6)
    tracemalloc.start()
    t0 = time.perf_counter()
    obs = records_to_observations(expanded)
    t_feat = time.perf_counter() - t0
    ts_sorted = sorted({o["ts"] for o in obs})
    cut = ts_sorted[len(ts_sorted) // 2] if ts_sorted else ""
    t1 = time.perf_counter()
    alerts = run_suite([o for o in obs if o["ts"] > cut], config, history=[o for o in obs if o["ts"] <= cut])
    t_det = time.perf_counter() - t1
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    m = res.metrics
    return {
        "symbols": num_symbols, "events": m.emitted_events, "replay_eps": round(m.throughput_eps),
        "replay_peak_ram_mb": round(m.peak_ram_mb, 1), "observations": len(obs), "alerts": len(alerts),
        "features_s": round(t_feat, 2), "detectors_s": round(t_det, 2),
        "processing_s_per_data_minute": round((t_feat + t_det) / max(minutes, 1), 3),
        "detector_peak_ram_mb": round(peak / 1e6, 1),
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", default=str(ROOT / "tests" / "fixtures" / "raw"))
    ap.add_argument("--minutes", type=int, default=10)
    ap.add_argument("--start", default=None, help="ISO, mặc định phút đầu tiên của dữ liệu")
    ap.add_argument("--symbols", default="10,100,500")
    ap.add_argument("--out", default=str(ROOT / "reports" / "sprint6"))
    args = ap.parse_args(argv)

    records = load_minutes(Path(args.input), args.minutes, args.start)
    config = load_config()
    rows = []
    for n in [int(x) for x in args.symbols.split(",")]:
        row = measure(records, n, args.minutes, config)
        rows.append(row)
        print(json.dumps(row, ensure_ascii=False), flush=True)

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    lines = [
        "# Thử khả năng mở rộng bằng replay — Sprint 6 (PL-6)", "",
        f"- Dữ liệu: `{Path(args.input).as_posix()}`, {args.minutes} phút, {len(records)} bản ghi gốc; mã thêm là "
        "bản sao tổng hợp (`SYNTHxxx`) của mã thật.",
        "- Replay vào `DryRunSink` (không Kafka), tốc độ tối đa, namespace `replay`.",
        "- \"Xử lý / phút dữ liệu\" = (dựng metric + chạy detector) / số phút dữ liệu; detector-runner chạy mỗi 60 s.",
        "- **Chưa đo**: độ trễ Kafka -> bronze (cần stack đầy đủ trên máy không thu dữ liệu).", "",
        "| Số mã | Sự kiện | Replay (sự kiện/s) | RAM replay (MB) | Observation | Xử lý / phút dữ liệu (s) | RAM detector (MB) |",
        "|---|---|---|---|---|---|---|",
    ]
    for r in rows:
        lines.append(f"| {r['symbols']} | {r['events']} | {r['replay_eps']} | {r['replay_peak_ram_mb']} | "
                     f"{r['observations']} | {r['processing_s_per_data_minute']} | {r['detector_peak_ram_mb']} |")
    (out / "scalability.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (out / "scalability.json").write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
