"""Pilot DỮ LIỆU THẬT 1 giờ trên stack TEST ``finobs-it`` — từng bước, người dùng chạy và duyệt từng bước.

    plan       chỉ đọc active index: số file/bản ghi/dung lượng của cửa sổ; in lệnh chuyển đổi (KHÔNG chạy)
    verify     gói đã chuyển đổi (bronze_convert): SHA-256 từng file khớp manifest, contract từng bản ghi,
               trùng event_id, và ĐÁP ÁN ĐỘC LẬP Bronze/Silver/Gold (cùng hàm với golden: synthetic.expected_layers)
    replay     phát gói vào Kafka TEST (topic synth.<nguồn>.trade) — bắt buộc --confirm-real-data
    reconcile  đối soát Kafka -> Bronze (theo offset của đúng lần phát) -> Silver -> Gold với đáp án của verify

Không có bước nào tự gọi bước sau. Không ghi vào thư mục dữ liệu thật; gói và báo cáo nằm trong repo
(``data/pilot/`` bị gitignore, ``reports/integration/``). Xem docs/integration/real-data-pilot-1h.md.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import shutil
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for extra in (ROOT, ROOT / "platform" / "ingest"):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

REPORTS = ROOT / "reports" / "integration"
NS = "synth"


def utc(text: str) -> datetime:
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("cần mốc có múi giờ (vd. 2026-12-05T11:00:00Z)")
    return dt.astimezone(timezone.utc)


def _stamp(start: datetime) -> str:
    return start.strftime("%Y%m%dT%H%MZ")


# ---------------------------------------------------------------------- plan
def plan(provenance: Path, start: datetime, end: datetime, binance: list[str], coinbase: list[str],
         out_dir: Path) -> dict:
    from evaluation.bench import bronze_convert as cv

    profile = cv.load_profile(provenance)  # chỉ profile đã đăng ký
    prov = json.loads(provenance.read_text(encoding="utf-8"))
    index = provenance.parent / prov["index_file"]
    if cv.file_hash(index) != profile["index_sha256"]:
        raise ValueError("index không khớp checksum trong provenance")
    selected = cv.select(index, start, end, {"binance", "coinbase"})
    by_source = Counter()
    size = Counter()
    for row in selected.values():
        by_source[row["source"]] += int(row["record_count"])
        size[row["source"]] += int(row["file_size_in_bytes"])
    pack = out_dir / f"{_stamp(start)}-{profile['name']}"
    free = shutil.disk_usage(out_dir if out_dir.exists() else ROOT).free
    source = "<THƯ MỤC CHỨA trades_raw>" if profile["kind"] == "directory" else "<FILE TAR>"
    cmd = (f".venv-it\\Scripts\\python -m evaluation.bench.bronze_convert --archive {source} "
           f"--index {index} --provenance {provenance} --output {pack} "
           f"--start {start.isoformat().replace('+00:00', 'Z')} --end {end.isoformat().replace('+00:00', 'Z')} "
           + " ".join(f"--binance-symbol {s}" for s in binance) + " "
           + " ".join(f"--coinbase-symbol {s}" for s in coinbase))
    result = {
        "profile": profile["name"], "profile_kind": profile["kind"], "window": [start.isoformat(), end.isoformat()],
        "files_selected": len(selected), "records_all_symbols_by_source": dict(by_source),
        "bytes_by_source": dict(size), "symbols": {"binance": binance, "coinbase": coinbase},
        "pack": str(pack), "disk_free_gb": round(free / 1024 ** 3, 1),
        "note": ("Số bản ghi là của MỌI mã trong các file được chọn (theo manifest); gói chỉ giữ các mã chỉ định. "
                 "Profile 'directory' đọc đúng các file được chọn; profile 'archive' đọc tuần tự cả TAR (~26 GB)."),
        "convert_command": cmd,
    }
    return result


# ---------------------------------------------------------------------- verify
def load_pack(pack: Path) -> tuple[dict, list[dict]]:
    from evaluation.bench.bronze_convert import file_hash

    manifest = json.loads((pack / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("classification") != "bronze_reconstructed_capture":
        raise ValueError("không phải gói bronze_convert")
    records = []
    for source, entry in manifest["sources"].items():
        path = pack / entry["file"]
        if file_hash(path) != entry["sha256"]:
            raise ValueError(f"SHA-256 không khớp manifest: {path.name}")
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            records += [json.loads(line) for line in fh if line.strip()]
    return manifest, records


def verify(pack: Path) -> dict:
    from sinks import ContractGate

    from tools.e2e.synthetic import expected_layers

    manifest, records = load_pack(pack)
    gate = ContractGate()
    invalid = [r.get("event_id") for r in records if gate.errors(r)]
    dup = sum(n - 1 for n in Counter(r["event_id"] for r in records).values() if n > 1)
    exp = expected_layers(records, gate)
    events = sorted(r["event_time"] for r in records)
    by_symbol = Counter((r["source"], r["symbol_native"]) for r in records)
    return {
        "pack": str(pack), "dataset_profile": manifest.get("dataset_profile"), "snapshot_id": manifest.get("snapshot_id"),
        "records": len(records), "by_symbol": {"|".join(k): v for k, v in sorted(by_symbol.items())},
        "contract_invalid": len(invalid), "contract_invalid_sample": invalid[:10], "duplicate_event_ids": dup,
        "event_time_range": [events[0], events[-1]] if events else None,
        "expected": {k: exp[k] for k in ("generated", "dlq", "bronze", "silver_late_dropped",
                                         "silver_duplicates_dropped", "silver", "gold_ohlcv_rows", "gold_spread_rows")},
    }


# ---------------------------------------------------------------------- replay
def replay(pack: Path, confirm: bool, run_dir: Path) -> dict:
    if not confirm:
        raise PermissionError("Bước này gửi DỮ LIỆU THẬT vào Kafka của stack test: chạy lại với --confirm-real-data "
                              "sau khi đã duyệt kết quả verify.")
    from tools.e2e import stack
    from tools.e2e.run_e2e import Env

    env = Env(run_dir)
    if stack.env().get("COMPOSE_PROJECT_NAME", "finobs-it") != "finobs-it":
        raise PermissionError("chỉ chạy trên stack finobs-it")
    before = env.watermarks()
    cmd = [sys.executable, str(ROOT / "infra" / "replay" / "replayer.py"), "--in", str(pack), "--namespace", NS,
           "--speed", "max", "--kafka", stack.urls()["kafka"]]
    proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace")
    after = env.watermarks()
    state = {"pack": str(pack), "before": before, "after": after, "returncode": proc.returncode,
             "stdout_tail": proc.stdout[-3000:], "stderr_tail": proc.stderr[-3000:],
             "replayed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    (run_dir / "replay-state.json").write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")
    if proc.returncode != 0:
        raise RuntimeError(f"replayer lỗi ({proc.returncode}): {proc.stderr[-1500:]}")
    return state


# ---------------------------------------------------------------------- reconcile
def reconcile(run_dir: Path, wait_s: int) -> dict:
    from tools.e2e.run_e2e import NS as E2E_NS, Env, delta, offsets_filter, poll, tsql

    state = json.loads((run_dir / "replay-state.json").read_text(encoding="utf-8"))
    expected = json.loads((run_dir / "verify.json").read_text(encoding="utf-8"))
    exp = expected["expected"]
    env = Env(run_dir)
    published = delta(state["before"], state["after"])
    kafka_valid = sum(v for t, v in published.items() if t != f"{E2E_NS}.dlq")
    flt = offsets_filter(state["before"], state["after"])
    ok_b, bronze, _ = poll(lambda: env.q1(f"SELECT count(*) FROM iceberg.bronze.trades_raw WHERE {flt}", 0),
                           lambda n: n == exp["bronze"], wait_s, 15, "pilot bronze")
    lo, hi = expected["event_time_range"]
    symbols = [k.split("|") for k in expected["by_symbol"]]
    sym_sql = " OR ".join(f"(source = '{s}' AND symbol = '{n}')" for s, n in symbols)
    lo_dt = datetime.fromisoformat(lo.replace("Z", "+00:00"))
    hi_dt = datetime.fromisoformat(hi.replace("Z", "+00:00"))
    silver_sql = (f"SELECT count(*) FROM iceberg.silver.trades WHERE ({sym_sql}) "
                  f"AND event_ts >= {tsql(lo_dt)} AND event_ts <= {tsql(hi_dt)}")
    ok_s, silver, _ = poll(lambda: env.q1(silver_sql, 0), lambda n: n == exp["silver"], wait_s, 15, "pilot silver")
    std = sorted({_std(n) for _s, n in symbols})
    gold_sql = (f"SELECT count(*) FROM iceberg.gold.ohlcv_1m WHERE symbol_std IN ({', '.join(repr(x) for x in std)}) "
                f"AND source IN ('binance', 'coinbase') AND minute >= {tsql(lo_dt.replace(second=0, microsecond=0))} "
                f"AND minute <= {tsql(hi_dt)}")
    ok_g, gold, _ = poll(lambda: env.q1(gold_sql, 0), lambda n: n == exp["gold_ohlcv_rows"], wait_s, 15, "pilot gold")
    rows = [
        ("Kafka (hợp lệ, không DLQ)", exp["bronze"], kafka_valid),
        ("DLQ", exp["dlq"], published.get(f"{E2E_NS}.dlq", 0)),
        ("Bronze (offset của lần phát)", exp["bronze"], bronze),
        ("Silver", exp["silver"], silver),
        ("Gold OHLCV", exp["gold_ohlcv_rows"], gold),
    ]
    result = {"rows": [{"layer": a, "expected": b, "actual": c, "result": "PASS" if b == c else "FAIL"}
                       for a, b, c in rows],
              "bronze_reached": ok_b, "silver_reached": ok_s, "gold_reached": ok_g}
    result["status"] = "PASS" if all(r["result"] == "PASS" for r in result["rows"]) else "FAIL"
    return result


def _std(native: str) -> str:
    for quote in ("USDT", "USDC", "USD"):
        if native.endswith(quote) and "-" not in native:
            return f"{native[:-len(quote)]}/USD"
    base, _, _quote = native.partition("-")
    return f"{base}/USD"


# ---------------------------------------------------------------------- CLI
def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--provenance", type=Path, required=True)
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--binance-symbol", action="append", default=None)
    p.add_argument("--coinbase-symbol", action="append", default=None)
    p.add_argument("--out-dir", type=Path, default=ROOT / "data" / "pilot")
    v = sub.add_parser("verify")
    v.add_argument("--pack", type=Path, required=True)
    r = sub.add_parser("replay")
    r.add_argument("--pack", type=Path, required=True)
    r.add_argument("--confirm-real-data", action="store_true")
    c = sub.add_parser("reconcile")
    c.add_argument("--pack", type=Path, required=True)
    c.add_argument("--wait-s", type=int, default=900)
    args = ap.parse_args(argv)

    if args.cmd == "plan":
        start, end = utc(args.start), utc(args.end)
        res = plan(args.provenance, start, end, args.binance_symbol or ["BTCUSDT"],
                   args.coinbase_symbol or ["BTC-USD"], args.out_dir)
        out = REPORTS / f"pilot-{_stamp(start)}" / "plan.json"
    else:
        run_dir = REPORTS / f"pilot-{args.pack.name}"
        run_dir.mkdir(parents=True, exist_ok=True)
        if args.cmd == "verify":
            res = verify(args.pack)
            out = run_dir / "verify.json"
        elif args.cmd == "replay":
            res = replay(args.pack, args.confirm_real_data, run_dir)
            out = run_dir / "replay-state.json"
        else:
            res = reconcile(run_dir, args.wait_s)
            out = run_dir / "reconcile.json"
            with (run_dir / "reconcile.csv").open("w", newline="", encoding="utf-8") as fh:
                w = csv.DictWriter(fh, fieldnames=["layer", "expected", "actual", "result"])
                w.writeheader()
                w.writerows(res["rows"])
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(res, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    print(json.dumps(res, indent=2, ensure_ascii=False, default=str)[:4000])
    print(f"-> {out}")
    return 0 if res.get("status", "PASS") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
