"""Pilot DỮ LIỆU THẬT 1 giờ trên stack TEST ``finobs-it`` — từng bước, người dùng chạy và duyệt từng bước.

    plan       chỉ đọc active index: số file/bản ghi/dung lượng của cửa sổ; in lệnh chuyển đổi (KHÔNG chạy)
    verify     gói đã chuyển đổi (bronze_convert): SHA-256 từng file khớp manifest, contract từng bản ghi,
               trùng event_id, và ĐÁP ÁN ĐỘC LẬP Bronze/Silver/Gold (cùng quy tắc với golden, kiểm chéo qua test)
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
import sqlite3
import sys
import tempfile
import time
from collections import Counter
from contextlib import closing, contextmanager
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
def iter_pack(pack: Path):
    """Đọc tuần tự, không giữ hàng trăm nghìn envelope JSON trên RAM."""
    from evaluation.bench.bronze_convert import file_hash

    manifest = json.loads((pack / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("classification") != "bronze_reconstructed_capture":
        raise ValueError("không phải gói bronze_convert")
    for source, entry in sorted(manifest["sources"].items()):
        path = pack / entry["file"]
        if path.name != f"{source}.jsonl.gz" or path.parent != pack or file_hash(path) != entry["sha256"]:
            raise ValueError(f"Tệp không khớp manifest: {path.name}")
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    yield json.loads(line)


def load_pack(pack: Path) -> tuple[dict, list[dict]]:
    """Giữ giao diện cho gói nhỏ. Pilot và verify dùng iter_pack để giới hạn RAM."""
    return json.loads((pack / "manifest.json").read_text(encoding="utf-8")), list(iter_pack(pack))


def verify(pack: Path) -> dict:
    from sinks import ContractGate

    from tools.e2e.synthetic import CRYPTO, symbol_std

    manifest = json.loads((pack / "manifest.json").read_text(encoding="utf-8"))
    gate = ContractGate()
    invalid, count, late, duplicates, crypto = 0, 0, 0, 0, 0
    sample, ids, keys = [], set(), set()
    by_symbol = Counter()
    minutes = {}
    lo = hi = None
    # Cùng quy tắc với expected_layers. real_audit kiểm độc lập từng giao dịch và giá trị Decimal.
    for r in iter_pack(pack):
        count += 1
        if gate.errors(r):
            invalid += 1
            if len(sample) < 10:
                sample.append(r.get("event_id"))
            continue
        pair = (r["source"], r["symbol_native"])
        by_symbol[pair] += 1
        event = r["event_time"]
        lo, hi = min(lo or event, event), max(hi or event, event)
        if r["event_id"] in ids:
            duplicates += 1
        ids.add(r["event_id"])
        if r["source"] not in CRYPTO:
            continue
        crypto += 1
        at = utc(event)
        if (utc(r["ingest_time"]) - at).total_seconds() > 600:
            late += 1
            continue
        key = (*pair, int(r["sequence"]))
        if key not in keys:
            keys.add(key)
            minute = (symbol_std(r["symbol_canonical"]), at.replace(second=0, microsecond=0))
            minutes.setdefault(minute, set()).add(r["source"])
    if not count:
        raise ValueError("Gói rỗng")
    return {
        "pack": str(pack), "dataset_profile": manifest.get("dataset_profile"), "snapshot_id": manifest.get("snapshot_id"),
        "records": count, "by_symbol": {"|".join(k): v for k, v in sorted(by_symbol.items())},
        "contract_invalid": invalid, "contract_invalid_sample": sample, "duplicate_event_ids": duplicates,
        "event_time_range": [lo, hi] if lo else None,
        "expected": {"generated": count, "dlq": invalid, "bronze": count - invalid,
                     "silver_late_dropped": late, "silver_duplicates_dropped": crypto - late - len(keys),
                     "silver": len(keys), "gold_ohlcv_rows": sum(map(len, minutes.values())),
                     "gold_spread_rows": sum(len(s) >= 2 for s in minutes.values())},
    }


# ---------------------------------------------------------------------- replay
@contextmanager
def ordered_pack(pack: Path, run_dir: Path):
    """Cùng thứ tự ổn định (event_time, sequence) như replayer, dùng đĩa thay cho danh sách JSON."""
    with tempfile.TemporaryDirectory(prefix="sort-", dir=run_dir) as folder:
        with closing(sqlite3.connect(Path(folder) / "replay.sqlite")) as db:
            db.execute("CREATE TABLE events (ts TEXT, seq INTEGER, payload BLOB)")
            db.executemany("INSERT INTO events VALUES (?, ?, ?)", (
                (r["event_time"], int(r["sequence"]), json.dumps(r, separators=(",", ":"), ensure_ascii=False))
                for r in iter_pack(pack)
            ))
            db.execute("CREATE INDEX by_time ON events (ts, seq)")
            db.commit()
            rows = db.execute("SELECT payload FROM events ORDER BY ts, seq, rowid")
            yield (json.loads(payload) for (payload,) in rows)


def check_baseline(pack: Path, env) -> dict:
    """Kiểm lại cả tệp và cửa sổ trước khi phát. Lỗi truy vấn không được coi là số 0."""
    from tools.e2e.real_audit import baseline, read_json, validate_pack

    previous = read_json(env.run_dir / "baseline.json")
    verified = read_json(env.run_dir / "verify.json")
    validate_pack(pack, verified)
    current = baseline(env, pack, verified)
    inputs = read_json(env.run_dir / "input.json")
    if inputs.get("status") != "PASS" or inputs.get("manifest_sha256") != current["manifest_sha256"]:
        raise PermissionError("Chưa đối chiếu đúng gói với các tệp Parquet nguồn")
    if current["status"] != "PASS" or any(previous.get(key) != json.loads(json.dumps(value))
                                          for key, value in current.items()):
        raise PermissionError("Gói, bảng Iceberg, cửa sổ dữ liệu hoặc watermark đã đổi sau baseline")
    return current["watermarks"]


def replay(pack: Path, confirm: bool, run_dir: Path) -> dict:
    if not confirm:
        raise PermissionError("Bước này gửi DỮ LIỆU THẬT vào Kafka của stack test: chạy lại với --confirm-real-data "
                              "sau khi đã duyệt kết quả verify.")
    from tools.e2e import stack
    from tools.e2e.run_e2e import Env

    env = Env(run_dir)
    if stack.env().get("COMPOSE_PROJECT_NAME") != "finobs-it":
        raise PermissionError("chỉ chạy trên stack finobs-it")
    # Từ chối nếu .env.it trỏ nhầm broker (ví dụ cổng của stack thật).
    mapped = stack.compose("port", "kafka", "9092", capture=True).stdout.strip()
    if not mapped or mapped.rsplit(":", 1)[-1] != env.u["kafka"].rsplit(":", 1)[-1]:
        raise PermissionError("broker không thuộc finobs-it")
    if (run_dir / "replay-state.json").exists():
        raise FileExistsError("Đã có replay-state.json, từ chối phát lại")
    from infra.replay.replayer import KafkaSink, topic_for_replay

    with ordered_pack(pack, run_dir) as records:
        before = check_baseline(pack, env)
        # Giữ dấu vết kể cả khi tiến trình gián đoạn giữa lúc ghi Kafka.
        with (run_dir / "replay-start.json").open("x", encoding="utf-8") as fh:
            json.dump({"before": before, "at": datetime.now(timezone.utc).isoformat()}, fh)
        sink = KafkaSink(env.u["kafka"], NS)
        started = time.monotonic()
        code = 1
        try:
            with closing(sink):
                for record in records:
                    sink.write(record, topic_for_replay(NS, record["source"]))
            code = 0
        finally:
            elapsed = time.monotonic() - started
            summary = {"namespace": NS, "kafka": sink.summary(),
                       "metrics": {"elapsed_seconds": elapsed, "throughput_eps": sink.delivered / elapsed}}
            state = {"pack": str(pack), "before": before, "after": env.watermarks(), "returncode": code,
                     "stdout_tail": json.dumps(summary), "stderr_tail": "",
                     "replayed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
            with (run_dir / "replay-state.json").open("x", encoding="utf-8") as fh:
                json.dump(state, fh, indent=2)
    return state


# ---------------------------------------------------------------------- reconcile
def reconcile(run_dir: Path, wait_s: int) -> dict:
    from tools.e2e.real_audit import event_window, window_where
    from tools.e2e.run_e2e import NS as E2E_NS, Env, delta, offsets_filter, poll

    state = json.loads((run_dir / "replay-state.json").read_text(encoding="utf-8"))
    expected = json.loads((run_dir / "verify.json").read_text(encoding="utf-8"))
    exp = expected["expected"]
    env = Env(run_dir)
    published = delta(state["before"], state["after"])
    if state["returncode"] != 0 or f"{E2E_NS}.dlq" not in published:
        raise ValueError("Replay chưa thành công hoặc thiếu watermark DLQ")
    kafka_valid = sum(v for t, v in published.items() if t != f"{E2E_NS}.dlq")
    flt = offsets_filter(state["before"], state["after"])
    ok_b, bronze, _ = poll(lambda: env.q1(f"SELECT count(*) FROM iceberg.bronze.trades_raw WHERE {flt}", 0),
                           lambda n: n == exp["bronze"], wait_s, 15, "pilot bronze")
    window = event_window(expected)
    silver_sql = f"SELECT count(*) FROM iceberg.silver.trades WHERE {window_where('silver', window)}"
    ok_s, silver, _ = poll(lambda: env.q1(silver_sql, 0), lambda n: n == exp["silver"], wait_s, 15, "pilot silver")
    # Đủ số phút vẫn có thể thiếu giao dịch của batch cuối. Spread commit sau OHLCV.
    gold_sql = (f"SELECT count(*) AS bars, sum(trade_count) AS trades FROM iceberg.gold.ohlcv_1m "
                f"WHERE {window_where('ohlcv', window)}")
    ok_g, gold, _ = poll(lambda: env.q(gold_sql)[0],
                         lambda g: g["bars"] == exp["gold_ohlcv_rows"] and g["trades"] == exp["silver"],
                         wait_s, 15, "pilot gold")
    if isinstance(gold, Exception):
        raise gold
    spread_sql = f"SELECT count(*) FROM iceberg.gold.cross_exchange_spread WHERE {window_where('spread', window)}"
    ok_x, spread, _ = poll(lambda: env.q1(spread_sql), lambda n: n == exp["gold_spread_rows"],
                           wait_s, 15, "pilot spread")
    rows = [
        ("Kafka (hợp lệ, không DLQ)", exp["bronze"], kafka_valid),
        ("DLQ", exp["dlq"], published.get(f"{E2E_NS}.dlq", 0)),
        ("Bronze (offset của lần phát)", exp["bronze"], bronze),
        ("Silver", exp["silver"], silver),
        ("Gold OHLCV", exp["gold_ohlcv_rows"], gold["bars"]),
        ("Gold trade_count", exp["silver"], gold["trades"]),
        ("Gold spread", exp["gold_spread_rows"], spread),
    ]
    result = {"rows": [{"layer": a, "expected": b, "actual": c, "result": "PASS" if b == c else "FAIL"}
                       for a, b, c in rows],
              "bronze_reached": ok_b, "silver_reached": ok_s, "gold_reached": ok_g, "spread_reached": ok_x}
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
            print(json.dumps({"returncode": res["returncode"], "replayed_at": res["replayed_at"]}))
            return 0
        else:
            res = reconcile(run_dir, args.wait_s)
            out = run_dir / "reconcile.json"
            with (run_dir / "reconcile.csv").open("x", newline="", encoding="utf-8") as fh:
                w = csv.DictWriter(fh, fieldnames=["layer", "expected", "actual", "result"])
                w.writeheader()
                w.writerows(res["rows"])
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("x", encoding="utf-8", newline="\n") as fh:
        json.dump(res, fh, indent=2, ensure_ascii=False, default=str)
    print(json.dumps(res, indent=2, ensure_ascii=False, default=str)[:4000])
    print(f"-> {out}")
    return 0 if res.get("status", "PASS") == "PASS" and not res.get("contract_invalid") else 1


if __name__ == "__main__":
    raise SystemExit(main())
