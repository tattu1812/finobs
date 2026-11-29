"""Đóng gói một ngày dữ liệu thật để replay và đánh giá offline (DE-3, Sprint 6).

Đọc file raw producer ghi (<raw>/<source>/<YYYY-MM-DD>/*.jsonl.gz), rồi ghi:

    <out>/<YYYY-MM-DD>/<source>.jsonl.gz    bản ghi raw_event đúng như producer nhận, giữ nguyên
                                             THỨ TỰ ĐẾN (thứ tự file rồi dòng). Mặc định GIỮ bản
                                             trùng tự nhiên (Coinbase gửi lại khi kết nối lại) để
                                             bench đo báo giả đúng thực tế; ``--dedupe`` để bỏ.
    <out>/<YYYY-MM-DD>/manifest.json         thống kê, khoảng trống, lệch đồng hồ, SHA-256

Mục đích: OB/EV/AI chạy thử nghiệm trên bản sao (replay namespace ``replay.*``), không bao giờ
chạm vào máy đang thu (quy tắc vàng Sprint 6). Định dạng giữ nguyên raw_event NDJSON để
``infra/replay/replayer.py`` và ``evaluation/bench/run_sprint6_eval.py`` đọc trực tiếp.

File gzip bị cụt (producer bị tắt cứng, máy mất điện) vẫn được đọc tới lần flush cuối; tên file
và số bản ghi cứu được ghi vào manifest. Ngày thiếu dữ liệu được gắn ``is_partial_day``.

    python platform/batch/export_day.py --raw /data/raw --date 2026-11-25 --out data/real
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import zlib
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

GAP_MINUTES = 5
CLOCK_SKEW_MS = 250.0
SOURCES = ("binance", "coinbase", "kraken", "vnstock")


def _parse_ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


def iter_salvaging(path: Path, info: dict):
    """Duyệt bản ghi của một file .jsonl.gz, dừng êm ở chỗ hỏng; cập nhật ``info`` tại chỗ.
    Dạng generator: một ngày ~5 triệu bản ghi không được nằm hết trong RAM (bản đầu dùng tới ~6 GB)."""
    info.update({"file": path.name, "records": 0, "truncated": False, "bad_lines": 0, "error": None})
    try:
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    info["bad_lines"] += 1  # dòng cuối bị cắt giữa chừng
                    continue
                if isinstance(rec, dict) and "event_id" in rec and "event_time" in rec:
                    info["records"] += 1
                    yield rec
    except (EOFError, OSError, zlib.error) as exc:
        info["truncated"] = True
        info["error"] = f"{type(exc).__name__}: {exc}"


def read_salvaging(path: Path) -> tuple[list[dict], dict]:
    """Như iter_salvaging nhưng trả cả danh sách (dùng cho file nhỏ / test)."""
    info: dict = {}
    records = list(iter_salvaging(path, info))
    return records, info


def _gaps(minutes: list[str], day: str) -> list[dict]:
    """Khoảng trống > GAP_MINUTES giữa các phút có dữ liệu, kể cả đầu và cuối ngày."""
    start = datetime.fromisoformat(f"{day}T00:00").replace(tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    points = [start - timedelta(minutes=1)]
    points += [datetime.fromisoformat(m).replace(tzinfo=timezone.utc) for m in sorted(set(minutes))]
    points.append(end)
    out = []
    for a, b in zip(points, points[1:]):
        missing = (b - a).total_seconds() / 60 - 1
        if missing > GAP_MINUTES:
            out.append({
                "from": (a + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:00Z"),
                "to": b.strftime("%Y-%m-%dT%H:%M:00Z"),
                "minutes": int(missing),
            })
    return out


def clock_offsets(raw_root: Path, day: str) -> dict:
    path = raw_root / "_ops" / "producer.ops.jsonl"
    values = []
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if ev.get("kind") == "clock_offset" and str(ev.get("ts", "")).startswith(day):
                values.append(float(ev["ntp_offset_ms"]))
    skewed = [v for v in values if abs(v) > CLOCK_SKEW_MS]
    return {
        "samples": len(values),
        "max_abs_offset_ms": max((abs(v) for v in values), default=None),
        "skewed_samples": len(skewed),
        "latency_trustworthy": not skewed,
    }


def export_day(raw_root: Path, day: str, out_root: Path, sources=SOURCES, dedupe: bool = False) -> dict:
    raw_root, out_root = Path(raw_root), Path(out_root)
    out_dir = out_root / day
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "date": day,
        "exported_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "format": "raw_event NDJSON gzip, giữ thứ tự đến" + (", khử trùng event_id" if dedupe else ", giữ bản trùng"),
        "clock": clock_offsets(raw_root, day),
        "sources": {},
    }
    for source in sources:
        day_dir = raw_root / source / day
        if not day_dir.is_dir():
            continue
        seen: set[str] = set()
        files, total, kept, minutes = [], 0, 0, set()
        per_symbol = defaultdict(int)
        first_event = last_event = None
        target = out_dir / f"{source}.jsonl.gz"
        duplicates = 0
        # Thứ tự đến = thứ tự file (<HH>.<epoch tiến trình>, tên tăng dần theo thời gian) rồi thứ tự
        # dòng. Không sắp theo ingest_time: đồng hồ máy thu có thể nhảy (lệch NTP), thứ tự dòng thì
        # không. mtime=0: cùng dữ liệu -> cùng byte -> cùng SHA-256.
        with open(target, "wb") as raw_fh, gzip.GzipFile(fileobj=raw_fh, mode="wb", mtime=0) as gz:
            for path in sorted(day_dir.glob("*.jsonl.gz")):
                info: dict = {}
                for rec in iter_salvaging(path, info):
                    total += 1
                    if rec["event_id"] in seen:
                        duplicates += 1
                        if dedupe:
                            continue
                    seen.add(rec["event_id"])
                    kept += 1
                    gz.write((json.dumps(rec, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8"))
                    minutes.add(str(rec.get("ingest_time") or rec["event_time"])[:16])
                    per_symbol[rec.get("symbol_canonical") or rec.get("symbol_native") or "?"] += 1
                    et = rec["event_time"]
                    first_event = et if first_event is None or et < first_event else first_event
                    last_event = et if last_event is None or et > last_event else last_event
                files.append(info)
        digest = hashlib.sha256()
        with open(target, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                digest.update(chunk)
        digest = digest.hexdigest()

        gaps = _gaps(list(minutes), day)
        manifest["sources"][source] = {
            "file": target.name,
            "sha256": digest,
            "records_read": total,
            "records": kept,
            "duplicates": duplicates,
            "duplicates_removed": total - kept,
            "dedupe": dedupe,
            "symbols": dict(sorted(per_symbol.items())),
            "first_event": first_event,
            "last_event": last_event,
            "minutes_covered": len(minutes),
            "gaps": gaps,
            "is_partial_day": len(minutes) < 1440 - GAP_MINUTES or bool(gaps),
            "truncated_files": [f for f in files if f["truncated"]],
            "files": len(files),
        }
    manifest["is_partial_day"] = any(s["is_partial_day"] for s in manifest["sources"].values()) or not manifest["sources"]
    (out_dir / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest


def verify_day(out_root: Path, day: str) -> list[str]:
    """Kiểm SHA-256 của gói đã export; trả danh sách lỗi (rỗng = khớp)."""
    out_dir = Path(out_root) / day
    manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
    errors = []
    for source, info in manifest["sources"].items():
        path = out_dir / info["file"]
        if not path.is_file():
            errors.append(f"{source}: thiếu file {info['file']}")
        elif hashlib.sha256(path.read_bytes()).hexdigest() != info["sha256"]:
            errors.append(f"{source}: SHA-256 không khớp")
    return errors


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", required=True, help="thư mục raw của producer (volume raw_data)")
    ap.add_argument("--date", required=True, action="append", help="YYYY-MM-DD, lặp lại được")
    ap.add_argument("--out", default="data/real")
    ap.add_argument("--sources", default=",".join(SOURCES))
    ap.add_argument("--verify", action="store_true", help="chỉ kiểm SHA-256 gói đã export")
    ap.add_argument("--dedupe", action="store_true", help="bỏ bản ghi trùng event_id (giữ lần đến đầu)")
    args = ap.parse_args(argv)

    status = 0
    for day in args.date:
        if args.verify:
            errors = verify_day(Path(args.out), day)
            print(f"{day}: {'OK' if not errors else '; '.join(errors)}")
            status |= bool(errors)
            continue
        m = export_day(Path(args.raw), day, Path(args.out), [s for s in args.sources.split(",") if s],
                       dedupe=args.dedupe)
        for source, info in m["sources"].items():
            print(f"{day} {source:8} {info['records']:>9} bản ghi  {info['minutes_covered']:>4}/1440 phút  "
                  f"{len(info['gaps'])} khoảng trống  {len(info['truncated_files'])} file cụt")
        print(f"{day}: is_partial_day={m['is_partial_day']}  clock={m['clock']}")
    return status


if __name__ == "__main__":
    raise SystemExit(main())
