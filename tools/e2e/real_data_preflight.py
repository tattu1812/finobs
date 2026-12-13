"""Preflight dữ liệu THẬT, CHỈ ĐỌC: snapshot Iceberg bronze đã giải nén + file TAR gốc.

    python tools/e2e/real_data_preflight.py                       # metadata + đối chiếu file (vài phút)
    python tools/e2e/real_data_preflight.py --tar-scan            # + MỘT lượt đọc TAR: liệt kê + SHA-256 (26 GB)

An toàn (không thương lượng):
  - Chỉ mở file ở chế độ đọc ('rb'); không tạo/sửa/xóa/đổi tên gì trong thư mục dữ liệu thật.
  - KHÔNG giải nén TAR (chỉ đọc header bằng tarfile, không gọi extract).
  - Báo cáo ghi ra reports/integration/<run-id>/ trong repo; từ chối --out nằm dưới thư mục dữ liệu thật.
  - Không import vào Iceberg/MinIO/Trino nào; không kết nối mạng.

Kiểm tra:
  1. metadata.json mới nhất (theo số thứ tự), schema có đủ 12 cột bronze, partition spec.
  2. Snapshot ĐÃ GHIM trong evaluation/bench/bronze_convert.py (SNAPSHOT_ID, METADATA_VERSION) có trong
     metadata và có manifest list trên đĩa; ghi thêm tình trạng snapshot mới nhất (thường là WARN: các lần
     append sau mốc ghim không mang theo manifest list).
  3. Đọc manifest list + manifest (fastavro) của snapshot ghim: mọi data file tham chiếu có trên đĩa và đúng
     kích thước; tổng bản ghi = summary; đếm file thừa (orphan, thuộc các lần append sau).
  4. Tùy chọn --tar-scan: một lượt đọc TAR (không giải nén): định dạng (tar/gzip), số file, file của snapshot
     ghim có trong TAR, SHA-256 so với ARCHIVE_SHA256 đã ghim.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import tarfile
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_TABLE = Path(r"A:\finobs-data\bronze_snapshot_final\trades_raw")
DEFAULT_TAR = Path(r"A:\finobs-data\bronze_snapshot_final.tar")
BRONZE_COLUMNS = ["source", "symbol", "symbol_canonical", "event_id", "event_ts", "ingest_ts", "payload",
                  "kafka_topic", "kafka_partition", "kafka_offset", "kafka_ts", "bronze_ts"]
META_RE = re.compile(r"^(\d+)-[0-9a-f-]+\.metadata\.json$")


def _is_under(path: Path, parent: Path) -> bool:
    try:
        path.resolve().relative_to(parent.resolve())
        return True
    except ValueError:
        return False


def latest_metadata(meta_dir: Path) -> tuple[Path, int]:
    best: tuple[int, Path] | None = None
    for entry in os.scandir(meta_dir):
        m = META_RE.match(entry.name)
        if m and (best is None or int(m.group(1)) > best[0]):
            best = (int(m.group(1)), Path(entry.path))
    if best is None:
        raise FileNotFoundError(f"Không thấy *.metadata.json trong {meta_dir}")
    return best[1], best[0]


def local_path(table_dir: Path, location: str, uri: str) -> Path:
    """s3://bucket/bronze/trades_raw/<rel> -> <table_dir>/<rel>."""
    if not uri.startswith(location):
        raise ValueError(f"{uri} nằm ngoài location {location}")
    return table_dir / uri[len(location):].lstrip("/")


def scan_data_dir(data_dir: Path) -> tuple[dict[str, int], Counter, int]:
    """{đường dẫn tương đối data/...: kích thước}, số file theo source, tổng byte."""
    sizes: dict[str, int] = {}
    by_source: Counter = Counter()
    total = 0
    stack = [data_dir]
    while stack:
        d = stack.pop()
        for entry in os.scandir(d):
            if entry.is_dir(follow_symlinks=False):
                stack.append(Path(entry.path))
            elif entry.is_file(follow_symlinks=False):
                size = entry.stat(follow_symlinks=False).st_size
                rel = Path(entry.path).relative_to(data_dir.parent).as_posix()
                sizes[rel] = size
                total += size
                m = re.search(r"source=([^/]+)", rel)
                by_source[m.group(1) if m else "?"] += 1
    return sizes, by_source, total


def read_avro(path: Path) -> list[dict]:
    import fastavro

    with open(path, "rb") as fh:
        return list(fastavro.reader(fh))


def verify_snapshot(table_dir: Path, location: str, snapshot: dict, disk: dict[str, int]) -> dict:
    """Đọc manifest list + manifest; đối chiếu từng data file với đĩa."""
    ml = local_path(table_dir, location, snapshot["manifest-list"])
    manifests = read_avro(ml)
    missing_manifests, referenced, missing, size_mismatch = [], {}, [], []
    records = 0
    by_source: Counter = Counter()
    for mf in manifests:
        mpath = local_path(table_dir, location, mf["manifest_path"])
        if not mpath.exists():
            missing_manifests.append(mpath.name)
            continue
        for entry in read_avro(mpath):
            if entry.get("status") == 2:  # DELETED trong manifest: không còn thuộc snapshot
                continue
            df = entry["data_file"]
            rel = local_path(table_dir, location, df["file_path"]).relative_to(table_dir).as_posix()
            referenced[rel] = df["file_size_in_bytes"]
            records += df["record_count"]
            src = (df.get("partition") or {}).get("source")
            by_source[src or "?"] += df["record_count"]
            if rel not in disk:
                missing.append(rel)
            elif disk[rel] != df["file_size_in_bytes"]:
                size_mismatch.append({"file": rel, "disk": disk[rel], "manifest": df["file_size_in_bytes"]})
    orphans = sorted(set(disk) - set(referenced))
    verify_snapshot.last_referenced = set(referenced)
    return {"snapshot_id": snapshot["snapshot-id"], "sequence_number": snapshot.get("sequence-number"),
            "timestamp": datetime.fromtimestamp(snapshot["timestamp-ms"] / 1000, timezone.utc).isoformat(),
            "manifests": len(manifests), "missing_manifests": len(missing_manifests),
            "missing_manifest_sample": missing_manifests[:10], "referenced_data_files": len(referenced),
            "referenced_bytes": sum(referenced.values()), "records": records,
            "records_by_source": dict(by_source), "summary_total_records": int(snapshot["summary"].get("total-records", -1)),
            "summary_total_data_files": int(snapshot["summary"].get("total-data-files", -1)),
            "missing_data_files": len(missing), "missing_data_sample": missing[:10],
            "size_mismatch": len(size_mismatch), "size_mismatch_sample": size_mismatch[:10],
            "orphan_files_on_disk": len(orphans), "orphan_sample": orphans[:10]}


class _HashReader:
    def __init__(self, raw):
        self.raw, self.digest, self.bytes = raw, hashlib.sha256(), 0

    def read(self, size=-1):
        block = self.raw.read(size)
        self.digest.update(block)
        self.bytes += len(block)
        return block


def tar_scan(tar_path: Path, table_dir: Path, referenced: set[str] | None, pinned_sha256: str | None) -> dict:
    """MỘT lượt đọc TAR ở chế độ luồng: liệt kê thành viên (không extract) và băm SHA-256 toàn file."""
    started = time.monotonic()
    with open(tar_path, "rb") as fh:
        magic = fh.read(2)
    fmt = "gzip" if magic == b"\x1f\x8b" else "tar"
    n, total, meta_in_tar, data_in_tar = 0, 0, set(), set()
    with open(tar_path, "rb") as raw:
        hashed = _HashReader(raw)
        with tarfile.open(fileobj=hashed, mode="r|gz" if fmt == "gzip" else "r|") as tf:
            for member in tf:  # không gọi extract/extractfile: tarfile tự bỏ qua nội dung
                if not member.isfile():
                    continue
                n += 1
                total += member.size
                name = member.name.removeprefix("./")
                rel = name.split("/", 1)[1] if name.startswith("trades_raw/") else name
                if rel.startswith("metadata/"):
                    meta_in_tar.add(rel.rsplit("/", 1)[-1])
                elif rel.startswith("data/"):
                    data_in_tar.add(rel)
        while hashed.read(8 << 20):
            pass
    on_disk = {e.name for e in os.scandir(table_dir / "metadata")}
    digest = hashed.digest.hexdigest()
    out = {"format": fmt, "files": n, "member_bytes": total, "archive_bytes_read": hashed.bytes,
           "metadata_files_in_tar": len(meta_in_tar), "data_files_in_tar": len(data_in_tar),
           "metadata_in_tar_missing_on_disk": len(meta_in_tar - on_disk),
           "metadata_on_disk_not_in_tar": len(on_disk - meta_in_tar),
           "sha256": digest, "seconds": round(time.monotonic() - started, 1)}
    if referenced is not None:
        missing = sorted(referenced - data_in_tar)
        out["pinned_snapshot_files_missing_in_tar"] = len(missing)
        out["pinned_missing_sample"] = missing[:10]
    if pinned_sha256:
        out["pinned_archive_sha256"] = pinned_sha256
        out["sha256_matches_pinned"] = digest == pinned_sha256
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--table-dir", type=Path, default=DEFAULT_TABLE)
    ap.add_argument("--tar", type=Path, default=DEFAULT_TAR)
    ap.add_argument("--out", type=Path, default=None, help="thư mục báo cáo (mặc định reports/integration/<id>)")
    ap.add_argument("--tar-scan", action="store_true", help="một lượt đọc TAR: liệt kê + SHA-256 (không giải nén)")
    ap.add_argument("--snapshot-id", type=int, default=None,
                    help="snapshot cần kiểm (mặc định: SNAPSHOT_ID ghim trong evaluation/bench/bronze_convert.py)")
    ap.add_argument("--no-verify", action="store_true", help="bỏ đọc manifest (chỉ metadata.json + đếm file)")
    args = ap.parse_args(argv)

    sys.path.insert(0, str(ROOT))
    from evaluation.bench import bronze_convert

    pinned_id = args.snapshot_id or int(bronze_convert.SNAPSHOT_ID)
    data_root = args.table_dir.parent.parent if args.table_dir.parent.name else args.table_dir
    out = args.out or ROOT / "reports" / "integration" / (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-real-data-preflight")
    for forbidden in (args.table_dir, data_root):
        if _is_under(out, forbidden):
            print(f"Từ chối: --out {out} nằm trong thư mục dữ liệu thật {forbidden}", file=sys.stderr)
            return 2
    report: dict = {"generated_at": datetime.now(timezone.utc).isoformat(), "mode": "read-only",
                    "table_dir": str(args.table_dir), "tar": str(args.tar), "checks": {}}
    status = "PASS"
    if not args.table_dir.exists():
        report["checks"]["table_dir"] = "BLOCKED: không thấy thư mục"
        status = "BLOCKED"
    else:
        meta_path, seq = latest_metadata(args.table_dir / "metadata")
        meta = json.loads(meta_path.read_bytes())
        location = meta["location"]
        schema = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
        columns = [f["name"] for f in schema["fields"]]
        snaps = {s["snapshot-id"]: s for s in meta["snapshots"]}
        current = snaps.get(meta.get("current-snapshot-id"))
        report["metadata"] = {
            "file": meta_path.name, "sequence": seq, "format_version": meta["format-version"],
            "table_uuid": meta["table-uuid"], "location": location, "columns": columns,
            "schema_matches_bronze": columns == BRONZE_COLUMNS,
            "partition_spec": meta["partition-specs"], "snapshots": len(snaps),
            "current_snapshot": {k: current[k] for k in ("snapshot-id", "sequence-number", "timestamp-ms")} if current else None,
            "current_summary": current["summary"] if current else None,
        }
        if columns != BRONZE_COLUMNS:
            status = "FAIL"
        meta_files = Counter()
        for e in os.scandir(args.table_dir / "metadata"):
            kind = ("metadata.json" if e.name.endswith(".metadata.json") else "manifest_list" if e.name.startswith("snap-")
                    else "manifest" if re.search(r"-m\d+\.avro$", e.name) else "other")
            meta_files[kind] += 1
        report["metadata_dir"] = dict(meta_files)
        manifest_lists = {s["snapshot-id"]: local_path(args.table_dir, location, s["manifest-list"]) for s in snaps.values()}
        present = {sid for sid, p in manifest_lists.items() if p.exists()}
        report["checks"]["manifest_lists_present"] = f"{len(present)}/{len(snaps)}"
        latest_present = max((snaps[s] for s in present), key=lambda s: s.get("sequence-number", 0), default=None)
        report["checks"]["latest_snapshot_with_manifest_list"] = (
            {"snapshot_id": latest_present["snapshot-id"], "sequence": latest_present.get("sequence-number")}
            if latest_present else None)
        if current and current["snapshot-id"] not in present:
            report["checks"]["current_snapshot"] = (
                f"WARN: snapshot mới nhất {current['snapshot-id']} (seq {current.get('sequence-number')}) không có "
                "manifest list trên đĩa -> không đăng ký được bảng ở trạng thái mới nhất; chỉ dùng snapshot ghim")
        pinned = snaps.get(pinned_id)
        report["pinned"] = {"snapshot_id": pinned_id, "metadata_version": bronze_convert.METADATA_VERSION,
                            "in_metadata": pinned is not None, "manifest_list_present": pinned_id in present}
        restorable = pinned if pinned is not None and pinned_id in present else None
        if restorable is None:
            status = "FAIL"
            report["checks"]["pinned_snapshot"] = "FAIL: snapshot ghim không có trong metadata hoặc thiếu manifest list"
        disk, disk_by_source, disk_bytes = scan_data_dir(args.table_dir / "data")
        report["data_dir"] = {"files": len(disk), "bytes": disk_bytes, "files_by_source": dict(disk_by_source)}
        if restorable is not None and not args.no_verify:
            v = verify_snapshot(args.table_dir, location, restorable, disk)
            v["is_current"] = restorable is current
            report["restorable_snapshot"] = v
            if v["missing_manifests"] or v["missing_data_files"] or v["size_mismatch"]:
                status = "FAIL"
            if v["records"] != v["summary_total_records"]:
                status = "FAIL"
                report["checks"]["records_vs_summary"] = f"{v['records']} != {v['summary_total_records']}"
        elif restorable is None:
            report["checks"]["restorable_snapshot"] = "KHÔNG kiểm được snapshot ghim"
    if args.tar.exists():
        report["tar_file"] = {"bytes": args.tar.stat().st_size,
                              "mtime": datetime.fromtimestamp(args.tar.stat().st_mtime, timezone.utc).isoformat()}
        if args.tar_scan:
            referenced = getattr(verify_snapshot, "last_referenced", None)
            scan = tar_scan(args.tar, args.table_dir, referenced, bronze_convert.ARCHIVE_SHA256)
            if scan.get("sha256_matches_pinned") is False:
                scan["note"] = ("SHA-256 khác ARCHIVE_SHA256 ghim trong bronze_convert.py. bronze_convert đọc archive "
                                "gzip (mode r|gz); file này là " + scan["format"] + ". Cần archive gốc hoặc "
                                "xác nhận của người tạo snapshot; KHÔNG sửa hằng số ghim để cho khớp.")
            report["tar_scan"] = scan
    else:
        report["tar_file"] = "không thấy"
    report["status"] = status
    out.mkdir(parents=True, exist_ok=True)
    (out / "real-data-preflight.json").write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str),
                                                 encoding="utf-8")
    print(json.dumps({k: report[k] for k in report if k not in ("metadata",)}, ensure_ascii=False, indent=2,
                     default=str)[:6000])
    print(f"\nTrạng thái: {status}\nBáo cáo: {out / 'real-data-preflight.json'}")
    return 0 if status == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
