"""Dựng ACTIVE FILE INDEX cho một snapshot Iceberg bronze từ manifest (chỉ đọc), kèm checksum + provenance.

    python -m evaluation.bench.snapshot_index ^
        --table-dir A:\\finobs-data\\bronze_snapshot_final\\trades_raw ^
        --tar A:\\finobs-data\\bronze_snapshot_final.tar ^
        --profile laptop-tar-20261212

Đầu ra (mặc định ``reports/snapshot-index/<snapshot>-<profile>/``, KHÔNG BAO GIỜ trong thư mục dữ liệu thật):
    active_index.csv   một dòng / data file còn sống của snapshot: path, source, ingest_min, ingest_max,
                       event_min, event_max, record_count, file_size_in_bytes, present_in_archive, problem
                       (các cột đầu tương thích ``bronze_convert.select``)
    provenance.json    snapshot, metadata/manifest list + SHA-256, tổng file/bản ghi theo nguồn, file thiếu,
                       trùng, không hợp lệ, SHA-256 của index và (nếu quét TAR) của archive

Nguyên tắc:
  - Chỉ đọc metadata.json, manifest list, manifest (Avro). min/max ``ingest_ts``/``event_ts`` lấy từ thống kê
    cột trong manifest (lower/upper bounds) — KHÔNG mở file Parquet nào.
  - TAR đọc ở chế độ luồng (header + băm), không giải nén; thư mục đã giải nén chỉ ``stat``.
  - Không đổi hằng số ghim trong ``bronze_convert.py``: index này là một DATASET PROFILE mới, có provenance riêng.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import struct
import sys
import tarfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
VERSION = "1.0.0"
INDEX_FIELDS = ["path", "source", "ingest_min", "ingest_max", "present_in_archive", "event_min", "event_max",
                "record_count", "file_size_in_bytes", "problem"]
META_RE = re.compile(r"^(\d+)-[0-9a-f-]+\.metadata\.json$")


def file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as src:
        for block in iter(lambda: src.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _is_under(path: Path, parent: Path) -> bool:
    try:
        path.resolve().relative_to(parent.resolve())
        return True
    except ValueError:
        return False


def read_avro(path: Path) -> list[dict]:
    import fastavro

    with path.open("rb") as fh:
        return list(fastavro.reader(fh))


def find_metadata(meta_dir: Path, snapshot_id: int) -> tuple[Path, dict, dict]:
    """metadata.json mới nhất có chứa snapshot (mỗi metadata giữ toàn bộ danh sách snapshot còn sống)."""
    files = sorted(((int(m.group(1)), Path(e.path)) for e in os.scandir(meta_dir)
                    if (m := META_RE.match(e.name))), reverse=True)
    for _seq, path in files:
        meta = json.loads(path.read_bytes())
        for snap in meta.get("snapshots", []):
            if snap["snapshot-id"] == snapshot_id:
                return path, meta, snap
    raise LookupError(f"snapshot {snapshot_id} không có trong metadata nào ở {meta_dir}")


def decode_bound(raw: bytes | None) -> str | None:
    """Bound của cột timestamp(tz): int64 little-endian micro giây từ epoch (Iceberg single-value serialization)."""
    if raw is None or len(raw) != 8:
        return None
    micros = struct.unpack("<q", raw)[0]
    dt = datetime.fromtimestamp(micros / 1_000_000, timezone.utc)
    return dt.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _bounds(values, field_id: int) -> bytes | None:
    for item in values or []:
        if item.get("key") == field_id:
            return item.get("value")
    return None


def archive_members(tar_path: Path) -> tuple[dict[str, int], str, str]:
    """{tên thành viên: kích thước}, định dạng, SHA-256 toàn archive — một lượt đọc luồng, không extract."""
    with tar_path.open("rb") as fh:
        fmt = "gzip" if fh.read(2) == b"\x1f\x8b" else "tar"

    class Hashing:
        def __init__(self, raw):
            self.raw, self.digest = raw, hashlib.sha256()

        def read(self, size=-1):
            block = self.raw.read(size)
            self.digest.update(block)
            return block

    members: dict[str, int] = {}
    with tar_path.open("rb") as raw:
        hashed = Hashing(raw)
        with tarfile.open(fileobj=hashed, mode="r|gz" if fmt == "gzip" else "r|") as tf:
            for m in tf:
                if m.isfile():
                    members[m.name.removeprefix("./")] = m.size
        while hashed.read(8 << 20):
            pass
    return members, fmt, hashed.digest.hexdigest()


def build_index(table_dir: Path, snapshot_id: int, tar: Path | None = None) -> tuple[list[dict], dict]:
    meta_path, meta, snap = find_metadata(table_dir / "metadata", snapshot_id)
    location = meta["location"].rstrip("/")
    schema = next(s for s in meta["schemas"] if s["schema-id"] == snap.get("schema-id", meta["current-schema-id"]))
    ids = {f["name"]: f["id"] for f in schema["fields"]}
    table_name = table_dir.name  # trades_raw: tiền tố đường dẫn giống TAR và index gốc

    def local(uri: str) -> Path:
        if not uri.startswith(location + "/"):
            raise ValueError(f"{uri} nằm ngoài location {location}")
        return table_dir / uri[len(location) + 1:]

    ml_path = local(snap["manifest-list"])
    manifests = read_avro(ml_path)
    members, fmt, archive_sha = archive_members(tar) if tar else (None, None, None)
    rows: dict[str, dict] = {}
    duplicates, problems = [], Counter()
    by_source: Counter = Counter()
    files_by_source: Counter = Counter()
    missing_manifests = []
    for mf in manifests:
        mpath = local(mf["manifest_path"])
        if not mpath.exists():
            missing_manifests.append(mpath.name)
            continue
        for entry in read_avro(mpath):
            if entry.get("status") == 2:  # DELETED: không thuộc snapshot
                continue
            df = entry["data_file"]
            rel_in_table = local(df["file_path"]).relative_to(table_dir).as_posix()
            path = f"{table_name}/{rel_in_table}"
            if path in rows:
                duplicates.append(path)
                continue
            source = (df.get("partition") or {}).get("source") or ""
            row = {"path": path, "source": source,
                   "ingest_min": decode_bound(_bounds(df.get("lower_bounds"), ids["ingest_ts"])),
                   "ingest_max": decode_bound(_bounds(df.get("upper_bounds"), ids["ingest_ts"])),
                   "event_min": decode_bound(_bounds(df.get("lower_bounds"), ids["event_ts"])),
                   "event_max": decode_bound(_bounds(df.get("upper_bounds"), ids["event_ts"])),
                   "record_count": df["record_count"], "file_size_in_bytes": df["file_size_in_bytes"],
                   "problem": ""}
            issue = []
            if ".." in Path(path).parts or not path.startswith(f"{table_name}/data/"):
                issue.append("unsafe_path")
            if not source:
                issue.append("no_source_partition")
            if row["ingest_min"] is None or row["ingest_max"] is None:
                issue.append("no_ingest_bounds")
            if members is not None:
                size = members.get(path)
                present = size is not None and size == df["file_size_in_bytes"]
                if size is None:
                    issue.append("missing_in_archive")
                elif not present:
                    issue.append("size_mismatch_in_archive")
            else:
                disk = table_dir / rel_in_table
                present = disk.is_file() and disk.stat().st_size == df["file_size_in_bytes"]
                if not disk.is_file():
                    issue.append("missing_on_disk")
                elif not present:
                    issue.append("size_mismatch_on_disk")
            if issue:
                present = False
            row["present_in_archive"] = "True" if present else "False"
            row["problem"] = ";".join(issue)
            for i in issue:
                problems[i] += 1
            rows[path] = row
            by_source[source] += df["record_count"]
            files_by_source[source] += 1
    index = [rows[k] for k in sorted(rows)]
    summary = snap.get("summary", {})
    records = sum(r["record_count"] for r in index)
    prov = {
        "snapshot_id": str(snapshot_id), "sequence_number": snap.get("sequence-number"),
        "snapshot_timestamp": datetime.fromtimestamp(snap["timestamp-ms"] / 1000, timezone.utc).isoformat(),
        "metadata_file": meta_path.name, "metadata_sha256": file_hash(meta_path),
        "manifest_list": ml_path.name, "manifest_list_sha256": file_hash(ml_path),
        "manifests": len(manifests), "missing_manifests": missing_manifests,
        "data_files": len(index), "records": records,
        "summary_total_data_files": int(summary.get("total-data-files", -1)),
        "summary_total_records": int(summary.get("total-records", -1)),
        "records_by_source": dict(by_source), "files_by_source": dict(files_by_source),
        "duplicate_paths": duplicates[:50], "duplicate_count": len(duplicates),
        "problems": dict(problems),
        "missing_sample": [r["path"] for r in index if r["present_in_archive"] != "True"][:20],
        "source_kind": "archive" if tar else "directory",
        "archive_format": fmt, "archive_sha256": archive_sha,
        "archive_bytes": tar.stat().st_size if tar else None,
        "consistent": (not missing_manifests and not duplicates and not problems
                       and len(index) == int(summary.get("total-data-files", -1))
                       and records == int(summary.get("total-records", -1))),
    }
    return index, prov


def write_outputs(index: list[dict], prov: dict, out: Path, profile: str) -> Path:
    out.mkdir(parents=True, exist_ok=False)
    idx = out / "active_index.csv"
    with idx.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=INDEX_FIELDS, lineterminator="\n")
        w.writeheader()
        w.writerows(index)
    prov = dict(prov, dataset_profile=profile, index_file=idx.name, index_sha256=file_hash(idx),
                index_fields=INDEX_FIELDS, tool="evaluation/bench/snapshot_index.py", tool_version=VERSION,
                generated_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                bounds_source="manifest lower/upper bounds (không đọc Parquet)")
    path = out / "provenance.json"
    path.write_text(json.dumps(prov, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def main(argv: list[str] | None = None) -> int:
    from evaluation.bench.bronze_convert import SNAPSHOT_ID

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--table-dir", type=Path, required=True, help="thư mục bảng đã giải nén (…/trades_raw)")
    ap.add_argument("--snapshot-id", type=int, default=int(SNAPSHOT_ID))
    ap.add_argument("--tar", type=Path, default=None, help="archive (tar hoặc tar.gz) để xác định present_in_archive")
    ap.add_argument("--profile", required=True, help="tên dataset profile, vd laptop-tar-20261212")
    ap.add_argument("--out", type=Path, default=None)
    args = ap.parse_args(argv)
    out = args.out or ROOT / "reports" / "snapshot-index" / f"{args.snapshot_id}-{args.profile}"
    data_root = args.table_dir.resolve().parent.parent
    for forbidden in (args.table_dir, data_root, *( [args.tar.parent] if args.tar else [])):
        if _is_under(out, forbidden):
            print(f"Từ chối: --out {out} nằm trong thư mục dữ liệu thật {forbidden}", file=sys.stderr)
            return 2
    index, prov = build_index(args.table_dir, args.snapshot_id, args.tar)
    path = write_outputs(index, prov, out, args.profile)
    shown = {k: prov[k] for k in ("snapshot_id", "data_files", "records", "summary_total_data_files",
                                  "summary_total_records", "records_by_source", "problems", "duplicate_count",
                                  "archive_format", "archive_sha256", "consistent")}
    print(json.dumps(shown, ensure_ascii=False, indent=2))
    print(f"provenance: {path} (sha256 {file_hash(path)})")
    return 0 if prov["consistent"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
