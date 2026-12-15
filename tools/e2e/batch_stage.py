"""Compact only pinned active Bronze files, preserving every column and payload."""
import argparse
import csv
import json
import os
import shutil
from collections import defaultdict
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from tools.e2e.bulk_history import INDEX, ROOT, SOURCE, file_hash, groups

STAGE = Path(os.environ.get("FINOBS_BATCH_STAGE") or ROOT / "data/batch-194418672198530857")


def plan():
    active = {path: size for part in groups().values() for path, size in part}
    days = defaultdict(list)
    with (INDEX / "active_index.csv").open(encoding="utf-8-sig") as stream:
        for row in csv.DictReader(stream):
            day = row["event_min"][:10]
            path = SOURCE / row["path"]
            if day != row["event_max"][:10] or path.stat().st_size != active.pop(path.as_posix()):
                raise ValueError(f"Invalid partition or size {path.name}")
            days[day].append((row["source"], row["event_min"], path, int(row["record_count"])))
    if active:
        raise ValueError("Incomplete plan")
    return days


def compact(day, rows, reserve_gib=4):
    if SOURCE.parent.resolve() in (STAGE.resolve(), *STAGE.resolve().parents):
        raise ValueError("The source drive archive is read-only")
    folder = STAGE / day
    folder.mkdir(exist_ok=True, parents=True)
    counts = defaultdict(int)
    files = {}
    pending = []
    size = 0

    def flush():
        target = folder / f"part-{len(files):04d}.parquet"
        temp = target.with_suffix(".partial")
        if shutil.disk_usage(folder).free < reserve_gib * 1024**3:
            raise OSError(f"Less than {reserve_gib} GiB free")
        with pq.ParquetWriter(temp, pending[0].schema, compression="zstd",
                              use_dictionary=["source", "symbol", "symbol_canonical", "kafka_topic"]) as out:
            chunk = []
            n = 0
            for table in pending:
                chunk.append(table)
                n += len(table)
                if n >= 32768:
                    out.write_table(pa.concat_tables(chunk))
                    chunk, n = [], 0
            if chunk:
                out.write_table(pa.concat_tables(chunk))
        if pq.read_metadata(temp).num_rows != size:
            raise ValueError("Unexpected output count")
        temp.replace(target)
        files[target.name] = file_hash(target)
        pending.clear()

    marker = folder / "ready.json"
    previous = json.loads(marker.read_text()) if marker.exists() else None
    if previous and all((folder / f).is_file() for f in previous["files"]):
        verify(folder, previous, rows)
        return
    for source, _, path, expected in sorted(rows):
        table = pq.ParquetFile(path).read(use_threads=False)
        if len(table) != expected or table.num_columns != 12:
            raise ValueError(path.name)
        pending.append(table)
        counts[source] += expected
        size += expected
        if size >= 180000:
            flush()
            size = 0
    if pending:
        flush()
    info = {"files": files, "rows": counts, "inputs": len(rows)}
    verify(folder, info, rows)
    if previous and previous != info:
        raise ValueError("Rebuilt stage does not match the original")
    temp = marker.with_suffix(".tmp")
    temp.write_text(json.dumps(info, sort_keys=True))
    temp.replace(marker)


def verify(folder, info, rows):
    expected = defaultdict(int)
    for source, _, _, n in rows:
        expected[source] += n
    actual = {p.name: file_hash(p) for p in folder.glob("*.parquet")}
    if info["rows"] != expected or len(rows) != info["inputs"] or actual != info["files"]:
        raise ValueError(f"Stage integrity error {folder.name}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reserve-gib", type=float, default=4.0)
    args = parser.parse_args()
    if not args.reserve_gib >= 2:
        parser.error("Reserve at least 2 GiB")
    pa.set_cpu_count(2)
    for date, records in sorted(plan().items()):
        compact(date, records, args.reserve_gib)
        print(date, len(records), sum(row[-1] for row in records), flush=True)
