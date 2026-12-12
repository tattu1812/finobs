"""Convert a bounded Iceberg snapshot selection to an isolated replay day pack.

The CSV is the separately verified active-manifest index, not a directory listing.
The archive is hashed while streaming. Records are preserved, including duplicates;
ordering is reconstructed from ingest timestamp and deterministic file/row ties.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import shutil
import sqlite3
import tarfile
import tempfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ARCHIVE_SHA256 = "918ef36a46eab182fd7f9b98912ccddacef36cad594e43c79506950da221c3a8"
INDEX_SHA256 = "13fc5a70890d8ea2e2090719b1938cd4e6105e0c564713845ea751624c9263a5"
SNAPSHOT_ID = "194418672198530857"
METADATA_VERSION = 26191
VERSION = "0.1.0"


def utc(value):
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("timestamp has no timezone")
    return dt.astimezone(timezone.utc)


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as src:
        for block in iter(lambda: src.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


class HashReader:
    def __init__(self, raw):
        self.raw, self.digest = raw, hashlib.sha256()

    def read(self, size=-1):
        block = self.raw.read(size)
        self.digest.update(block)
        return block


def select(index, start, end, sources):
    selected, missing = {}, []
    with index.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.DictReader(stream)
        required = {"path", "source", "ingest_min", "ingest_max", "present_in_archive"}
        if not required.issubset(rows.fieldnames or []):
            raise ValueError("snapshot index lacks required fields")
        seen = set()
        for row in rows:
            name = row["path"]
            if name in seen or not name.startswith("trades_raw/data/") or ".." in Path(name).parts:
                raise ValueError("duplicate or unsafe data-file path in snapshot index")
            seen.add(name)
            if row["source"] not in sources:
                continue
            if utc(row["ingest_max"]) < start or utc(row["ingest_min"]) >= end:
                continue
            if row["present_in_archive"] != "True":
                missing.append(name)
            else:
                selected[name] = row
    if missing:
        raise ValueError(f"selected snapshot data files missing from archive: {missing}")
    if not selected:
        raise ValueError("no matching data files")
    return selected


def convert(archive: Path, index: Path, output: Path, start: datetime, end: datetime,
            symbols: dict[str, set[str]], minimum_free_bytes=1024 ** 3):
    import pyarrow.parquet as pq
    from observability.detectors.features import ContractChecker

    start, end = utc(start), utc(end)
    if start >= end or start.date() != end.date():
        raise ValueError("window must be non-empty and within a single UTC day")
    if set(symbols) != {"binance", "coinbase"} or not all(symbols.values()):
        raise ValueError("specify at least one native symbol for each of binance and coinbase")
    if output.exists():
        raise FileExistsError(f"refusing to overwrite output: {output}")
    if not output.parent.is_dir():
        raise ValueError("output parent must already exist")
    if shutil.disk_usage(output.parent).free < minimum_free_bytes:
        raise OSError("insufficient free space for bounded reconstruction")
    if file_hash(index) != INDEX_SHA256:
        raise ValueError("snapshot index checksum mismatch; rebuild and reverify index")
    selected = select(index, start, end, symbols)
    with index.open(encoding="utf-8-sig", newline="") as stream:
        known_missing = [row["path"] for row in csv.DictReader(stream) if row["present_in_archive"] != "True"]
    checker = ContractChecker()
    counts, minutes = Counter(), Counter()
    found = set()
    with tempfile.TemporaryDirectory(prefix="bronze-convert-", dir=output.parent) as td:
        temp = Path(td)
        db = sqlite3.connect(temp / "rows.sqlite")
        try:
            db.execute("CREATE TABLE records (src TEXT, ts TEXT, path TEXT, seq INTEGER, payload TEXT)")
            with archive.open("rb") as raw:
                hashed = HashReader(raw)
                with tarfile.open(fileobj=hashed, mode="r|gz") as tar:
                    for member in tar:
                        if member.name not in selected:
                            continue
                        if not member.isfile() or member.name in found:
                            raise ValueError(f"invalid or repeated archive member: {member.name}")
                        found.add(member.name)
                        item = tar.extractfile(member)
                        if item is None:
                            raise ValueError(f"cannot read {member.name}")
                        with tempfile.SpooledTemporaryFile(max_size=8 * 1024 * 1024, mode="w+b") as parquet:
                            shutil.copyfileobj(item, parquet, length=1024 * 1024)
                            parquet.seek(0)
                            file = pq.ParquetFile(parquet)
                            seq = 0
                            for batch in file.iter_batches(batch_size=4096, columns=["source", "symbol", "event_ts", "ingest_ts", "payload"]):
                                pending = []
                                for row in batch.to_pylist():
                                    seq += 1
                                    source = row["source"]
                                    if source != selected[member.name]["source"]:
                                        raise ValueError(f"source/manifest mismatch in {member.name}")
                                    if row["symbol"] not in symbols[source]:
                                        continue
                                    rec = json.loads(row["payload"])
                                    if rec.get("source") != source or rec.get("symbol_native") != row["symbol"]:
                                        raise ValueError(f"envelope/column mismatch in {member.name}")
                                    ing, event = utc(rec["ingest_time"]), utc(rec["event_time"])
                                    if ing != utc(row["ingest_ts"]) or event != utc(row["event_ts"]):
                                        raise ValueError(f"envelope/column timestamp mismatch in {member.name}")
                                    if not start <= ing < end:
                                        continue
                                    if not checker.is_valid(rec):
                                        raise ValueError(f"raw contract validation failed in {member.name}, row {seq}")
                                    pending.append((source, ing.isoformat(timespec="microseconds"), member.name, seq, row["payload"]))
                                    counts[(source, row["symbol"])] += 1
                                    minutes[(source, row["symbol"], ing.replace(second=0, microsecond=0).isoformat())] += 1
                                db.executemany("INSERT INTO records VALUES (?,?,?,?,?)", pending)
                            db.commit()
                while hashed.read(1024 * 1024):
                    pass
                actual_hash = hashed.digest.hexdigest()
            if actual_hash != ARCHIVE_SHA256:
                raise ValueError(f"archive SHA-256 mismatch: {actual_hash}")
            if found != set(selected):
                raise ValueError(f"selected data files absent from archive: {sorted(set(selected) - found)}")
            if any(not counts[(src, symbol)] for src in symbols for symbol in symbols[src]):
                raise ValueError("one or more requested source/symbol pairs have no records")
            pack = temp / "pack"
            pack.mkdir()
            entries = {}
            for src in sorted(symbols):
                path = pack / f"{src}.jsonl.gz"
                with path.open("wb") as raw_out, gzip.GzipFile(filename="", fileobj=raw_out, mode="wb", mtime=0) as gz:
                    for (payload,) in db.execute("SELECT payload FROM records WHERE src=? ORDER BY ts,path,seq", (src,)):
                        gz.write(payload.encode("utf-8") + b"\n")
                entries[src] = {"file": path.name, "sha256": file_hash(path),
                                "symbols": {sym: counts[(src, sym)] for sym in sorted(symbols[src])}}
            manifest = {
                "classification": "bronze_reconstructed_capture", "clock": "ingest_time", "sources": entries,
                "archive_sha256": actual_hash, "snapshot_id": SNAPSHOT_ID, "metadata_version": METADATA_VERSION,
                "index_sha256": file_hash(index), "data_files_used": sorted(found),
                "selected_missing_files": [], "snapshot_missing_files": known_missing,
                "unselected_files": "not read; see snapshot index",
                "start": start.isoformat(), "end_exclusive": end.isoformat(), "converter_version": VERSION,
                "sorting": "ingest_time ascending; ties by archive member path then parquet row number",
                "limitations": ["reconstructed ordering, not original global producer or Kafka order",
                                "duplicate records preserved", "coverage policy and scenario readiness not established",
                                "snapshot also references missing files outside selected window"],
                "records_per_minute": {"|".join(k): v for k, v in sorted(minutes.items())},
            }
            (pack / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
            pack.rename(output)
        finally:
            db.close()
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="new day directory; parent must exist")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True, help="exclusive")
    parser.add_argument("--binance-symbol", action="append", required=True)
    parser.add_argument("--coinbase-symbol", action="append", required=True)
    args = parser.parse_args()
    result = convert(args.archive, args.index, args.output, utc(args.start), utc(args.end),
                     {"binance": set(args.binance_symbol), "coinbase": set(args.coinbase_symbol)})
    print(json.dumps({"sources": result["sources"], "files_used": len(result["data_files_used"])}, indent=2))


if __name__ == "__main__":
    main()
