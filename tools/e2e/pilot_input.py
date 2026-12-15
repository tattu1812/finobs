"""Đối chiếu gói pilot với Parquet bằng SHA-256 theo đa tập, gồm cả số lần lặp."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from evaluation.bench.bronze_convert import file_hash, load_profile, select  # noqa: E402
from tools.e2e.real_audit import END, START, SYMBOLS, read_json  # noqa: E402
from tools.e2e.real_data_preflight import BRONZE_COLUMNS, DEFAULT_TABLE  # noqa: E402
from tools.e2e.real_pilot import REPORTS  # noqa: E402


def audit(pack: Path, provenance: Path, root: Path) -> dict:
    profile = load_profile(provenance)
    prov = read_json(provenance)
    index = provenance.parent / prov["index_file"]
    if profile["kind"] != "directory" or file_hash(index) != profile["index_sha256"]:
        raise ValueError("Sai nguồn hoặc SHA-256 index")
    for field, key in (("metadata_file", "metadata_sha256"), ("manifest_list", "manifest_list_sha256")):
        if file_hash(root / "trades_raw" / "metadata" / prov[field]) != prov[key]:
            raise ValueError(f"Sai checksum {field}")
    manifest = read_json(pack / "manifest.json")
    selected = select(index, START, END, set(SYMBOLS))
    if (set(selected) != set(manifest["data_file_sha256"]) or sorted(selected) != manifest["data_files_used"]
            or manifest["provenance_sha256"] != profile["provenance_sha256"]):
        raise ValueError("Gói không khớp file đã chọn")
    sources = {}
    passed = True
    for source, (native, _) in SYMBOLS.items():
        digests = Counter()
        symbols = Counter()
        count = files = 0
        for name, row in selected.items():
            if row["source"] != source:
                continue
            path = root / name
            if file_hash(path) != manifest["data_file_sha256"][name]:
                raise ValueError("SHA-256 Parquet đã thay đổi")
            with pq.ParquetFile(path) as table:
                if table.schema_arrow.names != BRONZE_COLUMNS or table.metadata.num_rows != int(row["record_count"]):
                    raise ValueError("Schema hoặc số dòng khác manifest")
                files += 1
                for batch in table.iter_batches(columns=["source", "symbol", "ingest_ts", "payload"], use_threads=False):
                    for item in batch.to_pylist():
                        if item["source"] != source:
                            raise ValueError("Sai partition nguồn")
                        symbols[item["symbol"]] += 1
                        if item["symbol"] == native and START <= item["ingest_ts"] < END:
                            count += 1
                            digests[hashlib.sha256(item["payload"].encode()).digest()] += 1
        path = pack / f"{source}.jsonl.gz"
        entry = manifest["sources"][source]
        with gzip.open(path, "rb") as stream:
            for line in stream:
                digests[hashlib.sha256(line.removesuffix(b"\n")).digest()] -= 1
        missing = sum((+digests).values())
        extra = sum((-digests).values())
        digest = file_hash(path)
        passed &= count == entry["symbols"][native] and digest == entry["sha256"] and missing == extra == 0
        sources[source] = dict(files=files, symbols=symbols, matched=count, missing=missing,
                               extra=extra, gzip_bytes=path.stat().st_size, sha256=digest)
    return {"status": "PASS" if passed else "FAIL", "sources": sources, "files": len(selected),
            "manifest_sha256": file_hash(pack / "manifest.json"), "profile": profile["name"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pack", type=Path, required=True)
    parser.add_argument("--provenance", type=Path, required=True)
    parser.add_argument("--archive", type=Path, default=DEFAULT_TABLE.parent)
    args = parser.parse_args()
    result = audit(args.pack, args.provenance, args.archive)
    run_dir = REPORTS / f"pilot-{args.pack.name}"
    run_dir.mkdir(parents=True, exist_ok=True)
    with (run_dir / "input.json").open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(result, stream, indent=2)
        stream.write("\n")
    print(json.dumps(result))
    raise SystemExit(0 if result["status"] == "PASS" else 1)
