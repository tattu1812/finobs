
import json
import gzip
import hashlib
import time
from pathlib import Path
from datetime import datetime
from collections import Counter, defaultdict

import pyarrow.parquet as pq

ROOT = Path("/content/finobs-data/mttd")

selection = json.loads(
    (ROOT / "selection.json").read_text()
)

def parse(ts):
    return datetime.fromisoformat(
        ts.replace("Z", "+00:00")
    )

START = parse(selection["window_start"])
END = parse(selection["window_end"])
EVAL_START = parse(selection["evaluation_start"])

records = []
total_rows = 0
outside_window = 0
t0 = time.perf_counter()

required = {
    "schema_version", "event_id", "source",
    "symbol_native", "symbol_canonical",
    "event_type", "event_time", "ingest_time",
    "sequence", "transport", "payload"
}

for i, item in enumerate(selection["candidate_files"], 1):

    path = ROOT / "parquet" / item["path"]
    parquet = pq.ParquetFile(path)

    assert parquet.metadata.num_rows == item["record_count"]

    for batch in parquet.iter_batches(batch_size=8192):

        for row in batch.to_pylist():

            total_rows += 1
            ingest = row["ingest_ts"]

            if not START <= ingest < END:
                outside_window += 1
                continue

            rec = json.loads(row["payload"])

            assert required <= rec.keys()
            assert rec["source"] == row["source"]
            assert rec["event_id"] == row["event_id"]
            assert rec["symbol_native"] == row["symbol"]
            assert rec["symbol_canonical"] == row["symbol_canonical"]
            assert parse(rec["event_time"]) == row["event_ts"]
            assert parse(rec["ingest_time"]) == ingest
            assert rec["event_type"] == "trade"
            assert isinstance(rec["sequence"], int)
            assert isinstance(rec["payload"], dict)
            assert isinstance(rec["transport"], dict)

            records.append(rec)

    if i % 10 == 0:
        print(f"Processed: {i}/94", flush=True)

assert total_rows == 768121
assert total_rows == len(records) + outside_window

records.sort(
    key=lambda r: (
        parse(r["ingest_time"]),
        r["source"],
        r["event_id"]
    )
)

by_source = Counter()
by_minute = Counter()
by_symbol = Counter()
symbol_minutes = defaultdict(set)
phase_counts = Counter()
event_ids = set()
duplicates = 0

for rec in records:

    ts = parse(rec["ingest_time"])
    minute = ts.strftime("%Y-%m-%d %H:%M")
    source = rec["source"]
    symbol = rec["symbol_native"]
    key = f"{source}:{symbol}"

    by_source[source] += 1
    by_minute[minute] += 1
    by_symbol[key] += 1
    symbol_minutes[key].add(minute)

    phase = "warmup" if ts < EVAL_START else "evaluation"
    phase_counts[phase] += 1

    if rec["event_id"] in event_ids:
        duplicates += 1

    event_ids.add(rec["event_id"])

output = ROOT / "real_trades_60min.jsonl.gz"

with output.open("wb") as raw:
    with gzip.GzipFile(
        filename="",
        fileobj=raw,
        mode="wb",
        mtime=0
    ) as gz:
        for rec in records:
            gz.write(
                (json.dumps(
                    rec,
                    ensure_ascii=False,
                    separators=(",", ":")
                ) + "\n").encode("utf-8")
            )

summary = {
    "snapshot_id": selection["snapshot_id"],
    "window_start": START.isoformat(),
    "window_end": END.isoformat(),
    "candidate_files": len(selection["candidate_files"]),
    "total_rows_read": total_rows,
    "outside_window": outside_window,
    "selected_records": len(records),
    "duplicate_event_ids": duplicates,
    "unique_native_symbols": len({
        r["symbol_native"] for r in records
    }),
    "unique_source_symbol_pairs": len(by_symbol),
    "covered_minutes": len(by_minute),
    "records_by_phase": dict(phase_counts),
    "records_by_source": dict(by_source),
    "records_by_symbol": dict(sorted(by_symbol.items())),
    "minutes_by_symbol": {
        k: len(v)
        for k, v in sorted(symbol_minutes.items())
    },
    "records_by_minute": dict(sorted(by_minute.items())),
    "first_ingest_time": records[0]["ingest_time"],
    "last_ingest_time": records[-1]["ingest_time"],
    "output_bytes": output.stat().st_size,
    "sha256": hashlib.sha256(output.read_bytes()).hexdigest()
}

(ROOT / "conversion_summary.json").write_text(
    json.dumps(summary, indent=2)
)

print(json.dumps(summary, indent=2))
print("Elapsed seconds:", round(time.perf_counter() - t0, 2))

assert len(by_minute) == 60
assert phase_counts["warmup"] > 0
assert phase_counts["evaluation"] > 0

print("MTTD CONVERSION: PASS")
