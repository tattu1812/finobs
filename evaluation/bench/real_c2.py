"""Read-only, bounded merge of the pinned Binance Bronze stream and official spot trades."""
from __future__ import annotations

import argparse
import importlib.util
import json
import time
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from pyarrow import csv

from evaluation.bench.bronze_convert import SNAPSHOT_ID, file_hash
from observability.reconcile.reconcile import load_tolerances
from tools.e2e.bulk_history import INDEX, ROOT, groups
from tools.e2e.history_publish import DB

# Load the same URL and checksum implementation as the Airflow task. The Python
# stdlib also has a "platform" module, so avoid putting platform/ on sys.path.
_spec = importlib.util.spec_from_file_location("binance_official", ROOT / "platform/batch/binance_official.py")
official = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(official)

SYMBOL = "BTCUSDT"
DAY = date(2026, 12, 5)
DAYS = [date(2026, 11, 27) + timedelta(days=i) for i in range(10)]
WORK = Path("D:/ki1/Big Data/finobs-experiments/c2")
TARGET = ROOT / "docs/integration/real-data/evidence/real-c2.json"
TOL = load_tolerances(ROOT / "config/reconcile.yaml")
SCALE = 10**8
DAY_MS = 86_400_000
BLOCK = 2 << 20
FIELDS = ("official_count", "stream_count", "matched", "missing", "extra", "mismatch", "price_mismatch",
          "qty_mismatch", "time_mismatch", "detected_missing")
EMPTY = np.empty((4, 0), dtype=np.int64)


def epoch(day):
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()) * 1000


def fetch(day, work):
    archive = work / official.file_name(SYMBOL, day)
    url = official.file_url(SYMBOL, day)
    check = archive.with_suffix(".zip.CHECKSUM")
    for path, source in ((check, url + ".CHECKSUM"), (archive, url)):
        if not path.exists():
            part = path.with_suffix(path.suffix + ".part")
            official.download(source, part, 240)
            part.replace(path)
    return archive, url, official.verify(archive, check)


def fixed(col):
    # Decimal(18,8) * 10^8 fits a signed 64-bit integer. No binary floats.
    return pc.cast(pc.multiply_checked(col, pa.scalar(SCALE, pa.int32())), pa.int64()).to_numpy()


def frame(batch, micros):
    if any(c.null_count for c in batch.columns):
        raise ValueError("Missing id, price, qty or timestamp")
    t = batch.column(3).to_numpy()
    return np.stack((batch.column(0).to_numpy(), fixed(batch.column(1)), fixed(batch.column(2)),
                     t // 1000 if micros else t))


def batches(path):
    money = pa.decimal128(18, 8)
    types = {"trade_id": pa.int64(), "price": money, "qty": money, "time": pa.int64()}
    with zipfile.ZipFile(path) as z:
        if z.namelist() != [path.stem + ".csv"]:
            raise ValueError("Unexpected official file")
        with z.open(z.namelist()[0]) as f:
            reader = csv.open_csv(f, read_options=csv.ReadOptions(column_names=official.CSV_COLUMNS,
                                                                block_size=BLOCK, use_threads=False),
                                  convert_options=csv.ConvertOptions(column_types=types, include_columns=list(types)))
            for batch in reader:
                yield frame(batch, micros=True)


def stream(db, day, slots):
    query = """
    SELECT p.t AS id, p.p AS price, p.q AS qty, epoch_ms(event_ts) AS stamp
    FROM (
      SELECT event_ts,
        json_transform_strict(payload, '{"payload":{"t":"BIGINT","p":"DECIMAL(18,8)","q":"DECIMAL(18,8)"}}').payload p
      FROM raw WHERE source='binance' AND symbol='BTCUSDT' AND event_ts>=? AND event_ts<?
    ) ORDER BY id
    """
    for h in range(24):
        dt = datetime(day.year, day.month, day.day, h, tzinfo=timezone.utc)
        files = slots[dt.isoformat()[:13], "binance"]
        if not files or any(Path(p).stat().st_size != size for p, size in files):
            raise ValueError(f"Invalid Bronze input for {dt}")
        db.read_parquet([p for p, _ in files], hive_partitioning=False).create_view("raw", replace=True)
        for batch in db.execute(query, [dt, dt + timedelta(hours=1)]).to_arrow_reader(65536):
            yield frame(batch, micros=False)


def ordered(chunks, base):
    previous = -1
    for chunk in chunks:
        if not chunk.shape[1]:
            continue
        ids, _, _, stamps = chunk
        if ids[0] <= previous or np.any(ids[1:] <= ids[:-1]):
            raise ValueError("Repeated or non-monotonic ID across blocks")
        if stamps.min() < base or stamps.max() >= base + DAY_MS:
            raise ValueError("Data outside requested UTC day")
        previous = ids[-1]
        yield chunk


def summarize(numbers):
    row = {field: int(numbers[field]) for field in FIELDS}
    if (row["matched"] + row["missing"] + row["mismatch"] != row["official_count"]
            or row["matched"] + row["extra"] + row["mismatch"] != row["stream_count"]):
        raise ValueError("Broken trade accounting")
    row["match_ratio"] = row["matched"] / row["official_count"] if row["official_count"] else None
    row["detection_coverage"] = row["detected_missing"] / row["missing"] if row["missing"] else None
    return row


def compare(captured, published, day):
    """Merge by ID over a whole UTC day. An ID is 'detected' iff between stream bounds."""
    base = epoch(day)
    s, o = ordered(captured, base), ordered(published, base)
    left, right = next(s, EMPTY), next(o, EMPTY)
    if not left.shape[1] or not right.shape[1]:
        raise ValueError("Empty input")
    first = left[0, 0]
    counts = {field: np.zeros(1440, dtype=np.int64) for field in FIELDS}

    def add(key, stamp):
        counts[key] += np.bincount((stamp - base) // 60000, minlength=1440)

    while left.shape[1] or right.shape[1]:
        # Consume both sides through the smaller last ID. Thus the next block
        # cannot change an earlier match, even if its time is in another hour.
        end = min(x[0, -1] for x in (left, right) if x.shape[1])
        n, m = [np.searchsorted(x[0], end, side="right") for x in (left, right)]
        a, b = left[:, :n], right[:, :m]
        i = np.searchsorted(a[0], b[0])
        if n:
            matched = (i < n) & (a[0, np.minimum(i, n-1)] == b[0])
        else:
            matched = np.zeros(m, dtype=bool)
        ix = i[matched]
        extra = np.ones(n, dtype=bool)
        extra[ix] = False
        add("official_count", b[3])
        add("stream_count", a[3])
        add("missing", b[3, ~matched])
        add("extra", a[3, extra])
        if left.shape[1]:
            add("detected_missing", b[3, (~matched) & (b[0] > first)])
        same = b[:, matched]
        diffs = [
            np.abs(a[1, ix] - same[1]) > int(TOL["price_tolerance"] * SCALE),
            np.abs(a[2, ix] - same[2]) > int(TOL["qty_tolerance"] * SCALE),
            np.abs(a[3, ix] - same[3]) > TOL["time_tolerance_ms"],
        ]
        for field, mask in zip(("price_mismatch", "qty_mismatch", "time_mismatch"), diffs):
            add(field, same[3, mask])
        bad = diffs[0] | diffs[1] | diffs[2]
        add("mismatch", same[3, bad])
        add("matched", same[3, ~bad])
        left = next(s, EMPTY) if n == left.shape[1] else left[:, n:]
        right = next(o, EMPTY) if m == right.shape[1] else right[:, m:]
    return counts


def window(counts, start=0, stop=1440):
    return summarize({k: a[start:stop].sum() for k, a in counts.items()})


def hourly_volume(counts):
    captured = counts["stream_count"].reshape(24, 60).sum(axis=1)
    published = counts["official_count"].reshape(24, 60).sum(axis=1)
    return [dict(hour_utc=h, stream_count=int(c), official_count=int(p), volume_delta=int(p-c))
            for h, (c, p) in enumerate(zip(captured, published))]


def run_day(db, slots, day, work):
    started = time.monotonic()
    path, url, digest = fetch(day, work)
    counts = compare(stream(db, day, slots), batches(path), day)
    with duckdb.connect(str(DB), read_only=True, config={"threads": 1, "memory_limit": "48MB"}) as ref:
        ref.execute("SET TimeZone='UTC'")
        rows = ref.execute("""SELECT hour(minute)*60+minute(minute),bronze,late FROM counts
            WHERE source='binance' AND symbol=? AND minute::date=? ORDER BY minute""", [SYMBOL, day]).fetchall()
    expected = np.zeros(1440, dtype=np.int64)
    for minute, n, _ in rows:
        expected[minute] = n
    if not np.array_equal(expected, counts["stream_count"]):
        raise ValueError("Bronze counts differ from historical reference")
    row = window(counts)
    row["hourly_volume"] = hourly_volume(counts)
    row["status"] = ("MISSING_IN_STREAM" if row["missing"] else "EXTRA_IN_STREAM" if row["extra"]
                     else "VALUE_MISMATCH" if row["mismatch"] else "OK")
    row.update(date=day.isoformat(), checksum=digest, source_url=url, active_minutes=len(rows),
               late=sum(v for _, _, v in rows), elapsed_seconds=round(time.monotonic()-started, 3))
    if day == DAY:
        start, end = 11 * 60, 12 * 60
        absent = [i for i in range(start, end) if not expected[i] and counts["official_count"][i]]
        row["pilot"] = dict(date=row["date"], hour_utc=11, **window(counts, start, end),
                            missing_minutes_utc=[f"{m//60:02}:{m%60:02}" for m in absent],
                            trades_in_missing_minutes=int(counts["official_count"][absent].sum()))
    return row


def aggregate(days):
    if not days or len({row["date"] for row in days}) != len(days):
        raise ValueError("Need unique daily results")
    daily = []
    for day in days:
        row = {k: v for k, v in day.items() if k != "pilot"}
        # ordered() enforces strictly increasing IDs and rejects the entire day
        # on any duplicate. Frame conversion rejects malformed or null values.
        row.update(stream_duplicates=0, official_duplicates=0, skipped_rows=0,
                   undetected_edges=row["missing"] - row["detected_missing"])
        hours = row["hourly_volume"]
        if [h["hour_utc"] for h in hours] != list(range(24)):
            raise ValueError("Expected one volume count per UTC hour")
        if any(h["volume_delta"] != h["official_count"] - h["stream_count"] for h in hours):
            raise ValueError("Inconsistent hourly volume delta")
        for field in ("stream_count", "official_count"):
            if sum(item[field] for item in hours) != row[field]:
                raise ValueError("Incomplete hourly counts")
        daily.append(row)
    totals = summarize({k: sum(row[k] for row in days) for k in FIELDS})
    totals.update({k: sum(row[k] for row in daily)
                   for k in ("active_minutes", "late", "stream_duplicates", "official_duplicates",
                             "skipped_rows", "undetected_edges")})
    totals["equal_volume_hours"] = sum(h["volume_delta"] == 0 for day in daily for h in day["hourly_volume"])
    return dict(symbol=SYMBOL, start=min(r["date"] for r in daily), end=max(r["date"] for r in daily),
                planned_days=len(DAYS),
                verified_days=len(daily), snapshot_id=SNAPSHOT_ID, config_sha256=file_hash(ROOT / "config/reconcile.yaml"),
                totals=totals, days=daily, index_sha256=file_hash(INDEX / "active_index.csv"),
                pilot=next((row["pilot"] for row in days if "pilot" in row), None),
                note="Đối chiếu theo ngày UTC của sự kiện. Khoảng hở ID đo hồi cứu, chưa đo độ trễ phát hiện trực tiếp.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, default=WORK)
    parser.add_argument("--day", type=date.fromisoformat, choices=DAYS)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    slots = groups()
    days = []
    order = [args.day] if args.day else [DAY] + [d for d in DAYS if d != DAY]
    with duckdb.connect(config={"threads": 1, "memory_limit": "160MB", "preserve_insertion_order": False,
                                "temp_directory": str(args.work / "tmp"), "max_temp_directory_size": "256MB"}) as db:
        db.execute("SET TimeZone='UTC'")
        for day in order:
            row = run_day(db, slots, day, args.work)
            days.append(row)
            print(json.dumps(row), flush=True)
            (args.work / f"{day}.json").write_text(json.dumps(row, indent=2), encoding="utf-8")
    report = aggregate(sorted(days, key=lambda r: r["date"]))
    output = args.out or (args.work / f"report-{args.day}.json" if args.day else TARGET)
    output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps(report["totals"]))


if __name__ == "__main__":
    main()
