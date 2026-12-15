"""Read-only Bronze snapshot to compact hourly Silver and Gold for the historical dashboard."""
from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP, localcontext
from pathlib import Path

import duckdb

from evaluation.bench.bronze_convert import file_hash, load_profile, utc

ROOT = Path(__file__).resolve().parents[2]
SOURCE = Path("A:/finobs-data/bronze_snapshot_final")
INDEX = ROOT / "reports/snapshot-index/194418672198530857-laptop-dir-20261212"
OUT = ROOT / "data/history-194418672198530857"
FIRST = "2026-12-05T11"
VERSION = 1


def groups():
    profile = load_profile(INDEX / "provenance.json")
    prov = json.loads((INDEX / "provenance.json").read_bytes())
    index = INDEX / "active_index.csv"
    if profile["name"] != "laptop-dir-20261212" or file_hash(index) != profile["index_sha256"]:
        raise ValueError("Unverified index")
    for key in ("metadata", "manifest_list"):
        name = prov["metadata_file" if key == "metadata" else key]
        if file_hash(SOURCE / "trades_raw/metadata" / name) != prov[key + "_sha256"]:
            raise ValueError("Unverified snapshot metadata")
    seen = set()
    slots = defaultdict(list)
    total = 0
    with index.open(encoding="utf-8-sig") as stream:
        for row in csv.DictReader(stream):
            name = row["path"]
            if (name in seen or not name.startswith("trades_raw/data/") or ".." in Path(name).parts
                    or row["problem"] or row["present_in_archive"] != "True"):
                raise ValueError("Invalid active file reference")
            seen.add(name)
            total += int(row["record_count"])
            hour = utc(row["event_min"]).replace(minute=0, second=0, microsecond=0)
            end = utc(row["event_max"])
            if hour > end or row["source"] not in ("binance", "coinbase"):
                raise ValueError("Invalid event bounds/source")
            item = ((SOURCE / name).as_posix(), int(row["file_size_in_bytes"]))
            while hour <= end:
                slots[hour.isoformat()[:13], row["source"]].append(item)
                hour += timedelta(hours=1)
    if len(seen) != 52634 or total != 123535902:
        raise ValueError("Active index totals changed")
    return slots


def parse(db, hour, source):
    # Read the envelope once. Check exact representability before reducing precision for compact storage.
    dt = datetime.fromisoformat(hour).replace(tzinfo=timezone.utc)
    db.execute("""
    CREATE TEMP TABLE parsed AS
    WITH decoded AS (
      SELECT source, symbol, symbol_canonical, event_id, event_ts, ingest_ts, kafka_partition, kafka_offset,
        kafka_topic, json_transform(payload,
          '{"payload":{"t":"BIGINT","trade_id":"BIGINT","p":"VARCHAR","q":"VARCHAR","price":"VARCHAR",
             "size":"VARCHAR","side":"VARCHAR","m":"BOOLEAN"},"transport":{"is_snapshot":"BOOLEAN"}}') j
      FROM raw WHERE event_ts >= ? AND event_ts < ?
    ), fields AS (
      SELECT * EXCLUDE (j), IF(source='binance', j.payload.t, j.payload.trade_id) trade_id,
        IF(source='binance', j.payload.p, j.payload.price) p,
        IF(source='binance', j.payload.q, j.payload.size) q,
        IF(source='binance', IF(j.payload.m,'sell','buy'),lower(j.payload.side)) AS side,
        coalesce(j.transport.is_snapshot,false) is_snapshot
      FROM decoded
    )
    SELECT * EXCLUDE(p,q), CAST(p AS DECIMAL(18,8)) AS price, CAST(q AS DECIMAL(18,8)) AS qty,
      (p::DECIMAL(38,18) != p::DECIMAL(18,8) OR q::DECIMAL(38,18) != q::DECIMAL(18,8)) AS lost,
      ingest_ts > event_ts + INTERVAL 600 SECOND AS late
    FROM fields
    """, [dt, dt + timedelta(hours=1)])
    bad = db.execute("""
      SELECT count(*) FROM parsed WHERE source IS DISTINCT FROM ? OR trade_id IS NULL OR price IS NULL
        OR qty IS NULL OR lost OR symbol IS NULL OR symbol_canonical IS NULL OR ingest_ts IS NULL
        OR event_id IS DISTINCT FROM source || ':' || symbol || ':' || trade_id::VARCHAR
    """, [source]).fetchone()[0]
    if bad:
        raise ValueError(f"{bad} invalid or imprecise rows in {source} {hour}")


def write_silver(db, target):
    db.execute("""
        COPY (SELECT * EXCLUDE(lost, late), split_part(symbol_canonical,'-',1) || '/USD' AS symbol_std,
                split_part(symbol_canonical,'-',2) AS quote_asset
              FROM parsed WHERE NOT late
              QUALIFY row_number() OVER (PARTITION BY symbol, trade_id ORDER BY ingest_ts, kafka_offset)=1)
        TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """, [str(target)])


def amounts(quote, volume):
    with localcontext() as ctx:
        ctx.prec = 90
        ctx.rounding = ROUND_HALF_UP
        return str(quote.quantize(Decimal("1e-6"))), str((quote / volume).quantize(Decimal("1e-18")))


def summaries(db, target):
    db.read_parquet(str(target)).create_view("silver")
    counts = db.sql("""
        WITH b AS (SELECT symbol,symbol_canonical,date_trunc('minute',event_ts) AS minute,
            count(*) AS bronze,countif(late) AS late FROM parsed GROUP BY ALL),
        s AS (SELECT symbol,symbol_canonical,date_trunc('minute',event_ts) AS minute,
            count(*) AS kept FROM silver GROUP BY ALL)
        SELECT b.*,coalesce(s.kept,0) FROM b LEFT JOIN s USING(symbol,symbol_canonical,minute)
        ORDER BY symbol,minute
    """).fetchall()
    bars = db.sql("""
        SELECT symbol_canonical, symbol_std, date_trunc('minute',event_ts) AS minute,
          arg_min(price,(event_ts,trade_id)), max(price), min(price), arg_max(price,(event_ts,trade_id)),
          sum(qty), sum(price::DECIMAL(19,8)*qty), count(*), min(trade_id), max(trade_id)
        FROM silver GROUP BY ALL ORDER BY symbol_canonical,minute
    """).fetchall()
    out = []
    for canonical, std, minute, op, hi, lo, close, volume, quote, n, first, last in bars:
        q, vwap = amounts(quote, volume)
        out.append([canonical, std, minute.isoformat(), str(op), str(hi), str(lo), str(close),
                    str(volume), q, vwap, n, first, last])
    metrics = [[s, c, m.isoformat(), b, late, kept] for s, c, m, b, late, kept in counts]
    bronze, late, kept = [sum(c[i] for c in counts) for i in (3, 4, 5)]
    if sum(b[10] for b in out) != kept or bronze < kept + late:
        raise ValueError("Inconsistent Silver or Gold counts")
    return dict(bronze=bronze, late=late, silver=kept, duplicates=bronze-late-kept,
                ohlcv=len(out), bars=out, minutes=metrics)


def process(hour, source, files, threads):
    start = time.monotonic()
    key = f"{hour}-{source}"
    summary = OUT / (key + ".json")
    if summary.exists():
        previous = json.loads(summary.read_bytes())
        saved = OUT / previous["file"]
        if (saved.parent != OUT or saved.is_symlink() or previous["version"] != VERSION
                or previous["hour"] != hour or previous["source"] != source or file_hash(saved) != previous["sha256"]):
            raise ValueError(f"Invalid saved result {key}")
        return previous
    if shutil.disk_usage(OUT).free < 5 * 1024**3:
        raise OSError("Less than 5 GiB free")
    for name, expected in files:
        if os.stat(name).st_size != expected:
            raise ValueError("Parquet size changed")
    pending = OUT / "pending"
    pending.mkdir(exist_ok=True)
    target = pending / (key + "-" + uuid.uuid4().hex + ".parquet")
    config = {"memory_limit": "540MB", "threads": threads, "preserve_insertion_order": False,
              "temp_directory": str(OUT / "tmp"), "max_temp_directory_size": "2GB"}
    with duckdb.connect(config=config) as db:
        db.execute("SET TimeZone='UTC'")
        db.read_parquet([p for p, _ in files], hive_partitioning=False).create_view("raw")
        parse(db, hour, source)
        write_silver(db, target)
        record = summaries(db, target)
    record.update(version=VERSION, hour=hour, source=source, file=target.name, sha256=file_hash(target),
                  seconds=round(time.monotonic() - start, 3))
    tmp = target.with_suffix(".part")
    tmp.write_text(json.dumps(record, separators=(",", ":")), encoding="utf-8")
    target.rename(OUT / target.name)
    tmp.rename(summary)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all", action="store_true", help="Process every hour of the pinned snapshot")
    parser.add_argument("--threads", type=int, default=3)
    args = parser.parse_args()
    slots = groups()
    OUT.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    n = 0
    keys = sorted(slots, key=lambda pair: (pair[0] != FIRST, pair[0][:10] != FIRST[:10], pair[0] < "2026-12-02", pair))
    print("planned", len(keys), "hour/source groups", flush=True)
    for i, (hour, source) in enumerate(keys, 1):
        if not args.all and hour != FIRST:
            continue
        try:
            rec = process(hour, source, slots[hour, source], args.threads)
        except duckdb.OutOfMemoryException:
            rec = process(hour, source, slots[hour, source], 1)
        n += rec["bronze"]
        print(i, hour, source, *(rec[k] for k in ("bronze", "silver", "late", "duplicates", "ohlcv", "seconds")),
              "total", n, "elapsed", round(time.monotonic()-started, 2), flush=True)
    if args.all and n != 123535902:
        raise ValueError(f"Unexpected row count {n}")


if __name__ == "__main__":
    main()
