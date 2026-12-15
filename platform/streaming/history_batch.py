"""Historical Spark job. The batch catalog is isolated from both live and replay tables."""
import hashlib
import json
import os
import time
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import functions as F

import bronze_trades as bt
import silver_gold as sg

ROOT = Path("/input")
TABLES = (sg.SILVER, sg.OHLCV, sg.SPREAD)
FIRST = date(2026, 11, 23)


def manifest(day):
    folder = ROOT / day
    marker = folder / "ready.json"
    deadline = time.monotonic() + 3600
    while not marker.exists():
        if time.monotonic() > deadline:
            raise TimeoutError(day)
        time.sleep(5)
    body = marker.read_bytes()
    info = json.loads(body)
    return info, hashlib.sha256(body).hexdigest()


def parquet_files(day, info):
    folder = ROOT / day
    files = []
    for name, digest in info["files"].items():
        if Path(name).name != name or not name.endswith(".parquet"):
            raise ValueError("Bad input path")
        path = folder / name
        with path.open("rb") as stream:
            h = hashlib.sha256()
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                h.update(chunk)
        if h.hexdigest() != digest:
            raise ValueError(name)
        files.append(str(path))
    return files


def committed(spark, table, day, digest):
    entries = spark.sql(f"""
        SELECT summary['finobs.input'] AS marker FROM {table}.snapshots
        WHERE summary['finobs.day'] = '{day}'
    """).collect()
    if entries and (len(entries) != 1 or entries[0].marker != digest):
        raise ValueError(f"Conflicting commits for {day} {table}")
    return bool(entries)


def write(df, table, day, digest):
    (df.writeTo(table).option("distribution-mode", "none")
     .option("snapshot-property.finobs.day", day)
     .option("snapshot-property.finobs.input", digest).append())
    print("COMMITTED", day, table, flush=True)


def process(spark, day):
    info, digest = manifest(day)
    expected = info["rows"]
    print("START_DAY", day, expected, flush=True)
    if committed(spark, bt.TABLE, day, digest):
        raw = spark.table(bt.TABLE).where(f"date(event_ts) = DATE '{day}'")
    else:
        raw = spark.read.parquet(*parquet_files(day, info))
    totals = raw.groupBy("source").agg(
        F.count("*").alias("n"),
        F.sum(F.expr("int(ingest_ts > event_ts + INTERVAL 600 SECONDS)")).alias("late"),
        F.sum(F.expr(f"int(event_ts IS NULL OR ingest_ts IS NULL OR date(event_ts) <> DATE '{day}')"))
        .alias("bad"),
    ).collect()
    if {r.source: r.n for r in totals} != expected or any(r.bad for r in totals):
        raise ValueError("Unexpected source, day or count")
    if all(r.n == r.late for r in totals):
        print("ALL_LATE", day, sum(expected.values()), flush=True)
        return sum(expected.values())
    if not committed(spark, sg.SILVER, day, digest):
        rows, _ = sg.clean(sg.parse_bronze(raw))
        write(rows.coalesce(9).sortWithinPartitions("source", "symbol", "event_ts", "trade_id"),
              sg.SILVER, day, digest)
    silver = spark.table(sg.SILVER).where(f"date(event_ts) = DATE '{day}'")
    counts = {r.source: r.n for r in silver.groupBy("source").agg(F.count("*").alias("n")).collect()}
    if not committed(spark, sg.OHLCV, day, digest):
        write(sg.ohlcv(silver).coalesce(1), sg.OHLCV, day, digest)
    bars = spark.table(sg.OHLCV).where(f"date(minute) = DATE '{day}'")
    candles = bars.groupBy("source").agg(F.sum("trade_count").alias("n"), F.count("*").alias("bars")).collect()
    if {r.source: r.n for r in candles} != counts:
        raise ValueError("Inconsistent candles")
    if not committed(spark, sg.SPREAD, day, digest):
        write(sg.spread(bars).coalesce(1), sg.SPREAD, day, digest)
    print("DONE_DAY", json.dumps(dict(day=day, bronze=expected, late={r.source: r.late for r in totals},
                                      silver=counts, bars={r.source: r.bars for r in candles})), flush=True)
    return sum(expected.values())


def bronze(spark, day):
    info, digest = manifest(day)
    expected = info["rows"]
    if not committed(spark, bt.TABLE, day, digest):
        # Stage files are already ordered by source. Fanout accommodates a file crossing sources.
        rows = spark.read.parquet(*parquet_files(day, info)).coalesce(8)
        (rows.writeTo(bt.TABLE).option("distribution-mode", "none").option("fanout-enabled", "true")
         .option("snapshot-property.finobs.day", day)
         .option("snapshot-property.finobs.input", digest).append())
    totals = (spark.table(bt.TABLE).where(f"date(event_ts) = DATE '{day}'")
              .groupBy("source").count().collect())
    if {r.source: r["count"] for r in totals} != expected:
        raise ValueError("Inconsistent Bronze counts")
    print("BRONZE_OK", day, digest, sum(expected.values()), flush=True)
    return sum(expected.values())


def main():
    if os.getenv("FINOBS_BATCH") != "194418672198530857":
        raise RuntimeError("Run only in the isolated batch project")
    spark = sg.session("FinObs-Batch-194418672198530857")
    try:
        spark.sparkContext.setLogLevel("WARN")
        spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
        spark.sql(bt.DDL)
        for table in (*TABLES, bt.TABLE):
            if spark.sql(f"SELECT 1 FROM {table}.snapshots WHERE summary['finobs.input'] IS NULL LIMIT 1").take(1):
                raise RuntimeError("Unexpected non-batch table")
        task = bronze if os.getenv("FINOBS_BRONZE_ONLY") == "1" else process
        total = sum(task(spark, str(FIRST + timedelta(days=i))) for i in range(15))
        if total != 123535902:
            raise ValueError(total)
        print("BATCH_COMPLETE", total, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
