"""Check the hourly export, then publish an immutable DuckDB database for the local API."""
from __future__ import annotations

import csv
import json
import tempfile
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

from evaluation.bench.bronze_convert import SNAPSHOT_ID, file_hash
from tools.e2e.bulk_history import INDEX, OUT, VERSION, amounts, groups

DB = OUT / "dashboard.duckdb"


def verify(db, key, entry, seen):
    hour, source = key
    file = OUT / entry["file"]
    if (file.parent != OUT or file.is_symlink() or entry["version"] != VERSION
            or (entry["hour"], entry["source"]) != key or file_hash(file) != entry["sha256"]):
        raise ValueError(f"Invalid Silver artifact {key}")
    db.read_parquet(str(file)).create_view("s", replace=True)
    rows = db.sql("""
        SELECT symbol_canonical,symbol_std,date_trunc('minute',event_ts) m,
          first(price ORDER BY event_ts,trade_id),max(price),min(price),
          first(price ORDER BY event_ts DESC,trade_id DESC),sum(qty),sum(price::decimal(26,8)*qty::decimal(26,8)),
          count(*),min(trade_id),max(trade_id)
        FROM s GROUP BY ALL ORDER BY symbol_canonical,m
    """).fetchall()
    if len(rows) != len(entry["bars"]):
        raise ValueError(f"Missing candle {key}")
    minutes = {(c, ts): kept for _, c, ts, _, _, kept in entry["minutes"] if kept}
    ranges = {}
    for row, saved in zip(rows, entry["bars"], strict=True):
        canonical, std, m, op, hi, lo, close, qty, total, n, low, high = row
        q, vw = amounts(total, qty)
        if ([canonical, std, m.isoformat(), str(op), str(hi), str(lo), str(close), str(qty), q, vw,
             n, low, high] != saved or minutes.pop((canonical, m.isoformat())) != n
                or m.isoformat()[:13] != hour or std != canonical.split("-")[0] + "/USD"
                or canonical.split("-")[1] not in ("USD", "USDT", "USDC")):
            raise ValueError(f"Candle mismatch {key}")
        prev_lo, prev_hi = ranges.get(canonical, (low, high))
        ranges[canonical] = min(prev_lo, low), max(prev_hi, high)
    if minutes or sum(r[9] for r in rows) != entry["silver"]:
        raise ValueError(f"Minute count mismatch {key}")
    for canonical, (low, high) in ranges.items():
        history = seen[source, canonical]
        for a, b, path in history:
            if low <= b and high >= a:
                matches = db.execute("""
                    SELECT count(*) FROM s JOIN read_parquet(?) t USING(symbol,trade_id)
                    WHERE s.symbol_canonical=?
                """, [str(path), canonical]).fetchone()[0]
                if matches:
                    raise ValueError(f"{matches} cross-hour duplicates {source} {canonical} {hour}")
        history.append((low, high, file))


def load(db, path, name, schema):
    db.execute(f"CREATE TABLE {name} ({schema})")
    db.execute(f"COPY {name} FROM ? (FORMAT CSV, HEADER false)", [str(path)])


def arrivals(db, files):
    """Metric scope is accepted, non-snapshot Silver only. Bucket by original receipt time."""
    db.execute("""CREATE TABLE arrivals(source VARCHAR,symbol_canonical VARCHAR,minute TIMESTAMPTZ,
                  n BIGINT,p95 DOUBLE,latest TIMESTAMPTZ)""")
    slots = defaultdict(list)
    for name in files:
        low, high = db.execute("SELECT min(ingest_ts), max(ingest_ts) FROM read_parquet(?)", [name]).fetchone()
        if low is None:
            continue
        start = low.replace(minute=0, second=0, microsecond=0)
        while start <= high:
            slots[start].append(name)
            start += timedelta(hours=1)
    for start, paths in slots.items():
        db.execute("""
            INSERT INTO arrivals
            SELECT source,symbol_canonical,date_trunc('minute',ingest_ts) AS minute,
              count(*),quantile_disc(epoch_us(ingest_ts)-epoch_us(event_ts),0.95)/1000.0,max(ingest_ts)
            FROM read_parquet(?) WHERE NOT is_snapshot AND ingest_ts >= ? AND ingest_ts < ?
            GROUP BY ALL
        """, [paths, start, start + timedelta(hours=1)])
    db.execute("""
        CREATE TABLE receipt AS
        WITH span AS (
            SELECT source,symbol_canonical,unnest(generate_series(min(minute),max(minute),interval 1 minute)) minute_ts
            FROM arrivals GROUP BY source,symbol_canonical
        )
        SELECT source,symbol_canonical,minute_ts+interval 1 minute observed_at,n,p95,
            epoch((minute_ts+interval 1 minute) -
                max(latest) OVER(PARTITION BY source,symbol_canonical ORDER BY minute_ts)) AS age
        FROM span LEFT JOIN (SELECT * EXCLUDE(minute),minute AS minute_ts FROM arrivals)
        USING(source,symbol_canonical,minute_ts)
    """)
    db.execute("DROP TABLE arrivals")
    return db.sql("SELECT sum(n) FROM receipt").fetchone()[0]


def publish(work, keys):
    start = time.monotonic()
    dest = work / DB.name
    config = {"threads": 2, "memory_limit": "420MB", "preserve_insertion_order": False}
    totals = defaultdict(Counter)
    seen = defaultdict(list)
    files = []
    with duckdb.connect(str(dest), config=config) as db:
        db.execute("SET TimeZone='UTC'")
        bars, counts = work / "bars.csv", work / "counts.csv"
        with bars.open("x", newline="") as f, counts.open("x", newline="") as g:
            writer, counter = csv.writer(f), csv.writer(g)
            for i, (hour, src) in enumerate(keys, 1):
                data = json.loads((OUT / f"{hour}-{src}.json").read_bytes())
                verify(db, (hour, src), data, seen)
                files.append(str(OUT / data["file"]))
                writer.writerows([src] + row for row in data["bars"])
                counter.writerows([src] + row for row in data["minutes"])
                for k in ("bronze", "silver", "duplicates", "late", "ohlcv"):
                    totals[src][k] += data[k]
                if i % 25 == 0:
                    print("verified", i, "of", len(keys), flush=True)
        db.execute("DROP VIEW s")
        load(db, bars, "bars", """
            source VARCHAR,symbol_canonical VARCHAR,symbol_std VARCHAR,minute TIMESTAMPTZ,
            open DECIMAL(18,8),high DECIMAL(18,8),low DECIMAL(18,8),close DECIMAL(18,8),
            volume DECIMAL(38,8),quote_volume DECIMAL(38,6),vwap DECIMAL(38,18),
            trade_count BIGINT,first_trade_id BIGINT,last_trade_id BIGINT""")
        load(db, counts, "counts", """
            source VARCHAR,symbol VARCHAR,symbol_canonical VARCHAR,minute TIMESTAMPTZ,
            bronze BIGINT,late BIGINT,silver BIGINT""")
        db.execute("""
            CREATE TABLE spread AS
            SELECT a.symbol_std, a.minute, a.close price_binance, b.close price_coinbase,
                (a.close+b.close)*0.5 AS median_price,
                abs(a.close-b.close)*20000.0/(a.close+b.close) AS spread_bps
            FROM bars a JOIN bars b USING(symbol_std,minute)
            WHERE a.source='binance' AND b.source='coinbase'
        """)
        expected = json.loads((INDEX / "provenance.json").read_bytes())["records_by_source"]
        for src, n in expected.items():
            r = totals[src]
            actual = db.execute("SELECT sum(bronze),sum(late),sum(silver) FROM counts WHERE source=?", [src]).fetchone()
            gold = db.execute("SELECT count(*),sum(trade_count) FROM bars WHERE source=?", [src]).fetchone()
            if (r["bronze"] != n or n != r["silver"] + r["late"] + r["duplicates"]
                    or actual != (n, r["late"], r["silver"]) or gold != (r["ohlcv"], r["silver"])):
                raise ValueError(f"Totals mismatch: {src}")
        combined = sum(totals.values(), Counter())
        combined["spread"] = db.sql("SELECT count(*) FROM spread").fetchone()[0]
        combined["non_snapshot_silver"] = arrivals(db, files)
        report = dict(snapshot_id=SNAPSHOT_ID, mode="historical", backend="duckdb", verified_groups=len(keys),
                      sources=dict(totals), totals=combined, published_at=datetime.now(timezone.utc).isoformat(),
                      verification_seconds=round(time.monotonic()-start, 3))
        db.execute("CREATE TABLE summary AS SELECT ? AS report", [json.dumps(report)])
    return report


def main():
    if DB.exists():
        raise FileExistsError("Dashboard already published")
    keys = sorted(groups())
    if not all((OUT / f"{hour}-{source}.json").exists() for hour, source in keys):
        raise ValueError("Missing hourly files")
    with tempfile.TemporaryDirectory(dir=OUT) as d:
        work = Path(d)
        result = publish(work, keys)
        (work / DB.name).rename(DB)
        print(json.dumps(result))


if __name__ == "__main__":
    main()
