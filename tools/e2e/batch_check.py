"""Compare Trino/Iceberg facts with the independent, read-only DuckDB archive."""
import json
import math
import time
from datetime import date, timedelta
from decimal import Decimal

import duckdb

from observability.collectors.trino_client import TrinoClient
from tools.e2e.bulk_history import OUT, ROOT, file_hash
from tools.e2e.history_publish import DB

URL = "http://127.0.0.1:18083"
REPORT = ROOT / "reports/integration/bulk/batch-check.json"
TABLES = ("bronze.trades_raw", "silver.trades", "gold.ohlcv_1m", "gold.cross_exchange_spread")
BAR_VALUES = "open high low close volume quote_volume vwap".split()
SPREAD_VALUES = "price_binance price_coinbase median_price".split()
FIRST = date(2026, 11, 23)


def snapshots(client, tables=TABLES):
    sql = " UNION ALL ".join(
        f"""SELECT '{t}' AS tbl, CAST(snapshot_id AS varchar) AS id
            FROM iceberg.{t.replace('.', '."')}$refs" WHERE name='main'""" for t in tables)
    result = {r["tbl"]: r["id"] for r in client.query(sql)}
    if set(result) != set(tables):
        raise ValueError("Missing snapshot")
    return result


def compare(expected, actual, label, decimals=(), floats=()):
    """Keys come first in the SELECT list. Compare every row in deterministic order."""
    if len(expected) != len(actual):
        raise ValueError(f"{label}: size {len(expected)} != {len(actual)}")
    error = 0.0
    for left, right in zip(expected, actual, strict=True):
        for value, (column, observed) in zip(left, right.items(), strict=True):
            if column in decimals:
                observed = Decimal(observed)
            if column in floats:
                error = max(error, abs(value - observed))
                if math.isclose(value, observed, rel_tol=0, abs_tol=1e-9):
                    continue
            if observed != value:
                raise ValueError(f"{label}: {left[:3]} {column} expected {value} got {observed}")
    return error


def utc_minute(column):
    return f"CAST(floor(to_unixtime({column}) / 60) AS bigint)"


def window(day, column):
    end = day + timedelta(days=1)
    return (f"{column} >= TIMESTAMP '{day} 00:00:00 UTC' AND "
            f"{column} < TIMESTAMP '{end} 00:00:00 UTC'")


def values(columns):
    return ",".join(f'CAST("{k}" AS varchar) AS "{k}"' for k in columns)


def check_bronze(db, client, day):
    prefix = "source,symbol_canonical"
    expected = db.execute(f"""
        SELECT {prefix},epoch_us(minute)//60000000,sum(bronze),sum(late)
        FROM counts WHERE minute::DATE=? GROUP BY ALL ORDER BY 1,2,3""", [day]).fetchall()
    raw = client.query(f"""
        SELECT {prefix},{utc_minute('event_ts')} AS m,count(*) AS n,
        count_if(ingest_ts > event_ts + INTERVAL '600' SECOND) AS late
        FROM iceberg.bronze.trades_raw WHERE {window(day, 'event_ts')}
        GROUP BY 1,2,3 ORDER BY 1,2,3""")
    compare(expected, raw, "bronze")
    return dict(bronze=sum(r["n"] for r in raw), late=sum(r["late"] for r in raw))


def check_market(db, client, day):
    prefix = "source,symbol_canonical"
    result = dict(day=str(day))
    files = []
    for meta in OUT.glob(f"{day}T??-*.json"):
        entry = json.loads(meta.read_bytes())
        path = OUT / entry["file"]
        if path.parent != OUT or file_hash(path) != entry["sha256"]:
            raise ValueError("Changed Silver reference")
        files.append(str(path))
    if not files:
        raise ValueError("Missing Silver reference")
    expected = db.execute(f"""
        SELECT {prefix},epoch_us(event_ts)//60000000,count(*),countif(is_snapshot),countif(side='buy'),
               sum(trade_id),sum(kafka_offset),sum(price),sum(qty)
        FROM read_parquet(?) GROUP BY ALL ORDER BY 1,2,3""", [files]).fetchall()
    rows = client.query(f"""
        SELECT {prefix},{utc_minute('event_ts')} AS m,count(*) AS n,
               count_if(is_snapshot) AS snapshots,count_if(side='buy') AS buys,
               sum(trade_id) AS ids,sum(kafka_offset) AS offsets,
               CAST(sum(price) AS varchar) AS p, CAST(sum(qty) AS varchar) AS q
        FROM iceberg.silver.trades WHERE {window(day, 'event_ts')}
        GROUP BY 1,2,3 ORDER BY 1,2,3""")
    compare(expected, rows, "silver", ("p", "q"))
    result.update(silver=sum(r["n"] for r in rows), snapshots=sum(r["snapshots"] for r in rows))
    ids = "trade_count,first_trade_id,last_trade_id"
    expected = db.execute(f"""
        SELECT {prefix},epoch_us(minute)//60000000,symbol_std,{','.join(BAR_VALUES)},{ids}
        FROM bars WHERE minute::DATE=? ORDER BY 1,2,3""", [day]).fetchall()
    bars = client.query(f"""
        SELECT {prefix},{utc_minute('minute')} AS m,symbol_std,{values(BAR_VALUES)},{ids}
        FROM iceberg.gold.ohlcv_1m WHERE {window(day, 'minute')} ORDER BY 1,2,3""")
    compare(expected, bars, "ohlcv", BAR_VALUES)
    expected = db.execute(f"""
        SELECT symbol_std,epoch_us(minute)//60000000,{','.join(SPREAD_VALUES)},2,true,spread_bps
        FROM spread WHERE minute::DATE=? ORDER BY 1,2""", [day]).fetchall()
    spread = client.query(f"""
        SELECT symbol_std,{utc_minute('minute')} AS m,{values(SPREAD_VALUES)},
               n_sources,price_kraken IS NULL AS no_kraken,spread_bps
        FROM iceberg.gold.cross_exchange_spread WHERE {window(day, 'minute')} ORDER BY 1,2""")
    error = compare(expected, spread, "spread", SPREAD_VALUES, ("spread_bps",))
    result.update(ohlcv=len(bars), spread=len(spread), max_abs_error_bps=error)
    return result


def metadata(client, totals):
    """Require one append per populated UTC day and the same input digests in every layer."""
    output = {}
    bronze = {}
    for table, key in zip(TABLES, ("bronze", "silver", "ohlcv", "spread"), strict=True):
        ns, name = table.split(".")
        commits = client.query(f"""
            SELECT summary['finobs.day'] AS dt, summary['finobs.input'] AS digest, operation AS op
            FROM iceberg.{ns}."{name}$snapshots" """)
        markers = {row["dt"]: row["digest"] for row in commits}
        if key == "bronze":
            bronze = markers
        expected = {str(FIRST + timedelta(days=i)) for i in range(15) if key == "bronze" or i >= 3}
        if (set(markers) != expected or len(commits) != len(expected) or any(r["op"] != "append" for r in commits)
                or any(not h or h != bronze[d] for d, h in markers.items())):
            raise ValueError(f"Unexpected input or snapshot history: {table}")
        files = client.query(f"""
            SELECT count(*) AS files, sum(record_count) AS n, sum(file_size_in_bytes) AS bytes
            FROM iceberg.{ns}."{name}$files" """)[0]
        if files["n"] != totals[key]:
            raise ValueError(f"Unexpected record count in data files: {table}")
        output[table] = dict(commits=len(commits), **files)
    return output


def main():
    start = time.monotonic()
    client = TrinoClient(URL, timeout=300)
    ids = snapshots(client)
    digest = file_hash(DB)
    days = []
    with duckdb.connect(str(DB), read_only=True, config={"threads": 2, "memory_limit": "256MB"}) as db:
        db.execute("SET TimeZone='UTC'")
        ref = json.loads(db.execute("SELECT report FROM summary").fetchone()[0])
        for i in range(15):
            dt = FIRST + timedelta(days=i)
            day = {**check_bronze(db, client, dt), **check_market(db, client, dt)}
            print(json.dumps(day), flush=True)
            days.append(day)
    totals = {k: sum(d[k] for d in days) for k in ("bronze", "late", "silver", "ohlcv", "spread")}
    totals["duplicates"] = totals["bronze"] - totals["late"] - totals["silver"]
    totals["non_snapshot_silver"] = totals["silver"] - sum(d["snapshots"] for d in days)
    if totals != ref["totals"] or totals["bronze"] != 123535902:
        raise ValueError("Aggregate mismatch")
    for table, key in zip(TABLES, ("bronze", "silver", "ohlcv", "spread"), strict=True):
        if client.query(f"SELECT count(*) AS n FROM iceberg.{table}")[0]["n"] != totals[key]:
            raise ValueError("Unexpected rows outside the checked window")
    tables = metadata(client, totals)
    if ids != snapshots(client) or file_hash(DB) != digest:
        raise ValueError("Inputs changed during verification")
    report = dict(snapshot_id=ref["snapshot_id"], totals=totals, days=days, snapshots=ids, tables=tables,
                  duckdb_sha256=digest, seconds=round(time.monotonic()-start, 2), status="PASS")
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    temp = REPORT.with_suffix(".tmp")
    temp.write_text(json.dumps(report, indent=2) + "\n")
    temp.replace(REPORT)
    print(totals, "PASS")


if __name__ == "__main__":
    main()
