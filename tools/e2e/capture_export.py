"""Validate FinObs Kraken/VCI captures and export a distinct, auditable trade set."""
import argparse
import csv
import json
import sys
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "platform/contracts"))
from validate import SCHEMA_BY_SOURCE, cross_checks, iter_records, load_validators  # noqa: E402


def export(folder):
    config = json.loads((ROOT / "config/symbols.json").read_bytes())
    validators = load_validators()
    trades = {}
    raw = Counter()
    for where, line in iter_records(folder):
        rec = json.loads(line)
        src = rec["source"]
        symbol = rec["symbol_native"]
        if src not in ("kraken", "vnstock") or symbol not in config[src] or cross_checks(rec):
            raise ValueError(where)
        validators[SCHEMA_BY_SOURCE.get(src, "raw_event")].validate(rec)
        payload = rec["payload"]
        if src == "vnstock":
            price, qty = payload["matchPrice"], payload["matchVol"]
            if datetime.fromisoformat(rec["event_time"]).timestamp() != int(payload["truncTime"]):
                raise ValueError(where)
        else:
            price, qty = payload["price"], payload["qty"]
        if not all(Decimal(v).is_finite() and Decimal(v) > 0 for v in (price, qty)):
            raise ValueError(where)
        raw[src] += 1
        key = rec["event_id"]
        flag = rec["transport"]["is_snapshot"]
        facts = (src, symbol, rec["symbol_canonical"], rec["event_time"], Decimal(price), Decimal(qty))
        rank = (flag, rec["ingest_time"])
        if key in trades:
            old, old_rank, _ = trades[key]
            if facts != old:
                raise ValueError(f"Conflicting trade {where}")
            if old_rank <= rank:
                continue
        trades[key] = facts, rank, line.strip()
    if not trades:
        raise ValueError("No trades")
    out = folder / "verified"
    out.mkdir(exist_ok=False)
    columns = "source,symbol,symbol_canonical,event_ts,price,qty,is_snapshot,ingest_ts,event_id"
    with (out / "trades.csv").open("w", newline="", encoding="utf-8") as f, \
            (out / "envelopes.txt").open("w", encoding="utf-8", newline="\n") as envelopes:
        writer = csv.writer(f)
        writer.writerow(columns.split(","))
        for key, (facts, rank, line) in sorted(trades.items()):
            writer.writerow([*facts, *rank, key])
            envelopes.write(line + "\n")
    with duckdb.connect(config={"threads": 1}) as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("""CREATE TABLE trades(source VARCHAR, symbol VARCHAR, symbol_canonical VARCHAR,
                   event_ts TIMESTAMPTZ,price DECIMAL(38,18),qty DECIMAL(38,18),is_snapshot BOOLEAN,
                   ingest_ts TIMESTAMPTZ,event_id VARCHAR PRIMARY KEY)""")
        db.execute("COPY trades FROM ? (FORMAT CSV, HEADER)", [str(out / "trades.csv")])
        db.execute("COPY trades TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(out / "trades.parquet")])
        for key, price, qty in db.execute("SELECT event_id,price,qty FROM read_parquet(?)",
                                         [str(out / "trades.parquet")]).fetchall():
            if (price, qty) != trades[key][0][-2:]:
                raise ValueError("Loss of decimal precision")
        data = db.sql("""SELECT source,symbol,count(*) AS n,countif(NOT is_snapshot) AS live,
                         min(event_ts),max(event_ts) FROM trades GROUP BY ALL ORDER BY 1,2""").fetchall()
    by_source = {}
    for src in sorted(raw):
        rows = [row for row in data if row[0] == src]
        total, live = sum(r[2] for r in rows), sum(r[3] for r in rows)
        by_source[src] = dict(raw=raw[src], distinct=total, duplicates=raw[src]-total, snapshot=total-live,
                              live=live, symbols=len(rows), live_symbols=sum(r[3] > 0 for r in rows),
                              first=min(r[4] for r in rows).isoformat(), last=max(r[5] for r in rows).isoformat())
    with (out / "symbols.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(["source", "symbol", "distinct_trades", "live", "first_utc", "last_utc"])
        writer.writerows(data)
    (out / "summary.json").write_text(json.dumps(by_source, indent=2) + "\n")
    print(json.dumps(by_source))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    export(parser.parse_args().folder)
