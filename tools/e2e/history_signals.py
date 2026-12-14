"""Offline daily detector evaluation on the published archive. No alerts leave this process."""
from __future__ import annotations

import json
import time
import uuid
from collections import Counter
from datetime import timedelta
from pathlib import Path

import duckdb

from evaluation.bench.bronze_convert import file_hash, utc
from observability.detectors.runner import _baseline, _observed, alert_id, row_to_observation
from observability.detectors.suite import CONFIG_PATH, load_config, run_suite
from tools.e2e.history_publish import DB


def observations(db, start, end):
    data = []
    for src, symbol, ts, age, delay, n in db.execute("""
        SELECT source,symbol_canonical,observed_at,age,p95,n
        FROM receipt WHERE observed_at>=? AND observed_at<?
    """, [start, end]).fetchall():
        dims = {"source": src, "symbol_canonical": symbol}
        for metric, value in (("last_live_trade_age_seconds", age), ("ingest_delay_p95_ms", delay),
                              ("trade_count_1m", n)):
            if value is not None:
                data.append(row_to_observation(metric, dims, ts, value))
    for src, symbol, ts, close in db.execute("""
        SELECT source,symbol_std,minute + interval 1 minute AS ts, close
        FROM bars WHERE minute>=? AND minute<?
    """, [start - timedelta(minutes=1), end - timedelta(minutes=1)]).fetchall():
        dims = {"source": src, "symbol_std": symbol}
        data.append(row_to_observation("close_price_1m", dims, ts, close))
    return sorted(data, key=lambda r: (r["ts"], r["source"], r["symbol"], r["metric"]))


def evaluate(db, day, config):
    start = utc(day + "T00:00:00Z")
    history = observations(db, start - timedelta(hours=3), start)
    current = observations(db, start, start + timedelta(days=1))
    found = run_suite(current, config, history=history) if current else []
    alerts = []
    for a in found:
        ev = a["evidence"]
        row = {k: a[k] for k in ("detector", "metric", "source", "symbol", "asset", "ts", "detected_at",
                                 "score", "severity")}
        row.update(alert_id=alert_id(a), observed=_observed(a), baseline=_baseline(ev),
                   status="historical", source_trust_score=ev.get("source_trust_score"))
        alerts.append(row)
    return {"date": day, "history_points": len(history), "observations": len(current),
            "by_detector": dict(Counter(a["detector"] for a in alerts)), "alerts": alerts}


def main():
    config = load_config()
    config_hash = file_hash(CONFIG_PATH)
    with duckdb.connect(str(DB), read_only=True, config={"threads": 2, "memory_limit": "192MB"}) as db:
        db.execute("SET TimeZone='UTC'")
        stamp = json.loads(db.sql("SELECT report FROM summary").fetchone()[0])["published_at"]
        days = db.sql("""
            SELECT DISTINCT CAST(ts AS DATE)::VARCHAR d FROM
              (SELECT observed_at ts FROM receipt UNION ALL SELECT minute + INTERVAL 1 MINUTE FROM bars)
        """).fetchall()
        folder = Path(DB).parent / "signals"
        folder.mkdir(exist_ok=True)
        for day in sorted((r[0] for r in days), key=lambda d: (d != "2026-12-05", d)):
            path = folder / (day + ".json")
            if path.exists():
                saved = json.loads(path.read_bytes())
                if saved["published_at"] != stamp or saved["config"] != config_hash:
                    raise ValueError("Different source data or detector configuration")
                continue
            begin = time.monotonic()
            report = evaluate(db, day, config)
            report.update(published_at=stamp, config=config_hash, seconds=round(time.monotonic()-begin, 3))
            tmp = folder / (uuid.uuid4().hex + ".part")
            tmp.write_text(json.dumps(report, allow_nan=False), encoding="utf-8")
            tmp.rename(path)
            print(day, report["observations"], report["by_detector"], report["seconds"], flush=True)


if __name__ == "__main__":
    main()
