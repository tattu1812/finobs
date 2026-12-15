"""C1 on time-aligned Gold prices: observational audit plus paired, in-memory interventions."""

from __future__ import annotations

from collections import Counter, deque
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import math
from pathlib import Path
from statistics import median

from evaluation.bench.bronze_convert import SNAPSHOT_ID, file_hash
from observability.detectors.cross_source import CrossSourceDetector
from observability.detectors.suite import CONFIG_PATH, load_config

ROOT = Path(__file__).resolve().parents[2]
ARCHIVE = ROOT / "data" / f"history-{SNAPSHOT_ID}"
OUTPUT = ROOT / "docs/integration/real-data/evidence/real-c1.json"
SOURCES = ("binance", "coinbase")
SHOCKS_BPS = (-200, -100, -50, 50, 100, 200)
WINDOW = 31  # paired closes including one intervention minute
MINUTE = timedelta(minutes=1)


def ratio(a, b):
    return round(a / b, 6) if b else None


def returns(before, after):
    return [(b / a - 1) * 10000 for a, b in zip(before, after, strict=True)]


def baseline(history, current, config):
    """Price-only baseline with the same floor, robust scale factor and lookback as C1."""
    flagged = set()
    for venue, values, value in zip(SOURCES, history, current, strict=True):
        if len(values) < config["min_samples"]:
            continue
        center = median(values)
        scale = 1.4826 * median(abs(v - center) for v in values)
        if abs(value - center) > max(config["return_threshold_bps"], config["k_mad"] * scale):
            flagged.add(venue)
    return flagged


def inspect_pair(symbol, rows, alerts, config, counts, candidates, moves):
    """No forward-fill. A paired move is only eligible with consecutive observations."""
    history = [deque(maxlen=config["window"]) for _ in SOURCES]
    run = deque(maxlen=WINDOW)
    previous = None
    for ts, prices in rows:
        if any(not math.isfinite(p) or p <= 0 for p in prices):
            raise ValueError("Invalid close price")
        if previous and ts <= previous[0]:
            raise ValueError("Duplicate or unsorted aligned minute")
        c = (ts, symbol) in alerts
        if previous and ts == previous[0] + MINUTE:
            r = returns(previous[1], prices)
            if len(history[0]) >= config["min_samples"]:
                b = bool(baseline(history, r, config))
                counts["minutes"] += 1
                counts["baseline"] += b
                counts["c1"] += c
                moves.setdefault(ts, {})[symbol] = median(r), b, c
            else:
                counts["warmup_alerts"] += c
            for values, ret in zip(history, r, strict=True):
                values.append(ret)
        else:
            counts["gap_or_first_alerts"] += c
            run.clear()
        if previous and ts.date() != previous[0].date():
            run.clear()
        run.append((ts, prices))
        if len(run) == WINDOW:
            # One deterministic window per UTC day and asset, chosen without examining alerts or prices.
            key = (ts.date(), symbol)
            rank = sha256(f"c1-v1/{symbol}/{ts.isoformat()}".encode()).digest()
            if key not in candidates or rank < candidates[key][0]:
                candidates[key] = rank, list(run)
        previous = ts, prices


def market_counts(moves, threshold):
    """Identify market movements without consulting returns or alerts of the asset being tested."""
    by_day = {}
    both = eligible = 0
    market_timestamps = set()
    for ts, readings in moves.items():
        for symbol, (_, b, c) in readings.items():
            others = [r for name, (r, _, _) in readings.items() if name != symbol]
            if len(others) < 3:
                continue
            eligible += 1
            if abs(median(others)) < threshold:
                continue
            market_timestamps.add(ts)
            day = ts.date().isoformat()
            row = by_day.setdefault(day, dict(day=day, minutes=0, baseline=0, c1=0))
            row["minutes"] += 1
            row["baseline"] += b
            row["c1"] += c
            both += b and c
    return dict(
        market_eligible=eligible,
        market_timestamps=[ts.isoformat() for ts in sorted(market_timestamps)],
        market_both=both,
        market_days=[by_day[d] for d in sorted(by_day)],
        **{
            f"market_{key}": sum(row[key] for row in by_day.values()) for key in ("minutes", "baseline", "c1")
        },
    )


def market_sensitivity(moves):
    """Vary the market selection only. The flags for both detectors are immutable here."""
    rows = []
    for threshold in (20, 40, 60, 80, 100):
        obs = market_counts(moves, threshold)
        b, c = obs["market_baseline"], obs["market_c1"]
        rows.append(
            dict(
                threshold_bps=threshold,
                instants=len(obs["market_timestamps"]),
                days=len(obs["market_days"]),
                eligible=obs["market_eligible"],
                minutes=obs["market_minutes"],
                baseline=b,
                c1=c,
                reduction=ratio(b - c, b),
            )
        )
    return rows


def trial(symbol, window, config, shock, target):
    """Only the last close is perturbed. No earlier observation or input file is changed."""
    values = [p for _, p in window]
    values[-1] = tuple(
        price * (1 + shock / 10000 if target in (src, "both") else 1)
        for src, price in zip(SOURCES, values[-1], strict=True)
    )
    changes = [returns(before, after) for before, after in zip(values, values[1:])]
    history = list(zip(*changes[:-1]))
    b = baseline(history, changes[-1], config)
    obs = [
        dict(metric="close_price", symbol=symbol, ts=ts.isoformat(), source=source, value=price)
        for (ts, _), prices in zip(window, values, strict=True)
        for source, price in zip(SOURCES, prices, strict=True)
    ]
    detector = CrossSourceDetector(**{k: v for k, v in config.items() if k != "enabled"})
    c = {a.source for a in detector.detect(obs) if a.ts == obs[-1]["ts"]}
    return {"baseline": b, "c1": c}


def controlled(candidates, config):
    if not candidates:
        raise ValueError("No contiguous windows")
    result = {name: dict(clean=0, market=0, fault=0, target_hits=0) for name in ("baseline", "c1")}
    selected = []
    levels = {abs(k): Counter() for k in SHOCKS_BPS}
    for (_, symbol), (_, window) in sorted(candidates.items()):
        selected.append([symbol, window[-1][0].isoformat()])
        for method, flagged in trial(symbol, window, config, 0, "both").items():
            result[method]["clean"] += bool(flagged)
        for shock in SHOCKS_BPS:
            for target in ("both", *SOURCES):
                kind = "market" if target == "both" else "fault"
                for method, flagged in trial(symbol, window, config, shock, target).items():
                    result[method][kind] += bool(flagged)
                    levels[abs(shock)][method + "_" + kind] += bool(flagged)
                    if kind == "fault":
                        result[method]["target_hits"] += target in flagged
    n = len(candidates)
    market = len(SHOCKS_BPS) * n
    faults = len(SOURCES) * market
    b, c = result["baseline"], result["c1"]
    for row in result.values():
        row.update(recall=ratio(row["fault"], faults), target_recall=ratio(row["target_hits"], faults))
    return dict(
        windows=n,
        market_trials=market,
        fault_trials=faults,
        **result,
        market_reduction=ratio(b["market"] - c["market"], b["market"]),
        recall_delta=ratio(c["fault"] - b["fault"], faults),
        shock_bps=list(SHOCKS_BPS),
        window_minutes=WINDOW,
        by_magnitude=[
            dict(bps=bps, market_trials=2 * n, fault_trials=4 * n, **levels[bps]) for bps in sorted(levels)
        ],
        selected=selected,
    )


def load_signals(folder, stamp, config_hash):
    by_day = []
    by = {field: Counter() for field in ("source", "symbol", "severity")}
    alerts = set()
    for file in sorted(folder.glob("*.json")):
        day = json.loads(file.read_bytes())
        if (day["published_at"], day["config"], day["date"]) != (stamp, config_hash, file.stem):
            raise ValueError(f"Mismatched report {file.name}")
        n = 0
        for a in day["alerts"]:
            if a["detector"] != "cross_source_c1":
                continue
            key = datetime.fromisoformat(a["ts"].replace("Z", "+00:00")), a["symbol"]
            if key in alerts or key[0].date().isoformat() != file.stem or a["source"] not in SOURCES:
                raise ValueError("Unexpected two-source alert")
            alerts.add(key)
            n += 1
            for field, counter in by.items():
                counter[a[field]] += 1
        if day["by_detector"].get("cross_source_c1", 0) != n:
            raise ValueError("Alert count mismatch")
        by_day.append({"day": file.stem, "alerts": n})
    return alerts, dict(
        days=len(by_day),
        alerts=len(alerts),
        by_day=by_day,
        **{f"by_{k}": dict(sorted(v.items())) for k, v in by.items()},
    )


def run(folder=ARCHIVE):
    import duckdb

    path = folder / "dashboard.duckdb"
    config = load_config()
    digest = file_hash(CONFIG_PATH)
    cfg = config["cross_source_c1"]
    counts = dict(minutes=0, baseline=0, c1=0, gap_or_first_alerts=0, warmup_alerts=0)
    moves = {}
    candidates = {}
    pairs = 0
    with duckdb.connect(str(path), read_only=True, config={"threads": 1, "memory_limit": "80MB"}) as db:
        db.execute("SET TimeZone='UTC'")
        info = json.loads(db.sql("SELECT report FROM summary").fetchone()[0])
        if str(info["snapshot_id"]) != SNAPSHOT_ID or not config["frozen"]:
            raise ValueError("Unexpected snapshot or unfrozen detector")
        alerts, stats = load_signals(folder / "signals", info["published_at"], digest)
        matched = 0
        for (symbol,) in db.sql("SELECT DISTINCT symbol_std FROM spread ORDER BY 1").fetchall():
            rows = db.execute(
                """
                SELECT epoch(minute) + 60, price_binance::DOUBLE, price_coinbase::DOUBLE
                FROM spread WHERE symbol_std=? ORDER BY minute
            """,
                [symbol],
            ).fetchall()
            pairs += len(rows)
            timed = [(datetime.fromtimestamp(ts, timezone.utc), (a, b)) for ts, a, b in rows]
            matched += sum((ts, symbol) in alerts for ts, _ in timed)
            inspect_pair(symbol, timed, alerts, cfg, counts, candidates, moves)
    counts.update(market_counts(moves, cfg["market_return_threshold_bps"]))
    if sum(counts[k] for k in ("warmup_alerts", "gap_or_first_alerts", "c1")) != len(alerts):
        raise ValueError("Alert classification does not match archive")
    if matched != len(alerts) or pairs != info["totals"]["spread"] or stats["days"] != 12:
        raise ValueError("Published archive and alert coverage do not agree")
    return dict(
        snapshot_id=SNAPSHOT_ID,
        config_sha256=digest,
        db_sha256=file_hash(path),
        paired_minutes=pairs,
        **stats,
        aligned=counts,
        market_sensitivity=market_sensitivity(moves),
        controlled=controlled(candidates, cfg),
        note="Hai sàn, cảnh báo lịch sử chưa có nhãn. Chỉ các phép gây sốc trên giá thật có nhãn can thiệp.",
    )


if __name__ == "__main__":
    report = run()
    OUTPUT.write_text(
        json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    print(report["aligned"])
    print({k: v for k, v in report["controlled"].items() if k != "selected"})
