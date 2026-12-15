"""Đối chiếu pilot BTC một giờ. Chỉ đọc Kafka, Iceberg REST và Trino của finobs-it.

Sau verify, trước replay: python tools/e2e/real_audit.py baseline --pack <gói>
Sau reconcile:           python tools/e2e/real_audit.py check --pack <gói>

Không ghi đè bằng chứng. Khoảng offset và thời gian luôn là [đầu, cuối).
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import sys
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, localcontext
from pathlib import Path
from typing import NamedTuple

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from evaluation.bench.bronze_convert import PROFILE_REGISTRY, file_hash, utc  # noqa: E402
from tools.e2e.real_pilot import REPORTS  # noqa: E402
from tools.e2e.run_e2e import TOPICS, Env, delta, trino_ts, tsql  # noqa: E402

SYMBOLS = {"binance": ("BTCUSDT", "BTC-USDT"), "coinbase": ("BTC-USD", "BTC-USD")}
TABLES = {"bronze": "bronze.trades_raw", "silver": "silver.trades",
          "ohlcv": "gold.ohlcv_1m", "spread": "gold.cross_exchange_spread"}
START = utc("2026-12-05T11:00:00Z")
END = START + timedelta(hours=1)
Q6, Q18 = Decimal("1e-6"), Decimal("1e-18")


def read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def validate_pack(pack: Path, verify: dict) -> dict:
    """Không cho phép gói khác profile, mã, giờ hoặc tệp lạ được replayer đọc thêm."""
    manifest = read_json(pack / "manifest.json")
    name = "laptop-dir-20261212"
    profile = read_json(PROFILE_REGISTRY)["profiles"][name]
    if (manifest.get("classification") != "bronze_reconstructed_capture"
            or manifest["dataset_profile"] != name or manifest["clock"] != "ingest_time"
            or any(manifest[key] != profile[key] for key in ("snapshot_id", "provenance_sha256", "index_sha256"))
            or (utc(manifest["start"]), utc(manifest["end_exclusive"])) != (START, END)
            or verify["contract_invalid"] != 0 or verify["records"] <= 0
            or verify["snapshot_id"] != profile["snapshot_id"] or verify["dataset_profile"] != name):
        raise ValueError("Gói ngoài phạm vi pilot hoặc chưa qua verify")
    if set(manifest["sources"]) != set(SYMBOLS) or {p.name for p in pack.iterdir()} != {
            "manifest.json", "binance.jsonl.gz", "coinbase.jsonl.gz"}:
        raise ValueError("Sai danh sách nguồn/tệp pilot")
    counts = {}
    for src, (symbol, _) in SYMBOLS.items():
        entry = manifest["sources"][src]
        path = pack / f"{src}.jsonl.gz"
        if (set(entry["symbols"]) != {symbol} or entry["symbols"][symbol] <= 0 or entry["file"] != path.name
                or path.is_symlink() or entry["sha256"] != file_hash(path)):
            raise ValueError(f"Sai symbol, kích thước mẫu hoặc checksum gói {src}")
        counts[f"{src}|{symbol}"] = entry["symbols"][symbol]
    if counts != verify["by_symbol"] or sum(counts.values()) != verify["records"]:
        raise ValueError("Số bản ghi manifest khác verify")
    return manifest


def event_window(verify: dict) -> tuple[datetime, datetime]:
    """Lọc pack theo ingest_time có thể đưa vào cả phút 10:59 hoặc sau 12:00."""
    lo, hi = map(utc, verify["event_time_range"])
    return (min(START, lo.replace(second=0, microsecond=0)),
            max(END, hi.replace(second=0, microsecond=0) + timedelta(minutes=1)))


def window_where(layer: str, window: tuple[datetime, datetime]) -> str:
    if layer in ("bronze", "silver"):
        field = "event_ts"
        where = "((source='binance' AND symbol='BTCUSDT') OR (source='coinbase' AND symbol='BTC-USD'))"
    else:
        field, where = "minute", "symbol_std='BTC/USD'"
    return f"{where} AND {field} >= {tsql(window[0])} AND {field} < {tsql(window[1])}"


def window_counts(env: Env, window: tuple[datetime, datetime]) -> dict:
    # Env.q1 thay lỗi SQL bằng giá trị mặc định. Lỗi truy vấn không được tính là cửa sổ rỗng.
    return {layer: env.q(f"SELECT count(*) AS n FROM iceberg.{table} WHERE {window_where(layer, window)}")[0]["n"]
            for layer, table in TABLES.items()}


def table_info(meta: dict, layer: str) -> dict:
    """Lưu đúng schema, partition spec hiện hành và số liệu vật lý, bỏ location/credentials."""
    schema = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
    spec = next(s for s in meta["partition-specs"] if s["spec-id"] == meta["default-spec-id"])
    fields = {f["name"]: f["type"].replace(" ", "") for f in schema["fields"]}
    names = {f["id"]: f["name"] for f in schema["fields"]}
    parts = [f"{p['transform']}({names[p['source-id']]})" for p in spec["fields"]]
    expected_parts = (["identity(source)", "day(event_ts)"] if layer == "bronze"
                      else ["day(event_ts)"] if layer == "silver" else ["day(minute)"])
    expected = {}
    for kind, keys in {
        "string": {"bronze": "source symbol symbol_canonical event_id payload kafka_topic",
                   "silver": "source symbol symbol_canonical symbol_std quote_asset side event_id kafka_topic",
                   "ohlcv": "source symbol_std symbol_canonical", "spread": "symbol_std"},
        "int": {"bronze": "kafka_partition", "silver": "kafka_partition", "spread": "n_sources"},
        "long": {"bronze": "kafka_offset", "silver": "trade_id kafka_offset",
                 "ohlcv": "trade_count first_trade_id last_trade_id"},
        "timestamptz": {"bronze": "event_ts ingest_ts kafka_ts bronze_ts", "silver": "event_ts ingest_ts silver_ts",
                        "ohlcv": "minute updated_at", "spread": "minute updated_at"},
        "boolean": {"silver": "is_snapshot"},
        "decimal(38,18)": {"silver": "price qty", "ohlcv": "open high low close volume vwap",
                           "spread": "price_binance price_coinbase price_kraken median_price"},
        "decimal(38,6)": {"ohlcv": "quote_volume"},
        "double": {"spread": "spread_bps"},
    }.items():
        expected.update(dict.fromkeys(keys.get(layer, "").split(), kind))
    sid = meta.get("current-snapshot-id", -1)
    snapshots = meta.get("snapshots", [])
    summary = next((s["summary"] for s in snapshots if s["snapshot-id"] == sid), {})
    return {"table_uuid": meta["table-uuid"], "snapshot_id": str(sid), "snapshots": len(snapshots),
            "fields": fields, "partition": parts, "format_version": meta["format-version"],
            "valid": fields == expected and parts == expected_parts and meta["format-version"] == 2,
            **{key: int(summary[key]) if key in summary else None
               for key in ("total-records", "total-files-size", "total-data-files", "total-delete-files")}}


def catalog(env: Env) -> dict:
    out = {}
    for layer, table in TABLES.items():
        namespace, name = table.split(".")
        url = f"{env.u['iceberg_rest']}/v1/namespaces/{namespace}/tables/{name}"
        with urllib.request.urlopen(url, timeout=30) as response:
            out[layer] = table_info(json.load(response)["metadata"], layer)
    return out


def baseline(env: Env, pack: Path, verify: dict) -> dict:
    window = event_window(verify)
    counts = window_counts(env, window)
    tables = catalog(env)
    marks = env.watermarks()
    passed = (all(count == 0 for count in counts.values()) and all(t["valid"] for t in tables.values())
              and set(marks) == set(TOPICS) and all(set(p) == {0, 1, 2} for p in marks.values()))
    return {"status": "PASS" if passed else "FAIL", "window_rows": counts, "iceberg": tables,
            "manifest_sha256": file_hash(pack / "manifest.json"), "verify_sha256": file_hash(env.run_dir / "verify.json"),
            "event_window": [t.isoformat() for t in window], "watermarks": marks}


class Trade(NamedTuple):
    event: datetime
    ingest: datetime
    trade_id: int
    price: Decimal
    qty: Decimal
    side: str
    snapshot: bool
    digest: str


def parse_trade(record: dict, source: str) -> Trade:
    native, canonical = SYMBOLS[source]
    payload = record["payload"]
    if source == "binance":
        trade_id = int(payload["t"])
        price, qty = payload["p"], payload["q"]
        side = "sell" if payload["m"] else "buy"
    else:
        trade_id = int(payload["trade_id"])
        price, qty, side = payload["price"], payload["size"], payload["side"].lower()
    ingest = utc(record["ingest_time"])
    if not (record["source"] == source and record["symbol_native"] == native
            and record["symbol_canonical"] == canonical and trade_id == record["sequence"]
            and record["event_id"] == f"{source}:{native}:{trade_id}"
            and START <= ingest < END and side in ("buy", "sell")):
        raise ValueError("Sai khóa nghiệp vụ, phía giao dịch, symbol hoặc giờ trong gói")
    wire = json.dumps(record, separators=(",", ":"), ensure_ascii=False).encode()
    return Trade(utc(record["event_time"]), ingest, trade_id, Decimal(price), Decimal(qty), side,
                 record["transport"].get("is_snapshot", False), hashlib.sha256(wire).hexdigest())


def trades_for(pack: Path, source: str) -> list[Trade]:
    # Một mã/nguồn nên KafkaSink đưa mọi bản ghi của nguồn vào cùng một partition.
    with gzip.open(pack / f"{source}.jsonl.gz", "rt", encoding="utf-8") as stream:
        rows = [parse_trade(json.loads(line), source) for line in stream if line.strip()]
    # replayer.py sắp xếp lại theo thời điểm khớp + sequence, ổn định khi hòa.
    rows.sort(key=lambda t: (t.event, t.trade_id))
    return rows


def dedup(rows: list[Trade]) -> tuple[set[int], int]:
    """Trên một cặp (source, symbol), giữ offset tương đối của lần đến sớm nhất."""
    first = {}
    late = 0
    for i, t in enumerate(rows):
        if t.ingest - t.event > timedelta(seconds=600):
            late += 1
            continue
        prior = first.get(t.trade_id)
        if prior is None or t.ingest < rows[prior].ingest:
            first[t.trade_id] = i
    return set(first.values()), late


def candles(rows: list[Trade], keep: set[int]) -> dict:
    minutes = defaultdict(list)
    for i, t in enumerate(rows):
        if i in keep:
            minutes[t.event.replace(second=0, microsecond=0)].append(t)
    result = {}
    with localcontext() as ctx:
        ctx.prec = 96
        ctx.rounding = ROUND_HALF_UP
        for minute, group in minutes.items():
            volume = sum(t.qty for t in group)
            quote = sum(t.price * t.qty for t in group)
            if not volume:
                raise ValueError("Nến có tổng khối lượng 0, VWAP không xác định")
            result[minute] = {
                "open": group[0].price, "high": max(t.price for t in group),
                "low": min(t.price for t in group), "close": group[-1].price,
                "volume": volume, "trade_count": len(group),
                "first_trade_id": min(t.trade_id for t in group), "last_trade_id": max(t.trade_id for t in group),
                "quote_volume": quote.quantize(Q6), "vwap": (quote / volume).quantize(Q18),
            }
    return result


def spreads(gold: dict) -> dict:
    result = {}
    with localcontext() as ctx:
        ctx.prec = 96
        for minute in gold["binance"].keys() & gold["coinbase"].keys():
            a, b = (gold[source][minute]["close"] for source in SYMBOLS)
            median = ((a + b) / 2).quantize(Q18, rounding=ROUND_HALF_UP)
            result[minute] = {"price_binance": a, "price_coinbase": b, "price_kraken": None,
                              "n_sources": 2, "median_price": median, "spread_bps": float(abs(a - b) * 10000 / median)}
    return result


def compare(actual: dict, expected: dict) -> list[str]:
    bad = []
    for key, value in expected.items():
        got = actual[key]
        if got is not None:
            if isinstance(value, datetime):
                got = trino_ts(got)
            elif isinstance(value, Decimal):
                got = Decimal(got)
            elif key == "spread_bps" and abs(got - value) <= 1e-6:
                continue
        if got != value:
            bad.append(key)
    return bad


def gold_audit(env: Env, window: tuple[datetime, datetime], gold: dict) -> dict:
    """So từng ô. Lưu phút và cột lệch, không xuất dữ liệu giao dịch."""
    out = {}
    for layer in ("ohlcv", "spread"):
        if layer == "ohlcv":
            fields = "source, symbol_canonical, trade_count, first_trade_id, last_trade_id"
            amounts = "open high low close volume quote_volume vwap"
            expected = {(s, minute): dict(candle, symbol_canonical=SYMBOLS[s][1])
                        for s, table in gold.items() for minute, candle in table.items()}
        else:
            fields = "n_sources, spread_bps"
            amounts = "price_binance price_coinbase price_kraken median_price"
            expected = {("both", minute): s for minute, s in spreads(gold).items()}
        # Tránh ép DECIMAL sang float khi giải mã JSON qua HTTP.
        fields += "".join(f', CAST("{key}" AS varchar) AS "{key}"' for key in amounts.split())
        data = env.q(f"SELECT minute, updated_at, {fields} FROM iceberg.{TABLES[layer]} WHERE {window_where(layer, window)}")
        issues, stats, max_error = [], Counter(), defaultdict(Decimal)
        n = len(expected)
        for row in data:
            key = (row.get("source", "both"), trino_ts(row["minute"]))
            want = expected.pop(key, None)
            bad = compare(row, want) if want else ["unexpected_or_duplicate"]
            if row["updated_at"] is None:
                bad.append("updated_at")
            for field in bad:
                if want and isinstance(want.get(field), Decimal) and row[field] is not None:
                    err = abs(Decimal(row[field]) - want[field])
                    max_error[field] = max(max_error[field], err)
            if bad:
                stats.update(bad)
                issues.append({"source": key[0], "minute": key[1].isoformat(), "fields": bad})
        out[layer] = {"expected": n, "actual": len(data), "missing": len(expected),
                      "errors": dict(stats), "mismatches": issues, "max_abs_error": dict(max_error)}
    return out


def partition_for(state: dict, source: str, count: int) -> dict:
    topic = f"synth.{source}.trade"
    before, after = state["before"][topic], state["after"][topic]
    changed = [pid for pid in before if before[pid] != after[pid]]
    if len(changed) != 1 or after[changed[0]] - before[changed[0]] != count:
        raise ValueError(f"Sai partition hoặc số bản ghi đã phát trên {topic}")
    pid = changed[0]
    return {"topic": topic, "partition": int(pid), "start": int(before[pid]), "end": int(after[pid])}


def kafka_scan(bootstrap: str, part: dict, trades: list[Trade]) -> tuple[dict, list[datetime]]:
    """Đọc từ offset tuyệt đối, không subscribe và không ghi trạng thái consumer group."""
    from confluent_kafka import Consumer, TopicPartition

    reader = Consumer({"bootstrap.servers": bootstrap, "group.id": "finobs-it-readonly-audit",
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "allow.auto.create.topics": False, "auto.offset.reset": "error"})
    errors = Counter()
    ids = set()
    stamps = []
    total_bytes = 0
    try:
        reader.assign([TopicPartition(part["topic"], part["partition"], part["start"])])
        key = SYMBOLS[part["topic"].split(".")[1]][0].encode()
        for i, t in enumerate(trades):
            msg = reader.poll(15)
            if msg is None or msg.error():
                raise RuntimeError(f"Không đọc được Kafka tại offset {part['start'] + i}")
            if msg.offset() != part["start"] + i:
                errors["offset"] += 1
            if msg.key() != key:
                errors["key"] += 1
            wire = msg.value()
            total_bytes += len(wire)
            if hashlib.sha256(wire).hexdigest() != t.digest:
                errors["payload"] += 1
            ids.add(json.loads(wire)["event_id"])
            _, millis = msg.timestamp()
            if millis < 0:
                errors["timestamp"] += 1
            stamps.append(datetime.fromtimestamp(millis / 1000, tz=timezone.utc))
    finally:
        reader.close()
    return ({"actual": len(stamps), "duplicate_event_ids": len(stamps) - len(ids),
             "payload_bytes": total_bytes, "errors": dict(errors)}, stamps)


def count_lag(part: dict, seen: set[int]) -> int:
    """Lag của pilot = end offset trừ offset kế tiếp sau chuỗi liên tục đã ghi vào Bronze."""
    return next((part["end"] - k for k in range(part["start"], part["end"]) if k not in seen), 0)


def trade_audit(env: Env, source: str, part: dict, trades: list[Trade], layer: str,
                keep: set[int], stamps: list[datetime]) -> dict:
    native, canonical = SYMBOLS[source]
    fields = ("lower(to_hex(sha256(to_utf8(payload)))) AS digest, kafka_ts, bronze_ts" if layer == "bronze"
              else "symbol_std, quote_asset, trade_id, cast(price AS varchar) AS price, cast(qty AS varchar) AS qty,"
                   " side, is_snapshot, silver_ts")
    seen, keys = set(), set()
    missing = set(range(len(trades))) if layer == "bronze" else set(keep)
    actual, null_rows = 0, 0
    errors, sample = Counter(), []
    # TrinoClient.query giữ cả kết quả trên RAM. Chia truy vấn theo đoạn offset có kích thước giới hạn.
    for start in range(part["start"], part["end"], 16384):
        end = min(part["end"], start + 16384)
        sql = f"""SELECT event_id, source, symbol, symbol_canonical, event_ts, ingest_ts, kafka_offset, {fields}
                  FROM iceberg.{TABLES[layer]} WHERE kafka_topic = '{part["topic"]}'
                  AND kafka_partition = {part["partition"]} AND kafka_offset >= {start} AND kafka_offset < {end}"""
        for row in env.q(sql):
            actual += 1
            null_rows += any(v is None for v in row.values())
            offset = row["kafka_offset"]
            i = offset - part["start"]
            trade = trades[i]
            target = {"event_id": f"{source}:{native}:{trade.trade_id}", "source": source, "symbol": native,
                      "symbol_canonical": canonical, "event_ts": trade.event, "ingest_ts": trade.ingest}
            if layer == "bronze":
                target.update(digest=trade.digest, kafka_ts=stamps[i])
            else:
                target.update(symbol_std="BTC/USD", quote_asset=canonical.split("-")[1], trade_id=trade.trade_id,
                              price=trade.price, qty=trade.qty, side=trade.side, is_snapshot=trade.snapshot)
            bad = compare(row, target)
            if i not in missing:
                bad.append("duplicate_offset" if offset in seen else "rejected_by_dedup_or_time")
            if row[layer + "_ts"] is None:
                bad.append(layer + "_ts")
            if bad:
                errors.update(bad)
                if len(sample) < 8:
                    sample.append({"offset": offset, "fields": bad})
            missing.discard(i)
            seen.add(offset)
            keys.add(row["event_id"] if layer == "bronze" else (row["source"], row["symbol"], row["trade_id"]))
    if layer == "bronze":
        part["lag"] = count_lag(part, seen)
    return {"expected": len(trades) if layer == "bronze" else len(keep), "actual": actual,
            "missing": len(missing), "null_rows": null_rows, "duplicate_keys": actual - len(keys),
            "duplicate_offsets": actual - len(seen), "errors": dict(errors), "sample": sample}


def audit_source(env: Env, pack: Path, state: dict, source: str) -> tuple[dict, dict, dict]:
    trades = trades_for(pack, source)
    keep, late = dedup(trades)
    part = partition_for(state, source, len(trades))
    kafka, stamps = kafka_scan(env.u["kafka"], part, trades)
    bronze = trade_audit(env, source, part, trades, "bronze", keep, stamps)
    silver = trade_audit(env, source, part, trades, "silver", keep, stamps)
    duplicates = len(trades) - len({t.trade_id for t in trades})
    symbol = SYMBOLS[source][0]
    result = {"symbol": symbol, "input": len(trades), "duplicate_event_ids": duplicates,
              "late": late, "duplicates_dropped": len(trades) - late - len(keep),
              "event_range": [trades[0].event, trades[-1].event],
              "ingest_range": [min(t.ingest for t in trades), max(t.ingest for t in trades)],
              "kafka_range": [min(stamps), max(stamps)], "kafka": kafka, "bronze": bronze, "silver": silver}
    result["valid"] = (not kafka["errors"] and kafka["duplicate_event_ids"] == bronze["duplicate_keys"] == duplicates
                       and silver["duplicate_keys"] == 0 and part["lag"] == 0
                       and all(r["actual"] == r["expected"] and not r["errors"] and not r["null_rows"]
                               and not r["missing"] for r in (bronze, silver)))
    return result, part, candles(trades, keep)


def check(env: Env, pack: Path, verify: dict) -> dict:
    base = read_json(env.run_dir / "baseline.json")
    state = read_json(env.run_dir / "replay-state.json")
    if (base["status"] != "PASS" or base["watermarks"] != state["before"] or state["returncode"] != 0
            or base["manifest_sha256"] != file_hash(pack / "manifest.json")
            or base["verify_sha256"] != file_hash(env.run_dir / "verify.json")):
        raise ValueError("Baseline, gói hoặc watermark không còn khớp")
    if (set(state["after"]) != set(TOPICS)
            or any(set(after) != set(state["before"][topic]) for topic, after in state["after"].items())):
        raise ValueError("Topology Kafka thay đổi")
    producer = json.loads(state["stdout_tail"])["kafka"]
    published = delta(state["before"], state["after"])
    window = event_window(verify)
    counts = window_counts(env, window)
    tables = catalog(env)
    for key, current in tables.items():
        previous = base["iceberg"][key]
        before = 0 if previous["snapshot_id"] == "-1" else previous["total-records"]
        after = 0 if current["snapshot_id"] == "-1" else current["total-records"]
        diff = after - before if before is not None and after is not None else None
        current["delta_records"] = diff
        current["valid"] &= previous["table_uuid"] == current["table_uuid"] and counts[key] == diff
    sources, parts, expected = {}, [], {}
    for source in SYMBOLS:
        sources[source], part, expected[source] = audit_source(env, pack, state, source)
        parts.append(part)
    gold = gold_audit(env, window, expected)
    kafka = {"partitions": parts, "lag": sum(p["lag"] for p in parts),
             "lag_basis": "pilot_end_minus_contiguous_bronze_next_offset", "producer": producer, "published": published}
    expected_topics = {f"synth.{src}.trade": result["input"] for src, result in sources.items()}
    kafka["valid"] = (producer["sent"] == producer["valid"] == producer["delivered"] == verify["records"]
                      and producer["invalid_to_dlq"] == producer["delivery_failed"] == 0
                      and published["synth.dlq"] == 0 and producer["by_topic"] == expected_topics
                      and all(n == expected_topics.get(topic, 0) for topic, n in published.items()))
    ref = verify["expected"]
    totals = {"bronze": ref["bronze"], "silver": ref["silver"], "ohlcv": ref["gold_ohlcv_rows"],
              "spread": ref["gold_spread_rows"]}
    passed = (counts == totals and kafka["valid"] and all(t["valid"] for t in tables.values())
              and all(s["valid"] for s in sources.values())
              and all(not g["errors"] and g["missing"] == 0 for g in gold.values())
              and sum(s["duplicate_event_ids"] for s in sources.values()) == verify["duplicate_event_ids"]
              and sum(s["late"] for s in sources.values()) == ref["silver_late_dropped"]
              and sum(s["duplicates_dropped"] for s in sources.values()) == ref["silver_duplicates_dropped"])
    return {"status": "PASS" if passed else "FAIL", "window_rows": counts, "expected": totals,
            "event_window": base["event_window"], "kafka": kafka, "sources": sources, "gold": gold, "iceberg": tables}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cmd", choices=("baseline", "check"))
    parser.add_argument("--pack", required=True, type=Path)
    args = parser.parse_args(argv)
    pack = args.pack
    run_dir = REPORTS / f"pilot-{pack.name}"
    out = run_dir / ("baseline.json" if args.cmd == "baseline" else "audit.json")
    if out.exists() or (args.cmd == "baseline" and (run_dir / "replay-state.json").exists()):
        parser.error("Đã có kết quả hoặc đã replay, từ chối ghi đè")
    verify = read_json(run_dir / "verify.json")
    validate_pack(pack, verify)
    env = Env(run_dir)
    if env.e.get("COMPOSE_PROJECT_NAME", "finobs-it") != "finobs-it":
        parser.error("Chỉ kiểm tra finobs-it")
    result = baseline(env, pack, verify) if args.cmd == "baseline" else check(env, pack, verify)
    result["at"] = datetime.now(timezone.utc).isoformat()
    text = json.dumps(result, indent=2, ensure_ascii=False, default=str)
    with out.open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(text + "\n")
    print(text)
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
