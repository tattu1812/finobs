"""Bộ chạy kiểm thử tích hợp end-to-end FinObs trên stack test cách ly (project finobs-it).

    python tools/e2e/run_e2e.py --suite smoke        # golden + smoke live (~10 phút)
    python tools/e2e/run_e2e.py --suite e2e          # golden + faults live + RCA/API/agent (~35 phút)
    python tools/e2e/run_e2e.py --suite recovery     # restart Spark/collector/detector, mất PostgreSQL
    python tools/e2e/run_e2e.py --suite performance  # profile load, độ trễ từng tầng P50/P95/P99
    python tools/e2e/run_e2e.py --suite all

Báo cáo: reports/integration/<run-id>/ (environment.json, service-health.json, data-flow-summary.csv,
test-results.json, fault-injection-results.csv, performance.csv, rca-results.json, summary.md).
Chỉ ghi kết quả THỰC SỰ chạy; bước không chạy được ghi BLOCKED/NOT RUN kèm lý do. Exit code 0 chỉ khi
không có bước FAIL/BLOCKED nào trong suite.

Chờ xử lý bằng polling điều kiện dữ liệu thật (đếm Trino, offset Kafka, bảng alerts) với timeout,
không dùng sleep cố định làm điều kiện xác nhận.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import subprocess
import sys
import time
import traceback
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[2]
for extra in (ROOT, ROOT / "platform" / "ingest"):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

from observability.collectors.trino_client import TrinoClient  # noqa: E402
from tools.e2e import stack  # noqa: E402
from tools.e2e.synthetic import CRYPTO, golden_dataset, expected_layers, parse_ts  # noqa: E402

NS = "synth"
TOPICS = [f"{NS}.{s}.trade" for s in ("binance", "coinbase", "kraken", "vnstock")] + [f"{NS}.dlq"]


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def trino_ts(value: Any) -> datetime:
    """Chuỗi timestamp Trino ('2026-01-06 02:30:00.000000 UTC' hoặc ISO) -> datetime UTC."""
    text = str(value).strip().replace(" UTC", "").replace("Z", "")
    dt = datetime.fromisoformat(text.replace(" ", "T"))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def tsql(dt: datetime) -> str:
    return f"TIMESTAMP '{dt.astimezone(timezone.utc).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]} UTC'"


class Recorder:
    """Gom kết quả từng bước: PASS | FAIL | BLOCKED | NOT RUN | SIMULATED, kèm bằng chứng."""

    def __init__(self, out: Path):
        self.out = out
        self.results: list[dict] = []

    def add(self, step: str, status: str, evidence: Any = None, note: str = "") -> dict:
        row = {"step": step, "status": status, "note": note, "evidence": evidence, "at": iso(now_utc())}
        self.results.append(row)
        print(f"[{status:<9}] {step}" + (f" — {note}" if note else ""), flush=True)
        return row

    def run(self, step: str, fn: Callable[[], tuple[str, Any, str]]) -> dict:
        try:
            status, evidence, note = fn()
        except Exception as exc:  # noqa: BLE001 — một bước lỗi không được làm mất kết quả các bước khác
            return self.add(step, "FAIL", {"exception": repr(exc), "trace": traceback.format_exc()[-3000:]},
                            "ngoại lệ khi chạy")
        return self.add(step, status, evidence, note)

    def write_json(self, name: str, data: Any) -> Path:
        path = self.out / name
        path.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        return path


# ---------------------------------------------------------------------- truy cập stack
class Env:
    def __init__(self, run_dir: Path):
        self.e = stack.env()
        self.u = stack.urls(self.e)
        self.trino = TrinoClient(self.u["trino"], timeout=120)
        self.dsn = self.u["metric_store_dsn"]
        self.run_dir = run_dir
        self.container_reports = f"/reports/{run_dir.name}"

    def q(self, sql: str) -> list[dict]:
        return self.trino.query(sql)

    def q1(self, sql: str, default=None):
        try:
            rows = self.q(sql)
        except Exception:  # noqa: BLE001 — bảng chưa tồn tại lúc đầu
            return default
        if not rows:
            return default
        return next(iter(rows[0].values()))

    def pg(self, sql: str, params: tuple = ()) -> list[tuple]:
        import psycopg

        with psycopg.connect(self.dsn, connect_timeout=5) as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else []

    def watermarks(self) -> dict[str, dict[int, int]]:
        """offset cao nhất từng partition của các topic synth.* (= số bản ghi đã publish, topic không nén)."""
        from confluent_kafka import Consumer, TopicPartition

        consumer = Consumer({"bootstrap.servers": self.u["kafka"], "group.id": "finobs-it-e2e-watermarks",
                             "enable.auto.commit": False})
        try:
            meta = consumer.list_topics(timeout=10)
            out: dict[str, dict[int, int]] = {}
            for topic in TOPICS:
                if topic not in meta.topics:
                    continue
                out[topic] = {}
                for pid in meta.topics[topic].partitions:
                    _lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, pid), timeout=10)
                    out[topic][pid] = hi
            return out
        finally:
            consumer.close()

    def synthetic(self, *args: str, name: str, detach: bool = False, timeout: float = 3600) -> dict | str:
        """Chạy tools/e2e/synthetic.py trong container synthetic-producer (mạng test, Kafka nội bộ)."""
        summary = f"{self.container_reports}/{name}.json"
        cmd = ["run", "--rm", "-T"] + (["-d"] if detach else []) + ["--name", f"finobs-it-synth-{name}",
                                                                   "synthetic-producer", *args,
                                                                   "--summary-out", summary]
        proc = stack.compose(*cmd, profiles=["synthetic"], capture=True, check=False, timeout=timeout)
        if proc.returncode != 0:
            raise RuntimeError(f"synthetic {name} lỗi: {(proc.stderr or proc.stdout)[-1500:]}")
        if detach:
            return f"finobs-it-synth-{name}"
        return json.loads((self.run_dir / f"{name}.json").read_text(encoding="utf-8"))


def poll(fn: Callable[[], Any], ok: Callable[[Any], bool], timeout_s: float, interval_s: float = 5.0,
         label: str = "") -> tuple[bool, Any, float]:
    """Gọi fn tới khi ok(kết quả) hoặc hết giờ. Trả (đạt?, kết quả cuối, giây đã chờ)."""
    start = time.monotonic()
    last = None
    while True:
        try:
            last = fn()
        except Exception as exc:  # noqa: BLE001
            last = exc
        if not isinstance(last, Exception) and ok(last):
            return True, last, time.monotonic() - start
        if time.monotonic() - start > timeout_s:
            return False, last, time.monotonic() - start
        if label:
            print(f"    ... chờ {label}: {last if not isinstance(last, Exception) else repr(last)[:120]}", flush=True)
        time.sleep(interval_s)


def offsets_filter(before: dict[str, dict[int, int]], after: dict[str, dict[int, int]] | None = None) -> str:
    """Điều kiện SQL chọn đúng bản ghi bronze của MỘT lần chạy theo (topic, partition, offset)."""
    parts = []
    for topic, parts_map in before.items():
        for pid, lo in parts_map.items():
            hi = (after or {}).get(topic, {}).get(pid)
            cond = f"(kafka_topic = '{topic}' AND kafka_partition = {pid} AND kafka_offset >= {lo}"
            cond += f" AND kafka_offset < {hi})" if hi is not None else ")"
            parts.append(cond)
    return "(" + " OR ".join(parts) + ")" if parts else "(1=0)"


def delta(before: dict, after: dict) -> dict[str, int]:
    return {t: sum(after.get(t, {}).get(p, 0) - before.get(t, {}).get(p, 0) for p in after.get(t, {}))
            for t in after}


# ---------------------------------------------------------------------- bước: golden (đúng dữ liệu)
def golden_step(env: Env, rec: Recorder, label: str = "golden") -> dict:
    records, info = golden_dataset()
    exp = expected_layers(records)
    before = env.watermarks()
    summary = env.synthetic("--profile", "golden", "--kafka", "kafka:29092", "--namespace", NS, name=label)
    kafka = summary.get("kafka") or {}
    after = env.watermarks()
    published = delta(before, after)
    run_filter = offsets_filter(before, after)
    flow: dict[str, Any] = {"generated": summary["generated"], "sha256": summary["sha256"],
                            "kafka_sent": kafka.get("sent"), "kafka_delivered": kafka.get("delivered"),
                            "kafka_published_by_topic": published, "expected": {k: v for k, v in exp.items()
                                                                               if k not in ("ohlcv", "spread")}}
    rec.add(f"{label}: producer -> Kafka", "PASS" if (kafka.get("delivered") == exp["generated"]
                                                      and published.get(f"{NS}.dlq", 0) == exp["dlq"]
                                                      and sum(published.values()) == exp["generated"]) else "FAIL",
            {"kafka": kafka, "published": published},
            f"sinh {exp['generated']}, giao {kafka.get('delivered')}, DLQ {published.get(f'{NS}.dlq', 0)}")

    expected_bronze = exp["bronze"]
    ok, got, waited = poll(lambda: env.q1(f"SELECT count(*) FROM iceberg.bronze.trades_raw WHERE {run_filter}", 0),
                           lambda n: n == expected_bronze, 420, 10, "bronze")
    flow["bronze_rows"] = got
    flow["kafka_to_bronze_wait_s"] = round(waited, 1)
    rec.add(f"{label}: Kafka -> Bronze (đủ, không trùng offset)", "PASS" if ok else "FAIL",
            {"bronze": got, "expected": expected_bronze, "waited_s": round(waited, 1)})

    dup_offsets = env.q1(f"""SELECT count(*) FROM (SELECT kafka_topic, kafka_partition, kafka_offset, count(*) c
        FROM iceberg.bronze.trades_raw WHERE {run_filter} GROUP BY 1,2,3 HAVING count(*) > 1)""", -1)
    payload_ok = env.q1(f"""SELECT count_if(json_extract_scalar(payload, '$.event_id') = event_id
        AND json_extract_scalar(payload, '$.source') = source) FROM iceberg.bronze.trades_raw WHERE {run_filter}""", 0)
    vn_bronze = env.q1(f"SELECT count(*) FROM iceberg.bronze.trades_raw WHERE {run_filter} AND source='vnstock'", 0)
    ts_ok = env.q1(f"""SELECT count_if(event_ts IS NOT NULL AND ingest_ts IS NOT NULL AND bronze_ts IS NOT NULL
        AND kafka_ts IS NOT NULL) FROM iceberg.bronze.trades_raw WHERE {run_filter}""", 0)
    rec.add(f"{label}: Bronze schema/payload/metadata", "PASS" if (dup_offsets == 0 and payload_ok == expected_bronze
                                                                     and ts_ok == expected_bronze
                                                                     and vn_bronze == exp["vnstock_bronze"]) else "FAIL",
            {"duplicate_offsets": dup_offsets, "payload_envelope_ok": payload_ok, "timestamps_ok": ts_ok,
             "vnstock_bronze": vn_bronze, "vnstock_expected": exp["vnstock_bronze"]})

    lo, hi = parse_ts(info["anchor"]) - timedelta(minutes=5), parse_ts(info["anchor"]) + timedelta(minutes=10)
    silver_sql = (f"SELECT count(*) FROM iceberg.silver.trades WHERE event_ts >= {tsql(lo)} AND event_ts < {tsql(hi)}"
                  f" AND kafka_topic LIKE '{NS}.%'")
    ok, got, waited = poll(lambda: env.q1(silver_sql, 0), lambda n: n == exp["silver"], 420, 10, "silver")
    flow["silver_rows"] = got
    rec.add(f"{label}: Bronze -> Silver (khử trùng, bỏ trễ, chỉ crypto)", "PASS" if ok else "FAIL",
            {"silver": got, "expected": exp["silver"], "late_dropped_expected": exp["silver_late_dropped"],
             "duplicates_dropped_expected": exp["silver_duplicates_dropped"], "waited_s": round(waited, 1)})
    dup_keys = env.q1(f"""SELECT count(*) FROM (SELECT source, symbol, trade_id FROM iceberg.silver.trades
        WHERE event_ts >= {tsql(lo)} AND event_ts < {tsql(hi)} GROUP BY 1,2,3 HAVING count(*) > 1)""", -1)
    late_in_silver = env.q1(f"""SELECT count(*) FROM iceberg.silver.trades WHERE event_id IN
        ({", ".join(repr(e) for e in info['cases']['late'])})""", -1)
    vn_silver = env.q1(f"SELECT count(*) FROM iceberg.silver.trades WHERE source = 'vnstock' AND event_ts >= {tsql(lo)}"
                       f" AND event_ts < {tsql(hi)}", -1)
    rec.add(f"{label}: Silver đúng quy tắc", "PASS" if (dup_keys == 0 and late_in_silver == 0 and vn_silver == 0)
            else "FAIL", {"duplicate_keys": dup_keys, "late_rows_in_silver": late_in_silver,
                          "vnstock_rows_in_silver": vn_silver})

    # Gold: so từng phút với đáp án Decimal độc lập
    gold_sql = f"""SELECT source, symbol_std, CAST(minute AS varchar) AS minute, CAST(open AS varchar) o,
        CAST(high AS varchar) h, CAST(low AS varchar) l, CAST(close AS varchar) c, CAST(volume AS varchar) v,
        CAST(vwap AS double) vwap, trade_count n FROM iceberg.gold.ohlcv_1m
        WHERE minute >= {tsql(lo)} AND minute < {tsql(hi)}"""

    def gold_rows():
        return env.q(gold_sql)

    ok, rows, waited = poll(gold_rows, lambda r: len(r) == exp["gold_ohlcv_rows"], 300, 10, "gold")
    mismatches = []
    for r in rows or []:
        minute = trino_ts(r["minute"])
        e = exp["ohlcv"].get((r["source"], r["symbol_std"], minute))
        if e is None:
            mismatches.append({"unexpected": r})
            continue
        checks = {"open": Decimal(r["o"]) == e["open"], "high": Decimal(r["h"]) == e["high"],
                  "low": Decimal(r["l"]) == e["low"], "close": Decimal(r["c"]) == e["close"],
                  "volume": Decimal(r["v"]) == e["volume"], "trade_count": int(r["n"]) == e["trade_count"],
                  "vwap": abs(float(r["vwap"]) - float(e["vwap"])) <= 1e-6 * float(e["vwap"])}
        if not all(checks.values()):
            mismatches.append({"key": [r["source"], r["symbol_std"], r["minute"]],
                               "failed": [k for k, v in checks.items() if not v], "got": r,
                               "expected": {k: str(v) for k, v in e.items()}})
    flow["gold_ohlcv_rows"] = len(rows or [])
    rec.add(f"{label}: Gold OHLCV/VWAP khớp đáp án độc lập", "PASS" if ok and not mismatches else "FAIL",
            {"rows": len(rows or []), "expected_rows": exp["gold_ohlcv_rows"], "mismatches": mismatches[:10]})

    spread_rows = env.q(f"""SELECT symbol_std, CAST(minute AS varchar) minute, n_sources, spread_bps
        FROM iceberg.gold.cross_exchange_spread WHERE minute >= {tsql(lo)} AND minute < {tsql(hi)}""")
    sp_bad = []
    for r in spread_rows:
        minute = trino_ts(r["minute"])
        e = exp["spread"].get((r["symbol_std"], minute))
        if e is None or e["n_sources"] != r["n_sources"] or abs(e["spread_bps"] - r["spread_bps"]) > 1e-6:
            sp_bad.append({"got": r, "expected": e})
    flow["gold_spread_rows"] = len(spread_rows)
    rec.add(f"{label}: Gold cross-exchange spread", "PASS" if len(spread_rows) == exp["gold_spread_rows"]
            and not sp_bad else "FAIL", {"rows": len(spread_rows), "expected": exp["gold_spread_rows"],
                                         "mismatches": sp_bad[:10]})
    return flow


# ---------------------------------------------------------------------- bước: live + tiêm lỗi
def _base(symbol: str) -> str:
    s = (symbol or "").upper()
    for sep in ("-", "/"):
        if sep in s:
            return s.split(sep)[0]
    return s.removesuffix("USDT")


def match_alerts(truth: list[dict], alerts: list[dict], slack_before_s: int = 60,
                 slack_after_s: int = 420) -> tuple[list[dict], list[dict]]:
    """Ghép alert với ground truth theo (nguồn, tài sản, thời gian). Trả (dòng kết quả, alert báo giả)."""
    used: set[str] = set()
    rows = []
    for gt in truth:
        lo = parse_ts(gt["start_ts"]) - timedelta(seconds=slack_before_s)
        hi = parse_ts(gt["end_ts"]) + timedelta(seconds=slack_after_s)
        base = _base(gt.get("symbol", ""))
        hits = []
        for a in alerts:
            ts = parse_ts(a["ts"])
            if not (lo <= ts <= hi):
                continue
            same_source = gt["source"] in ("all", a["source"])
            same_asset = a["symbol"] in ("all", "") or _base(a["symbol"]) == base
            if same_source and same_asset:
                hits.append(a)
        if gt["kind"] == "market_event":
            hits = [a for a in hits if a["detector"] == "cross_source_c1"]
        for a in hits:
            used.add(a["alert_id"])
        first = min(hits, key=lambda a: a["detected_at"]) if hits else None
        latency = wall_latency = None
        if first is not None and gt.get("phase") == "live":
            # theo thời gian dữ liệu: mốc phút của alert - lúc lỗi bắt đầu
            latency = round((parse_ts(first["detected_at"]) - parse_ts(gt["start_ts"])).total_seconds(), 1)
            # MTTD theo giờ thật: lúc alert được GHI (alerts.recorded_at) - lúc lỗi bắt đầu
            recorded = [parse_ts(a["recorded_at"]) for a in hits if a.get("recorded_at")]
            if recorded:
                wall_latency = round((min(recorded) - parse_ts(gt["start_ts"])).total_seconds(), 1)
        detected = bool(hits)
        if gt["kind"] == "market_event":
            result = "PASS" if not detected else "FAIL"  # mong đợi KHÔNG có alert sự cố dữ liệu
        else:
            result = "PASS" if detected else "FAIL"
        rows.append({
            "scenario_id": gt["scenario_id"], "fault_type": gt["fault_type"], "seed": gt.get("seed"),
            "kind": gt["kind"], "source": gt["source"], "symbol": gt.get("symbol"), "start_ts": gt["start_ts"],
            "end_ts": gt["end_ts"], "affected_records": gt.get("actual_affected_records", gt.get("affected_records")),
            "phase": gt.get("phase"), "expected_detectors": "|".join(gt.get("expected_detectors", [])),
            "actual_detectors": "|".join(sorted({a["detector"] for a in hits})),
            "alert_ids": "|".join(sorted(a["alert_id"] for a in hits))[:400],
            "first_alert_ts": first["ts"] if first else None,
            "detection_latency_s": latency, "detection_latency_wall_s": wall_latency, "false_negative": int(gt["kind"] != "market_event" and not detected),
            "result": result,
        })
    fps = [a for a in alerts if a["alert_id"] not in used]
    return rows, fps


def fetch_alerts(env: Env, start: datetime, end: datetime) -> list[dict]:
    rows = env.pg("""SELECT alert_id, detector, metric, source, symbol, asset, ts, detected_at, severity, score,
                            recorded_at
                     FROM alerts WHERE ts >= %s AND ts < %s ORDER BY ts""", (start, end))
    # detected_at = mốc thời gian DỮ LIỆU của quan sát; recorded_at = giờ thật lúc detector ghi alert
    return [{"alert_id": r[0], "detector": r[1], "metric": r[2], "source": r[3], "symbol": r[4], "asset": r[5],
             "ts": iso(r[6]), "detected_at": iso(r[7]), "severity": r[8], "score": r[9],
             "recorded_at": iso(r[10])} for r in rows]


def wait_no_overlap(env: Env, rec: Recorder, history_minutes: float, label: str) -> None:
    """Chờ (poll điều kiện) tới khi phần lịch sử của lần phát mới [now - history, now) KHÔNG chồng lên dữ liệu
    synthetic live của lần trước. Nếu chồng: gold trộn hai đường giá (C1 báo lệch giả), collector so trade ID
    và lịch sử baseline chéo giữa hai lần chạy (faults-3)."""
    def last_event():
        value = env.q1("SELECT max(event_ts) FROM iceberg.bronze.trades_raw WHERE kafka_topic LIKE 'synth.%'")
        return trino_ts(value) if value else None

    last = last_event()
    if last is None:
        return
    gap = timedelta(minutes=history_minutes + 1)
    ok, _, waited = poll(lambda: now_utc() - gap >= last, bool, 25 * 60, 30,
                         f"chờ hết chồng lấn với lần chạy trước (dữ liệu cuối {iso(last)})")
    rec.add(f"{label}: cách ly thời gian với lần chạy trước", "PASS" if ok else "FAIL",
            {"previous_last_event": iso(last), "history_minutes": history_minutes, "waited_s": round(waited, 1)})


def live_step(env: Env, rec: Recorder, profile: str, seed: int, label: str) -> dict:
    from tools.e2e.synthetic import PROFILES

    wait_no_overlap(env, rec, PROFILES[profile].history_minutes, label)
    before = env.watermarks()
    started = now_utc()
    container = env.synthetic("--profile", profile, "--seed", str(seed), "--kafka", "kafka:29092",
                              "--namespace", NS, "--raw-out", "/data/raw", "--pace", "live", name=label, detach=True)
    summary_path = env.run_dir / f"{label}.json"
    ok, _, waited = poll(lambda: summary_path.exists(), bool, 3600, 15, f"{profile} đang phát ({container})")
    if not ok:
        rec.add(f"{label}: phát dữ liệu live", "FAIL", None, "quá thời gian chờ synthetic-producer")
        return {}
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    after = env.watermarks()
    meta = summary["meta"]
    start, end = parse_ts(meta["start"]), parse_ts(meta["end"])
    kafka = summary.get("kafka") or {}
    published = delta(before, after)
    rec.add(f"{label}: producer synthetic -> Kafka + file raw", "PASS" if kafka.get("delivered") == summary["generated"]
            and sum(published.values()) == summary["generated"] else "FAIL",
            {"generated": summary["generated"], "kafka": kafka, "published": published,
             "raw_files_written": summary.get("raw_files_written"), "send": summary.get("send")})
    run_filter = offsets_filter(before, after)
    valid = sum(v for t, v in published.items() if t != f"{NS}.dlq")
    ok, bronze, waited = poll(lambda: env.q1(f"SELECT count(*) FROM iceberg.bronze.trades_raw WHERE {run_filter}", 0),
                              lambda n: n == valid, 420, 10, "bronze live")
    rec.add(f"{label}: Bronze nhận đủ", "PASS" if ok else "FAIL", {"bronze": bronze, "kafka_valid": valid})

    # Metric + detector: poll tới khi collector đã ghi phút cuối của cửa sổ (trade_count từ file raw,
    # close_price_1m từ gold qua Trino), rồi tới khi số alert ổn định qua >= 1 chu kỳ detector.
    last_minute = (end - timedelta(minutes=1)).replace(second=0, microsecond=0)

    def latest(metric: str):
        rows = env.pg("SELECT max(observed_at) FROM metric_observations WHERE metric_name = %s", (metric,))
        return rows[0][0] if rows and rows[0][0] else None

    ok_m, got_m, waited_m = poll(lambda: (latest("trade_count_1m"), latest("close_price_1m")),
                                 lambda r: r[0] is not None and r[0] >= last_minute and r[1] is not None
                                 and r[1] >= last_minute - timedelta(minutes=2), 600, 15, "collector bắt kịp")
    rec.add(f"{label}: collector bắt kịp cửa sổ", "PASS" if ok_m else "FAIL",
            {"latest_trade_count_1m": str(got_m[0]) if isinstance(got_m, tuple) else repr(got_m),
             "latest_close_price_1m": str(got_m[1]) if isinstance(got_m, tuple) else None,
             "waited_s": round(waited_m, 1)})
    every = float(env.e.get("IT_DETECTOR_EVERY", "30"))
    alert_window = (start - timedelta(minutes=1), end + timedelta(minutes=5))
    prev = {"n": -1}

    def alerts_stable():
        n = len(fetch_alerts(env, *alert_window))
        stable = n == prev["n"]
        prev["n"] = n
        return stable

    poll(alerts_stable, bool, 600, every + 10, "alert ổn định")
    metrics = env.pg("""SELECT metric_name, status, count(*) FROM metric_observations
                        WHERE observed_at >= %s AND observed_at <= %s GROUP BY 1, 2 ORDER BY 1, 2""",
                     (start, end + timedelta(minutes=4)))
    metric_counts = {f"{m}:{s}": n for m, s, n in metrics}
    needed = ["trade_count_1m:ok", "ingest_delay_p95_ms:ok", "last_live_trade_age_seconds:ok",
              "contract_violation_count_1m:ok", "close_price_1m:ok", "trade_id_gap_missing_1m:ok"]
    missing = [m for m in needed if not metric_counts.get(m)]
    rec.add(f"{label}: Metric Store có metric của lần chạy", "PASS" if not missing else "FAIL",
            {"metric_counts": metric_counts, "missing": missing})
    alerts = fetch_alerts(env, *alert_window)
    truth = summary.get("ground_truth") or []
    # Alert phát hiện TRƯỚC khi lần chạy bắt đầu gửi không thể do lần chạy gây ra: không ghép với ground truth
    # (tránh "phát hiện" với độ trễ âm), vẫn được ghi vào nhóm pre_run của báo cáo.
    pre_run = [a for a in alerts if recorded(a) < started]
    rows, fps = match_alerts(truth, [a for a in alerts if recorded(a) >= started])
    fps = pre_run + fps
    fp_classes = classify_unmatched(fps, started, end)
    flow = {"profile": profile, "seed": seed, "t0": meta["t0"], "window": [meta["start"], meta["end"]],
            "generated": summary["generated"], "generated_by_source": summary["generated_by_source"],
            "kafka_published_by_topic": published, "bronze_rows": bronze,
            "metric_rows": sum(metric_counts.values()), "alerts": len(alerts), "false_positive_alerts": len(fps),
            "unmatched_by_class": {k: len(v) for k, v in fp_classes.items()}, "started": iso(started)}
    flow["silver_rows"] = env.q1(f"""SELECT count(*) FROM iceberg.silver.trades s WHERE s.event_ts >= {tsql(start)}
        AND s.event_ts < {tsql(end + timedelta(minutes=1))}""", None)
    flow["gold_ohlcv_rows"] = env.q1(f"""SELECT count(*) FROM iceberg.gold.ohlcv_1m WHERE minute >= {tsql(start)}
        AND minute < {tsql(end)}""", None)
    if truth:
        data_rows = [r for r in rows if r["kind"] == "data_incident"]
        detected = sum(1 for r in data_rows if r["result"] == "PASS")
        counts = {k: len(v) for k, v in fp_classes.items()}
        rec.add(f"{label}: detector phát hiện lỗi tiêm", "PASS" if detected == len(data_rows) else "FAIL",
                {"detected": detected, "total": len(data_rows), "false_positive_alerts": len(fps),
                 "unmatched_by_class": counts},
                f"{detected}/{len(data_rows)} loại lỗi có alert khớp; {len(fps)} alert không khớp ground truth "
                f"(trong cửa sổ: {counts['in_window']}, trước khi chạy: {counts['pre_run']}, "
                f"feed dừng sau khi kết thúc: {counts['post_end']})")
    else:
        rec.add(f"{label}: baseline sạch (không tiêm lỗi)", "PASS" if not alerts else "FAIL",
                {"alerts": len(alerts), "sample": alerts[:10]}, f"{len(alerts)} alert trên dữ liệu sạch")
    return {"flow": flow, "rows": rows, "false_positives": fps, "summary": summary, "alerts": alerts,
            "window": (start, end)}


def classify_unmatched(fps: list[dict], started: datetime, end: datetime) -> dict[str, list[dict]]:
    """Phân loại alert không khớp ground truth (KHÔNG loại bỏ: mọi alert vẫn nằm trong báo cáo).

    - pre_run: được GHI (recorded_at, giờ thật) trước khi lần chạy bắt đầu gửi -> không thể do lần chạy gây ra;
      hoặc là alert độ tươi (FRESHNESS_METRICS) cho phút kết thúc trước lúc bắt đầu: tính theo đồng hồ từ trade
      cuối đã thấy, tức mô tả khoảng im lặng TRƯỚC lần chạy dù được ghi vài giây sau khi bắt đầu
      (vd. feed im giữa hai lần chạy, phần lịch sử của profile lùi về khoảng đó).
    - post_end: mốc (ts) từ phút chứa ``end`` trở đi -> feed tổng hợp thật sự dừng / phút cuối bị cắt dở.
    - in_window: còn lại = dương tính giả thật sự trong cửa sổ tiêm lỗi."""
    end_minute = end.replace(second=0, microsecond=0)
    out: dict[str, list[dict]] = {"pre_run": [], "post_end": [], "in_window": []}
    for a in fps:
        if recorded(a) < started or (a.get("metric") in FRESHNESS_METRICS and parse_iso(a["ts"]) <= started):
            cls = "pre_run"
        elif parse_iso(a["ts"]) >= end_minute:
            cls = "post_end"
        else:
            cls = "in_window"
        a["unmatched_class"] = cls
        out[cls].append(a)
    return out


FRESHNESS_METRICS = ("last_live_trade_age_seconds", "trading_freshness_seconds")


def recorded(alert: dict) -> datetime:
    """Giờ thật lúc alert được ghi; ``detected_at`` là mốc thời gian dữ liệu (dữ liệu lịch sử gửi dồn có
    detected_at trong quá khứ dù được phát hiện sau khi lần chạy bắt đầu)."""
    return parse_iso(alert.get("recorded_at") or alert["detected_at"])


def parse_iso(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


# ---------------------------------------------------------------------- RCA, API, agent
def rca_step(env: Env, rec: Recorder, live: dict) -> dict:
    from observability.rca.live_rca import LiveRca
    from observability.rca.methods import hit_at

    start, end = live["window"]
    rca = LiveRca(env.dsn, marquez_url=None)
    t = time.perf_counter()
    result = rca.incidents(start - timedelta(minutes=1), end + timedelta(minutes=5))
    latency_ms = round((time.perf_counter() - t) * 1000, 1)
    truth = [g for g in live["summary"].get("ground_truth", []) if g["kind"] == "data_incident"]
    evals = []
    for gt in truth:
        target = gt["affected_asset"]
        lo, hi = parse_ts(gt["start_ts"]) - timedelta(minutes=1), parse_ts(gt["end_ts"]) + timedelta(minutes=7)
        cands = [inc for inc in result["incidents"]
                 if any(a["source"] == gt["source"] and lo <= parse_ts(a["anomaly_ts"]) <= hi for a in inc["alerts"])]
        if not cands:
            evals.append({"scenario_id": gt["scenario_id"], "incident": None, "ac1": 0.0, "ac3": 0.0, "avg5": 0.0})
            continue
        inc = cands[0]
        ranked = inc["candidates"]
        evals.append({"scenario_id": gt["scenario_id"], "incident": inc["incident_id"], "truth": target,
                      "top3": [c["candidate_node"] for c in ranked[:3]],
                      "ac1": hit_at(ranked, target, 1), "ac3": hit_at(ranked, target, 3),
                      "avg5": sum(hit_at(ranked, target, k) for k in range(1, 6)) / 5})
    n = len(evals) or 1
    summary = {"incidents": len(result["incidents"]), "alerts": result["alerts"],
               "lineage_source": result["lineage_source"], "diagnosis_latency_ms": latency_ms,
               "AC@1": round(sum(e["ac1"] for e in evals) / n, 4), "AC@3": round(sum(e["ac3"] for e in evals) / n, 4),
               "Avg@5": round(sum(e["avg5"] for e in evals) / n, 4), "evaluated": len(evals)}
    has_evidence = all(inc["candidates"] and inc["candidates"][0]["evidence"] for inc in result["incidents"])
    rec.add("RCA tất định trên alert/metric/lineage của lần chạy", "PASS" if result["incidents"] and has_evidence
            else "FAIL", summary, "lineage tĩnh (Marquez không chạy trong profile lõi)")
    # lineage không khả dụng: Marquez URL sai -> phải fallback, không lỗi
    fb = LiveRca(env.dsn, marquez_url="http://127.0.0.1:9").incidents(start, end + timedelta(minutes=5))
    rec.add("RCA khi Marquez không khả dụng", "PASS" if fb["lineage_source"] == "static_fallback" else "FAIL",
            {"lineage_source": fb["lineage_source"], "error": fb["lineage_error"], "incidents": len(fb["incidents"])})
    empty = LiveRca(env.dsn).incidents(datetime(2000, 1, 1, tzinfo=timezone.utc),
                                       datetime(2000, 1, 2, tzinfo=timezone.utc))
    rec.add("RCA trên cửa sổ không có alert", "PASS" if empty["incidents"] == [] else "FAIL",
            {"incidents": len(empty["incidents"])})
    return {"summary": summary, "per_scenario": evals, "result": result}


def api_step(env: Env, rec: Recorder) -> None:
    os.environ["FINOBS_API_MODE"] = "live"
    os.environ["FINOBS_METRIC_DSN"] = env.dsn
    os.environ["FINOBS_API_LOOKBACK_MINUTES"] = "240"
    try:
        from fastapi.testclient import TestClient

        from api.main import app

        with TestClient(app) as client:
            h = client.get("/health")
            inc = client.get("/incidents")
            ids = [r["id"] for r in inc.json()] if inc.status_code == 200 else []
            one = client.get(f"/incidents/{ids[0]}", params={"k": 3}) if ids else None
            unknown = client.get("/incidents/INC-DOES-NOT-EXIST")
            bad_k = client.get(f"/incidents/{ids[0]}", params={"k": 0}) if ids else None
            trust = client.get("/sources/trust")
            slo = client.get("/slo")
        ok = (h.status_code == 200 and h.json().get("mode") == "live" and inc.status_code == 200 and ids
              and one is not None and one.status_code == 200 and len(one.json()["candidates"]) <= 3
              and unknown.status_code == 404 and bad_k is not None and bad_k.status_code == 422
              and trust.status_code == 200 and slo.status_code == 200)
        rec.add("FastAPI live mode (đọc metric store test)", "PASS" if ok else "FAIL", {
            "health": h.json(), "incidents": len(ids), "first_incident": one.json() if one is not None else None,
            "unknown_status": unknown.status_code, "k0_status": bad_k.status_code if bad_k is not None else None,
            "trust": trust.json(), "slo_count": len(slo.json())})
    finally:
        for k in ("FINOBS_API_MODE", "FINOBS_METRIC_DSN", "FINOBS_API_LOOKBACK_MINUTES"):
            os.environ.pop(k, None)
    os.environ.pop("FINOBS_API_MODE", None)
    from fastapi.testclient import TestClient

    from api.main import app

    with TestClient(app) as client:
        mode = client.get("/health").json().get("mode")
    rec.add("FastAPI snapshot mode vẫn giữ nguyên", "PASS" if mode == "synthetic_replay" else "FAIL", {"mode": mode})


def agent_step(env: Env, rec: Recorder, live: dict) -> None:
    from agent.llm.provider import ScriptedFakeLLM
    from agent.react_agent import AgentConfig, ReActAgent
    from agent.tools.readonly_tools import ReadOnlyToolkit
    from agent.tools.registry import Toolbox

    start, end = live["window"]
    tb = Toolbox.live(env.dsn, "http://127.0.0.1:9")  # Marquez không chạy: get_lineage phải báo backend_unavailable
    alerts = tb.call("list_alerts", {"start": iso(start), "end": iso(end + timedelta(minutes=5))})
    metric = tb.call("query_metric", {"metric": "trade_count_1m", "start": iso(start), "end": iso(end)})
    lineage = tb.call("get_lineage", {"asset": "finobs:raw.binance.trade"})
    ok_tools = "alerts" in alerts and alerts.get("count", 0) > 0 and "error" not in metric
    rec.add("Agent tools đọc backend live (list_alerts, query_metric)", "PASS" if ok_tools else "FAIL",
            {"list_alerts_count": alerts.get("count"), "query_metric_keys": sorted(metric)[:8],
             "get_lineage_without_marquez": lineage.get("error", {}).get("code") if "error" in lineage else "ok"})
    toolkit = ReadOnlyToolkit.live(env.dsn, "http://127.0.0.1:9", env.u["trino"])
    agent = ReActAgent(toolkit=toolkit, llm=ScriptedFakeLLM(), config=AgentConfig(max_steps=8))
    result = agent.diagnose({"incident_id": "IT-LIVE", "start": iso(start), "end": iso(end + timedelta(minutes=5))})
    rec.add("ReAct Agent (fake LLM) trên backend live", "SIMULATED", {
        "status": result.get("status"), "steps": result.get("steps_taken"),
        "hypotheses": result.get("hypotheses"), "verification_errors": result.get("verification_errors"),
        "tokens": result.get("total_tokens"), "llm_model": result.get("llm_model")},
        "LLM giả lập (ScriptedFakeLLM); LLM thật NOT RUN (không gọi API trả phí)")


def monitoring_step(env: Env, rec: Recorder) -> None:
    import urllib.request

    def get(url: str) -> Any:
        with urllib.request.urlopen(url, timeout=10) as resp:
            return json.loads(resp.read())

    targets = get(f"{env.u['prometheus']}/api/v1/targets")["data"]["activeTargets"]
    states = {f"{t['labels'].get('job')}@{t['labels'].get('instance')}": t["health"] for t in targets}
    up = [k for k, v in states.items() if v == "up"]
    required = ["spark-streaming@bronze-stream:9108", "spark-streaming@silver-gold:9108",
                "detector-runner@detector-runner:8002", "alertmanager@alertmanager:9093"]
    rec.add("Prometheus scrape target của stack test", "PASS" if all(states.get(r) == "up" for r in required)
            else "FAIL", {"targets": states}, f"{len(up)}/{len(states)} up (producer thật không chạy -> down là đúng)")
    metric = get(f"{env.u['prometheus']}/api/v1/query?query=finobs_stream_last_progress_timestamp_seconds")
    rec.add("Prometheus có metric pipeline", "PASS" if metric["data"]["result"] else "FAIL",
            {"series": len(metric["data"]["result"])})
    alerts = get(f"{env.u['prometheus']}/api/v1/alerts")["data"]["alerts"]
    am = get(f"{env.u['alertmanager']}/api/v2/alerts")
    sink = get(f"{env.u['alert_sink']}/alerts")
    rec.add("Alert rule -> Alertmanager -> receiver test cục bộ", "PASS" if (am and sink) else "FAIL",
            {"prometheus_alerts": sorted({a['labels']['alertname'] + ':' + a['state'] for a in alerts}),
             "alertmanager_active": sorted({a['labels']['alertname'] for a in am}),
             "sink_notifications": len(sink),
             "sink_statuses": sorted({n['payload'].get('status', '?') for n in sink})},
            "Không có receiver Telegram trong cấu hình test")


# ---------------------------------------------------------------------- recovery
def recovery_suite(env: Env, rec: Recorder) -> list[dict]:
    from tools.e2e.synthetic import PROFILES

    flows = []
    wait_no_overlap(env, rec, PROFILES["smoke"].history_minutes, "recovery")
    before = env.watermarks()
    container = env.synthetic("--profile", "smoke", "--seed", "101", "--kafka", "kafka:29092", "--namespace", NS,
                              "--raw-out", "/data/raw", "--pace", "live", "--minutes", "3", name="recovery", detach=True)
    time.sleep(45)  # để bronze-stream đang xử lý giữa chừng rồi mới khởi động lại (đây là kịch bản, không phải điều kiện)
    t = time.monotonic()
    subprocess.run(["docker", "restart", "finobs-it-bronze-stream"], check=True, capture_output=True)
    subprocess.run(["docker", "restart", "finobs-it-metrics-collector"], check=True, capture_output=True)
    subprocess.run(["docker", "restart", "finobs-it-detector-runner"], check=True, capture_output=True)
    restart_s = round(time.monotonic() - t, 1)
    summary_path = env.run_dir / "recovery.json"
    poll(lambda: summary_path.exists(), bool, 900, 15, f"recovery đang phát ({container})")
    after = env.watermarks()
    published = delta(before, after)
    valid = sum(v for k, v in published.items() if k != f"{NS}.dlq")
    run_filter = offsets_filter(before, after)
    ok, got, waited = poll(lambda: env.q1(f"SELECT count(*) FROM iceberg.bronze.trades_raw WHERE {run_filter}", 0),
                           lambda n: n == valid, 600, 10, "bronze sau restart")
    dups = env.q1(f"""SELECT count(*) FROM (SELECT kafka_topic, kafka_partition, kafka_offset FROM
        iceberg.bronze.trades_raw WHERE {run_filter} GROUP BY 1,2,3 HAVING count(*) > 1)""", -1)
    rec.add("Recovery: restart bronze-stream giữa luồng (checkpoint, exactly-once)",
            "PASS" if ok and dups == 0 else "FAIL",
            {"kafka_valid": valid, "bronze": got, "duplicate_offsets": dups, "restart_seconds": restart_s,
             "catch_up_wait_s": round(waited, 1)})
    # PostgreSQL tạm mất: collector/detector phải tự ghi lại khi DB trở lại
    t_stop = now_utc()
    subprocess.run(["docker", "stop", "finobs-it-metrics-postgres"], check=True, capture_output=True)
    time.sleep(70)  # kịch bản: DB vắng mặt > 1 chu kỳ collector
    subprocess.run(["docker", "start", "finobs-it-metrics-postgres"], check=True, capture_output=True)
    t_start = now_utc()
    minute = t_stop.replace(second=0, microsecond=0)

    def outage_minutes_written():
        return env.pg("""SELECT count(*) FROM metric_observations WHERE metric_name = 'trade_count_1m'
                         AND observed_at > %s AND observed_at <= %s""", (minute, t_start))[0][0]

    ok, n, waited = poll(outage_minutes_written, lambda x: x > 0, 300, 15, "collector ghi lại phút mất DB")
    coll_logs = stack.logs("metrics-collector", 300)
    rec.add("Recovery: PostgreSQL tạm mất kết nối", "PASS" if ok else "FAIL",
            {"rows_for_outage_minutes": n, "recovered_after_s": round(waited, 1),
             "collector_logged_db_error": "ghi DB lỗi" in coll_logs,
             "detector_logged_error": "lỗi" in stack.logs("detector-runner", 200)})
    # restart silver-gold: silver không trùng sau khi chạy lại
    subprocess.run(["docker", "restart", "finobs-it-silver-gold"], check=True, capture_output=True)
    ok, dupk, _ = poll(lambda: env.q1("""SELECT count(*) FROM (SELECT source, symbol, trade_id FROM iceberg.silver.trades
        GROUP BY 1,2,3 HAVING count(*) > 1)""", -1), lambda x: x == 0, 120, 10)
    ok2, _, waited2 = poll(lambda: "silver_gold:" in stack.logs("silver-gold", 400), bool, 300, 10, "silver-gold lên lại")
    rec.add("Recovery: restart silver-gold (MERGE idempotent)", "PASS" if ok and ok2 else "FAIL",
            {"duplicate_silver_keys": dupk, "back_up_after_s": round(waited2, 1)})
    flows.append({"stage": "recovery", "kafka_published_by_topic": published, "bronze_rows": got})
    return flows


# ---------------------------------------------------------------------- performance
def pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    v = sorted(values)
    return round(v[min(len(v) - 1, max(0, int(round(q * (len(v) - 1)))))], 3)


def docker_stats() -> list[dict]:
    proc = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}"], capture_output=True,
                          text=True, encoding="utf-8", errors="replace")
    rows = []
    for line in proc.stdout.splitlines():
        try:
            d = json.loads(line)
        except json.JSONDecodeError:
            continue
        if d.get("Name", "").startswith("finobs-it-"):
            rows.append({"name": d["Name"], "cpu": d.get("CPUPerc"), "mem": d.get("MemUsage")})
    return rows


def performance_suite(env: Env, rec: Recorder, eps: float, minutes: float) -> list[dict]:
    before = env.watermarks()
    t0 = "2026-01-07T01:00:00.000Z"  # mốc cố định quá khứ: không lẫn với cửa sổ live của collector/detector
    wall0 = now_utc()
    summary = env.synthetic("--profile", "load", "--t0", t0, "--eps", str(eps), "--kafka", "kafka:29092",
                            "--namespace", NS, name="load", timeout=3600)
    after = env.watermarks()
    published = delta(before, after)
    valid = sum(v for k, v in published.items() if k != f"{NS}.dlq")
    run_filter = offsets_filter(before, after)
    ok, got, waited = poll(lambda: env.q1(f"SELECT count(*) FROM iceberg.bronze.trades_raw WHERE {run_filter}", 0),
                           lambda n: n == valid, 1800, 15, "bronze load")
    stats_bronze = docker_stats()
    lat = env.q(f"""SELECT
        approx_percentile(to_milliseconds(bronze_ts - kafka_ts), 0.5) p50,
        approx_percentile(to_milliseconds(bronze_ts - kafka_ts), 0.95) p95,
        approx_percentile(to_milliseconds(bronze_ts - kafka_ts), 0.99) p99,
        count(*) n, to_milliseconds(max(bronze_ts) - min(kafka_ts)) span_ms
        FROM iceberg.bronze.trades_raw WHERE {run_filter}""")[0]
    lo = parse_ts(t0) - timedelta(minutes=11)
    hi = parse_ts(t0) + timedelta(minutes=1)
    ok_s, silver_n, waited_s = poll(lambda: env.q1(f"""SELECT count(*) FROM iceberg.silver.trades WHERE event_ts >=
        {tsql(lo)} AND event_ts < {tsql(hi)} AND silver_ts >= {tsql(wall0)}""", 0),
        lambda n: n > 0 and n >= valid * 0.98, 1800, 15, "silver load")
    lat_s = env.q(f"""SELECT approx_percentile(to_milliseconds(s.silver_ts - b.bronze_ts), 0.5) p50,
        approx_percentile(to_milliseconds(s.silver_ts - b.bronze_ts), 0.95) p95,
        approx_percentile(to_milliseconds(s.silver_ts - b.bronze_ts), 0.99) p99, count(*) n
        FROM iceberg.silver.trades s JOIN iceberg.bronze.trades_raw b
          ON b.event_id = s.event_id AND b.kafka_topic = s.kafka_topic AND b.kafka_partition = s.kafka_partition
         AND b.kafka_offset = s.kafka_offset
        WHERE {run_filter.replace('kafka_', 'b.kafka_')} AND s.silver_ts >= {tsql(wall0)}""")[0]
    lat_g = env.q(f"""SELECT approx_percentile(to_milliseconds(g.updated_at - s.max_silver), 0.5) p50,
        approx_percentile(to_milliseconds(g.updated_at - s.max_silver), 0.95) p95, count(*) n
        FROM iceberg.gold.ohlcv_1m g JOIN (SELECT source, symbol_std, date_trunc('minute', event_ts) minute,
          max(silver_ts) max_silver FROM iceberg.silver.trades WHERE event_ts >= {tsql(lo)} AND event_ts < {tsql(hi)}
          AND silver_ts >= {tsql(wall0)} GROUP BY 1,2,3) s
          ON g.source = s.source AND g.symbol_std = s.symbol_std AND g.minute = s.minute""")[0]
    send = summary.get("send") or {}
    rows = [
        {"metric": "generator+KafkaSink send rate (events/s)", "value": send.get("send_rate_eps"),
         "n": summary["generated"], "note": "tốc độ gửi của producer synthetic (gồm kiểm contract), không phải pipeline"},
        {"metric": "Kafka published (events)", "value": valid, "n": valid, "note": json.dumps(published)},
        {"metric": "Kafka->Bronze latency p50 (ms)", "value": lat.get("p50"), "n": lat.get("n"), "note": "bronze_ts - kafka_ts"},
        {"metric": "Kafka->Bronze latency p95 (ms)", "value": lat.get("p95"), "n": lat.get("n"), "note": ""},
        {"metric": "Kafka->Bronze latency p99 (ms)", "value": lat.get("p99"), "n": lat.get("n"), "note": ""},
        {"metric": "Bronze end-to-end throughput (events/s)",
         "value": round(valid / (lat["span_ms"] / 1000), 1) if lat.get("span_ms") else None, "n": valid,
         "note": "số bản ghi / (bronze_ts cuối - kafka_ts đầu), trigger 10 s"},
        {"metric": "Bronze catch-up wait (s)", "value": round(waited, 1), "n": valid, "note": "poll Trino"},
        {"metric": "Bronze->Silver latency p50 (ms)", "value": lat_s.get("p50"), "n": lat_s.get("n"), "note": "silver_ts - bronze_ts"},
        {"metric": "Bronze->Silver latency p95 (ms)", "value": lat_s.get("p95"), "n": lat_s.get("n"), "note": ""},
        {"metric": "Bronze->Silver latency p99 (ms)", "value": lat_s.get("p99"), "n": lat_s.get("n"), "note": ""},
        {"metric": "Silver->Gold latency p50 (ms)", "value": lat_g.get("p50"), "n": lat_g.get("n"), "note": "updated_at - max(silver_ts) của phút"},
        {"metric": "Silver->Gold latency p95 (ms)", "value": lat_g.get("p95"), "n": lat_g.get("n"), "note": ""},
        {"metric": "Silver rows (load run)", "value": silver_n, "n": valid, "note": f"chờ {round(waited_s, 1)} s"},
    ]
    rec.add("Performance: load qua Kafka -> Bronze -> Silver -> Gold", "PASS" if ok and ok_s else "FAIL",
            {"rows": rows, "docker_stats": stats_bronze})
    detector = detector_timing()
    rows.append({"metric": "Detector suite time (ms, offline, 1 chu kỳ)", "value": detector.get("ms"),
                 "n": detector.get("observations"), "note": "observability.detectors.suite trên 180 phút x 16 chuỗi"})
    rows += [{"metric": f"docker {s['name']}", "value": s["cpu"], "n": None, "note": s["mem"]} for s in stats_bronze]
    return rows


def detector_timing() -> dict:
    from observability.detectors.suite import load_config, run_suite

    base = datetime(2026, 1, 7, tzinfo=timezone.utc)
    obs = []
    for m in range(180):
        ts = iso(base + timedelta(minutes=m))
        for src in CRYPTO:
            for asset in ("BTC", "ETH", "SOL", "XRP"):
                obs.append({"ts": ts, "source": src, "symbol": f"{asset}-USD", "metric": "trade_count_1m",
                            "value": 100.0 + (m % 7), "asset": f"finobs:raw.{src}.trade"})
                obs.append({"ts": ts, "source": src, "symbol": f"{asset}/USD", "metric": "close_price",
                            "value": 100.0 * (1 + 0.0001 * m), "asset": f"finobs:raw.{src}.trade"})
    cut = iso(base + timedelta(minutes=170))
    t = time.perf_counter()
    run_suite([o for o in obs if o["ts"] >= cut], load_config(), history=[o for o in obs if o["ts"] < cut])
    return {"ms": round((time.perf_counter() - t) * 1000, 1), "observations": len(obs)}


# ---------------------------------------------------------------------- báo cáo
def environment_info() -> dict:
    def out(cmd):
        try:
            return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                                  timeout=20).stdout.strip()
        except Exception:  # noqa: BLE001
            return None
    return {"run_at": iso(now_utc()), "platform": platform.platform(), "python": sys.version,
            "git_commit": out(["git", "rev-parse", "HEAD"]), "git_branch": out(["git", "branch", "--show-current"]),
            "git_dirty_files": len((out(["git", "status", "--porcelain"]) or "").splitlines()),
            "docker": out(["docker", "version", "--format", "{{.Server.Version}}"]),
            "compose": out(["docker", "compose", "version", "--short"]),
            "docker_info": out(["docker", "info", "--format", "{{.NCPU}} CPU {{.MemTotal}} B"]),
            "project": stack.PROJECT, "endpoints": {k: (stack.redact(v) if "dsn" in k else v)
                                                    for k, v in stack.urls().items()},
            "finobs_mode": "synthetic"}


def write_reports(rec: Recorder, flows: list[dict], fault_rows: list[dict], perf_rows: list[dict],
                  rca: dict | None, health: dict | None) -> None:
    rec.write_json("test-results.json", rec.results)
    if health is not None:
        rec.write_json("service-health.json", health)
    if rca is not None:
        rec.write_json("rca-results.json", rca)
    if flows:
        keys = sorted({k for f in flows for k in f})
        with open(rec.out / "data-flow-summary.csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=keys)
            w.writeheader()
            for f in flows:
                w.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
                            for k, v in f.items()})
    if fault_rows:
        with open(rec.out / "fault-injection-results.csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(fault_rows[0]))
            w.writeheader()
            w.writerows(fault_rows)
    if perf_rows:
        with open(rec.out / "performance.csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=["metric", "value", "n", "note"])
            w.writeheader()
            w.writerows(perf_rows)
    counts = defaultdict(int)
    for r in rec.results:
        counts[r["status"]] += 1
    lines = [f"# Integration run {rec.out.name}", "", f"Thời điểm: {iso(now_utc())}", "",
             "| Trạng thái | Số bước |", "|---|---|"] + [f"| {k} | {v} |" for k, v in sorted(counts.items())]
    lines += ["", "| Bước | Kết quả | Ghi chú |", "|---|---|---|"]
    lines += [f"| {r['step']} | {r['status']} | {r['note']} |" for r in rec.results]
    if fault_rows:
        lines += ["", "## Tiêm lỗi", "", "| Scenario | Loại | Nguồn | Mã | Detector kỳ vọng | Detector thực tế | "
                  "Độ trễ (s) | Kết quả |", "|---|---|---|---|---|---|---|---|"]
        lines += [f"| {r['scenario_id']} | {r['fault_type']} | {r['source']} | {r['symbol']} | {r['expected_detectors']}"
                  f" | {r['actual_detectors']} | {r['detection_latency_s']} | {r['result']} |" for r in fault_rows]
    (rec.out / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--suite", choices=["golden", "smoke", "e2e", "faults", "recovery", "performance", "all"], default="smoke")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--up", action="store_true", help="dựng stack test trước khi chạy")
    ap.add_argument("--load-eps", type=float, default=60.0)
    ap.add_argument("--load-minutes", type=float, default=10.0)
    args = ap.parse_args(argv)

    run_id = args.run_id or now_utc().strftime("%Y%m%dT%H%M%SZ") + f"-{args.suite}"
    out = ROOT / "reports" / "integration" / run_id
    out.mkdir(parents=True, exist_ok=True)
    rec = Recorder(out)
    rec.write_json("environment.json", environment_info())
    from tools.e2e import preflight

    pre = preflight.main(["--json", str(out / "preflight.json")])
    rec.add("preflight", "PASS" if pre == 0 else "BLOCKED", json.loads((out / "preflight.json").read_text("utf-8")))
    if pre != 0:
        write_reports(rec, [], [], [], None, None)
        return 1
    if args.up:
        stack.main(["up"])
    health = stack.wait_healthy(timeout_s=900)
    rec.add("stack test sẵn sàng", "PASS" if health["ready"] else "BLOCKED", health)
    if not health["ready"]:
        write_reports(rec, [], [], [], None, health)
        return 1

    env = Env(out)
    flows, fault_rows, perf_rows, rca = [], [], [], None
    suites = {"golden": ["golden"], "smoke": ["golden", "smoke"], "e2e": ["golden", "faults", "rca", "api", "agent", "monitoring"],
              "faults": ["faults", "rca"], "recovery": ["recovery"], "performance": ["performance"],
              "all": ["golden", "faults", "rca", "api", "agent", "monitoring", "recovery", "performance", "golden2"]}
    live: dict = {}
    for part in suites[args.suite]:
        if part in ("golden", "golden2"):
            f = golden_step(env, rec, label=part)
            flows.append({"stage": part, **f})
        elif part in ("smoke", "faults"):
            live = live_step(env, rec, part, args.seed, part)
            if live:
                flows.append({"stage": part, **live["flow"]})
                fault_rows += live["rows"]
                (out / f"{part}-false-positives.json").write_text(
                    json.dumps(live["false_positives"], indent=2, default=str), encoding="utf-8")
                if part == "smoke":
                    rca = rca_step(env, rec, live)
        elif part == "rca" and live:
            rca = rca_step(env, rec, live)
            flows[-1]["incidents"] = rca["summary"]["incidents"]
            flows[-1]["rca_results"] = rca["summary"]["evaluated"]
        elif part == "api":
            try:
                api_step(env, rec)
            except Exception as exc:  # noqa: BLE001
                rec.add("FastAPI live mode", "FAIL", {"exception": repr(exc), "trace": traceback.format_exc()[-2000:]})
        elif part == "agent" and live:
            try:
                agent_step(env, rec, live)
            except Exception as exc:  # noqa: BLE001
                rec.add("ReAct Agent trên backend live", "FAIL", repr(exc))
        elif part == "monitoring":
            try:
                monitoring_step(env, rec)
            except Exception as exc:  # noqa: BLE001
                rec.add("Prometheus/Alertmanager", "FAIL", repr(exc))
        elif part == "recovery":
            try:
                flows += recovery_suite(env, rec)
            except Exception as exc:  # noqa: BLE001
                rec.add("Recovery", "FAIL", {"exception": repr(exc), "trace": traceback.format_exc()[-2000:]})
        elif part == "performance":
            try:
                perf_rows = performance_suite(env, rec, args.load_eps, args.load_minutes)
            except Exception as exc:  # noqa: BLE001
                rec.add("Performance", "FAIL", {"exception": repr(exc), "trace": traceback.format_exc()[-2000:]})
    write_reports(rec, flows, fault_rows, perf_rows, rca, health)
    bad = [r for r in rec.results if r["status"] in ("FAIL", "BLOCKED")]
    print(f"\nBáo cáo: {out}\n{len(rec.results)} bước, {len(bad)} FAIL/BLOCKED")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
