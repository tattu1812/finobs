"""Bounded, read-only investigation tools. Never expose arbitrary SQL, raw trades or connection details."""
from datetime import datetime, timedelta
from pathlib import Path
import json

from agent.tools.marquez import HttpTransport, MarquezClient
from agent.tools.readonly_tools import resolve_safe_config_path
from observability.collectors.trino_client import TrinoClient
from tools.e2e.batch_check import URL

ROOT = Path(__file__).resolve().parents[1]
CASES = {
    "BTC-GAP": dict(title="Khoảng trống nến BTC", source="binance", kind="historical",
                    start="2026-12-05T11:00:00Z", end="2026-12-05T12:00:00Z",
                    description="BTCUSDT · Đối chiếu từng phút Bronze, Silver và Gold theo giờ sự kiện."),
    "BTC-DEDUP": dict(title="Đối soát giao dịch BTC", source="coinbase", kind="historical",
                      start="2026-12-03T09:00:00Z", end="2026-12-03T10:00:00Z",
                      description="BTC-USD · Kiểm tra chênh lệch số giao dịch trước và sau lọc trùng."),
    "IT-CONTRACT": dict(title="Cảnh báo hợp đồng dữ liệu", source="binance", kind="integration",
                        start="2026-12-13T14:00:00Z", end="2026-12-13T14:02:00Z",
                        description="Dữ liệu kiểm thử tổng hợp · Truy vấn PostgreSQL và Marquez của cụm finobs-it."),
    "INC-S002": dict(title="Lỗi schema Binance", source="binance", kind="synthetic",
                     start="2026-10-27T03:00:00Z", end="2026-10-27T03:20:00Z",
                     description="Phát lại kết quả Groq v1.2 đã lưu trên kịch bản mô phỏng S002."),
}


def history(state, case):
    start, end = (datetime.fromisoformat(case[k]) for k in ("start", "end"))
    source = case["source"]
    symbol = "BTC-USDT" if source == "binance" else "BTC-USD"
    with state.db.cursor() as db:
        db.execute("SET TimeZone='UTC'")
        rows = db.execute("""
            SELECT minute, bronze, late, silver FROM counts
            WHERE source=? AND symbol_canonical=? AND minute>=? AND minute<? ORDER BY minute
        """, [source, symbol, start, end]).fetchall()
        reference = db.execute("""
            SELECT minute, trade_count FROM bars
            WHERE source=? AND symbol_canonical=? AND minute>=? AND minute<? ORDER BY minute
        """, [source, symbol, start, end]).fetchall()
    if not rows or not reference:
        raise ValueError("Empty reference")
    expected = {int(t.timestamp()): n for t, n in reference}
    actual = expected
    engine = "DuckDB"
    if state.batch:
        # Values are constants selected exclusively by case ID.
        sql = f"""SELECT CAST(to_unixtime(minute) AS bigint) AS ts, trade_count AS n
                  FROM iceberg.gold.ohlcv_1m WHERE source='{source}' AND symbol_canonical='{symbol}'
                  AND minute>=from_iso8601_timestamp('{start.isoformat()}')
                  AND minute<from_iso8601_timestamp('{end.isoformat()}') ORDER BY minute LIMIT 61"""
        try:
            result = TrinoClient(URL, timeout=40).query(sql)
            actual = {r["ts"]: r["n"] for r in result}
            if len(result) != len(actual) or actual != expected:
                raise ValueError("Gold mismatch")
            engine = "Trino / Iceberg"
        except (OSError, RuntimeError):
            pass
    bronze = sum(r[1] for r in rows)
    late = sum(r[2] for r in rows)
    silver = sum(r[3] for r in rows)
    if {int(r[0].timestamp()): r[3] for r in rows if r[3]} != actual:
        raise ValueError("Silver/Gold mismatch")
    minutes = [start + timedelta(minutes=i) for i in range(60)]
    missing = [t.strftime("%H:%M") for t in minutes if int(t.timestamp()) not in actual]
    present = {t for t, n, _, _ in rows if n}
    absent = [t.strftime("%H:%M") for t in minutes if t not in present]
    metrics = dict(bronze=bronze, late=late, silver=silver, removed_duplicates=bronze-late-silver,
                   missing_bronze_utc=absent, symbol=symbol, snapshot=state.summary["snapshot_id"])
    bars = dict(candles=len(actual), missing_minutes_utc=missing, trades=sum(actual.values()),
                engine=engine, silver_matches_gold=True)
    return metrics, bars


def postgres(case):
    import psycopg

    # Read only the verified test instance on loopback. No DSN from user input or the model.
    password = next(line.partition("=")[2].strip().strip("'").strip('"') for line in
                    (ROOT / ".env.it").read_text(encoding="utf-8-sig").splitlines()
                    if line.startswith("METRICS_DB_PASSWORD="))
    params = [case["source"], case["start"], case["end"]]
    with psycopg.connect(host="127.0.0.1", port=15435, dbname="finobs_metrics", user="finobs",
                         password=password, connect_timeout=4,
                         options="-c default_transaction_read_only=on -c statement_timeout=4000") as con:
        alerts = con.execute("""SELECT alert_id, ts, observed FROM alerts WHERE source=%s
            AND ts>=%s AND ts<%s AND metric='contract_violation_count_1m' ORDER BY ts LIMIT 3""",
                             params).fetchall()
        series = con.execute("""SELECT observed_at,value FROM metric_observations
            WHERE dimensions->>'source'=%s AND observed_at>=%s AND observed_at<%s
            AND metric_name='contract_violation_count_1m' AND status='ok' ORDER BY observed_at LIMIT 3""",
                             params).fetchall()
    if not alerts or not series or [(t, n) for _, t, n in alerts] != series:
        raise ValueError("No matching alerts and observations")
    return dict(alert_ids=[a[0] for a in alerts], metric="contract_violation_count_1m",
                counts=[int(n) for _, n in series], total=int(sum(n for _, n in series)))


def lineage():
    graph = MarquezClient(HttpTransport("http://127.0.0.1:15000", timeout=24)).lineage(
        "finobs:gold.ohlcv_1m", depth=6)
    nodes, _ = graph.walk("dataset:finobs:gold.ohlcv_1m", "upstream", 6)
    required = ["dataset:finobs:" + name for name in ("gold.ohlcv_1m", "silver.trades", "bronze.trades_raw")]
    if not set(required).issubset(nodes):
        raise ValueError("Incomplete lineage")
    return dict(scope="finobs-it", tables=required, jobs=sorted(n for n in nodes if n.startswith("job:finobs:")))


def contract():
    path = resolve_safe_config_path("contracts/binance_trade.json")
    schema = json.loads(path.read_bytes())["properties"]["payload"]
    return dict(required=schema["required"], trade_id_type=schema["properties"]["t"]["type"])


class CaseTools:
    """The model may only select observations for this single case, with no free-form arguments."""

    def __init__(self, state, case_id):
        self.case = case = CASES[case_id]
        self.data = {}
        self.sources = []
        self.notes = {}
        if case["kind"] == "historical":
            metrics, bars = history(state, case)
            self.add("read_metrics", metrics, "DuckDB", f"Bronze {metrics['bronze']:,} · Silver {metrics['silver']:,}")
            self.add("query_table", bars, bars["engine"], f"Gold · {bars['candles']}/60 nến · {bars['trades']:,} giao dịch")
            if state.batch and bars["engine"] == "DuckDB":
                self.sources.append(dict(name="Trino", status="error", detail="Dùng bản đối soát DuckDB"))
        elif case["kind"] == "integration":
            metrics = postgres(case)
            self.add("read_metrics", metrics, "PostgreSQL", f"{metrics['total']} vi phạm · {len(metrics['counts'])} phút")
            try:
                links = lineage()
                self.add("read_lineage", links, "Marquez", "Gold ← Silver ← Bronze · " + str(len(links["jobs"])) + " job")
            except (RuntimeError, ValueError, OSError):
                self.sources.append(dict(name="Marquez", status="error", detail="Chưa xác minh được lineage"))
            schema = contract()
            self.add("read_config", schema, "Data contract", "Binance · " + str(len(schema["required"])) + " trường bắt buộc")
        else:
            raise ValueError("Replay only")
        self.data = {"read_incident": {"case_id": case_id, **case}, **self.data}
        self.notes["read_incident"] = case["title"]

    def add(self, tool, values, name, note):
        self.data[tool] = values
        self.sources.append(dict(name=name, status="ok", detail=note))
        self.notes[tool] = note

    def definitions(self):
        return [dict(name=k, description="Đọc " + ", ".join(v) + " trong cửa sổ đang điều tra.",
                     input_schema={"type": "object", "properties": {}, "additionalProperties": False})
                for k, v in self.data.items()]

    def call(self, name, args):
        return self.data.get(name, {"error": "Công cụ ngoài phạm vi."})
