"""Bộ tool DUY NHẤT của agent: 5 tool chỉ-đọc có kiểm soát (AI, Sprint 5; hợp nhất ở Sprint 6):
  1. read_metrics   -> Toolbox.query_metric          (metric store)
  2. read_lineage   -> Toolbox.get_lineage           (Marquez)
  3. query_table    -> SELECT allowlist, LIMIT <= 100 (Trino cho bảng Iceberg, PostgreSQL cho metric store)
  4. read_incident  -> Toolbox.list_alerts + get_contract_violations (+ get_job_runs nếu có job)
  5. read_config    -> cấu hình và schema công khai trong danh sách cho phép

``agent.tools.registry.Toolbox`` là lớp BACKEND (schema JSON + nguồn dữ liệu fake/live), không đưa
thẳng cho LLM. Ba cách dựng, cùng một code kiểm SQL/đường dẫn:

    ReadOnlyToolkit()                                   # dữ liệu giả (CI, demo offline)
    ReadOnlyToolkit.live(dsn, marquez_url, trino_url)   # hệ thống thật (bảng alerts của detector-runner)
    ReadOnlyToolkit.from_world(world, table_rows)       # một kịch bản bench (evaluation/bench/run_rca_eval.py)
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Callable

from agent.tools.registry import Toolbox

SqlExecutor = Callable[[str, str], list[dict[str, Any]]]  # (sql đã kiểm, bảng) -> dòng

ROOT = Path(__file__).resolve().parents[2]

ALLOWED_TABLES = frozenset({
    "bronze.trades_raw",
    "bronze.binance_official_trades",
    "silver.trades",
    "gold.ohlcv_1m",
    "gold.cross_exchange_spread",
    "metric_observations",
})

FORBIDDEN_SQL_KEYWORDS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|GRANT|REVOKE|EXEC|EXECUTE|COPY|CALL|MERGE|REPLACE|ATTACH|DETACH|PRAGMA)\b",
    re.IGNORECASE,
)
SQL_COMMENTS = re.compile(r"(--|/\*|\*/)")
FROM_TABLE_RE = re.compile(r"\bFROM\s+([a-zA-Z_][a-zA-Z0-9_.]*)", re.IGNORECASE)
JOIN_TABLE_RE = re.compile(r"\bJOIN\s+([a-zA-Z_][a-zA-Z0-9_.]*)", re.IGNORECASE)
LIMIT_RE = re.compile(r"\bLIMIT\s+(\d+)", re.IGNORECASE)

# Chỉ công bố các tệp đã duyệt, không quét thư mục có thể chứa cấu hình riêng của người dùng.
CONTRACT_ALIASES = {
    f"{prefix}/{name}{ext}": f"platform/contracts/{name}.schema.json"
    for prefix in ("contracts", "config/contracts", "platform/contracts")
    for name in ("binance_trade", "coinbase_trade", "kraken_trade", "raw_event")
    for ext in (".json", ".schema.json")
}
PUBLIC_CONFIGS = frozenset({
    *CONTRACT_ALIASES.values(),
    "config/trading_calendar.yaml",
    "config/test/symbols.synthetic.json",
    "config/symbols.json",
    "config/reconcile.yaml",
    "config/incident_grouping.yaml",
    "config/detectors.yaml",
    "config/contracts/sketch_profiling.contract.yaml",
    "config/contracts/reconciliation.contract.yaml",
    "config/contracts/gap_detection.contract.yaml",
    "observability/slo/slos.yaml",
    "observability/metric_catalog.yaml",
})


class SecurityValidationError(ValueError):
    """Lỗi khi tham số đầu vào vi phạm quy tắc chỉ-đọc hoặc allowlist."""


def validate_readonly_sql(sql: str, max_limit: int = 100) -> dict[str, Any]:
    """Kiểm tra câu SQL chỉ được phép là 1 SELECT trên bảng nằm trong allowlist."""
    cleaned = sql.strip()
    if not cleaned:
        raise SecurityValidationError("Câu SQL rỗng")
    if SQL_COMMENTS.search(cleaned):
        raise SecurityValidationError("Không cho phép SQL comment (-- hoặc /* */)")

    # Chặn multi-statement: chỉ cho phép tối đa 1 dấu ; ở cuối cùng
    body = cleaned[:-1].strip() if cleaned.endswith(";") else cleaned
    if ";" in body:
        raise SecurityValidationError("Không cho phép nhiều câu lệnh SQL (multi-statement)")

    if not re.match(r"^\s*SELECT\b", body, re.IGNORECASE):
        raise SecurityValidationError("Chỉ cho phép câu lệnh SELECT")

    if FORBIDDEN_SQL_KEYWORDS.search(body):
        raise SecurityValidationError("Câu SQL chứa từ khóa thay đổi dữ liệu bị cấm")

    tables = FROM_TABLE_RE.findall(body) + JOIN_TABLE_RE.findall(body)
    if not tables:
        raise SecurityValidationError("Không xác định được bảng trong mệnh đề FROM")
    for tbl in tables:
        if tbl.lower() not in ALLOWED_TABLES:
            raise SecurityValidationError(
                f"Bảng '{tbl}' không nằm trong allowlist: {sorted(ALLOWED_TABLES)}"
            )

    limit_match = LIMIT_RE.search(body)
    limit_val = int(limit_match.group(1)) if limit_match else max_limit
    if limit_val > max_limit:
        raise SecurityValidationError(f"LIMIT {limit_val} vượt ngưỡng tối đa {max_limit}")

    return {"sql": body, "tables": [t.lower() for t in tables], "limit": limit_val}


def resolve_safe_config_path(rel_path: str, repo_root: Path = ROOT) -> Path:
    """Giới hạn tệp, không cho phép symlink hay chuyển hướng qua thư mục cha."""
    norm = rel_path.replace("\\", "/")
    norm = CONTRACT_ALIASES.get(norm, norm)
    if norm not in PUBLIC_CONFIGS:
        raise SecurityValidationError("Chỉ dùng đường dẫn công khai trong danh sách read_config.")
    target = repo_root.resolve() / norm
    try:
        if target.resolve() != target:
            raise SecurityValidationError("Không đọc cấu hình qua liên kết.")
    except (OSError, RuntimeError) as exc:
        raise SecurityValidationError("Không xác minh được đường dẫn cấu hình.") from exc
    if not target.is_file():
        raise FileNotFoundError(f"Không tìm thấy file cấu hình: {norm}")
    return target


class ReadOnlyToolkit:
    """Bộ 5 tool chỉ-đọc cho ReAct Agent v1 (Sprint 5)."""

    TOOL_NAMES = ("read_metrics", "read_lineage", "query_table", "read_incident", "read_config")

    def __init__(
        self,
        toolbox: Toolbox | None = None,
        *,
        incidents: list[dict[str, Any]] | None = None,
        table_rows: dict[str, list[dict[str, Any]]] | None = None,
        repo_root: Path = ROOT,
        sql_executor: SqlExecutor | None = None,
    ) -> None:
        self.toolbox = toolbox or Toolbox.fake()
        self.incidents = incidents or []
        self.table_rows = table_rows if table_rows is not None else self._default_fake_tables()
        self.repo_root = repo_root
        self.sql_executor = sql_executor

    @classmethod
    def live(cls, dsn: str, marquez_url: str, trino_url: str | None = None) -> ReadOnlyToolkit:
        """Hệ thống thật: metric store + bảng alerts (detector-runner) + Marquez + Trino."""
        return cls(Toolbox.live(dsn, marquez_url), table_rows={},
                   sql_executor=LiveSqlExecutor(dsn, trino_url) if trino_url else LiveSqlExecutor(dsn))

    @classmethod
    def from_world(cls, world, table_rows: dict[str, list[dict[str, Any]]] | None = None, *,
                   jobs: dict | None = None, violation_store=None) -> ReadOnlyToolkit:
        """Một kịch bản bench: metric, cảnh báo, vi phạm contract của đúng kịch bản đó (FakeWorld).
        jobs: topology lineage {job: (inputs, outputs)}; violation_store: backend get_contract_violations."""
        from agent.tools.marquez import FakeTransport, MarquezClient

        toolbox = Toolbox(world, MarquezClient(FakeTransport(jobs)))
        toolbox.violation_store = violation_store
        return cls(toolbox, table_rows=table_rows or {})

    @staticmethod
    def _default_fake_tables() -> dict[str, list[dict[str, Any]]]:
        return {
            "bronze.trades_raw": [
                {"source": "binance", "symbol_native": "ETHUSDT", "status": "schema_drift", "count": 880},
                {"source": "coinbase", "symbol_native": "BTC-USD", "status": "ok", "count": 920},
            ],
            "silver.trades": [
                {"source": "binance", "symbol_canonical": "ETH-USDT", "null_price_count": 42},
            ],
            "gold.ohlcv_1m": [
                {"symbol_canonical": "ETH-USDT", "freshness_lag_s": 420},
            ],
            "metric_observations": [
                {"metric_name": "contract_violation_rate", "source": "binance", "value": 0.18},
            ],
        }

    def definitions(self) -> list[dict[str, Any]]:
        return [
            {
                "name": "read_metrics",
                "description": "Đọc chuỗi thời gian metric từ metric store (chỉ-đọc).",
                "input_schema": {
                    "type": "object",
                    "required": ["metric", "start", "end"],
                    "properties": {
                        "metric": {"type": "string"},
                        "start": {"type": "string"},
                        "end": {"type": "string"},
                        "group": {"type": "object"},
                    },
                },
            },
            {
                "name": "read_lineage",
                "description": "Đọc đồ thị lineage upstream/downstream của một asset.",
                "input_schema": {
                    "type": "object",
                    "required": ["asset"],
                    "properties": {
                        "asset": {"type": "string"},
                        "direction": {"type": "string", "enum": ["upstream", "downstream", "both"]},
                        "depth": {"type": "integer", "minimum": 1, "maximum": 10},
                    },
                },
            },
            {
                "name": "query_table",
                "description": "Truy vấn SELECT chỉ-đọc trên bảng allowlist (tối đa 100 dòng).",
                "input_schema": {
                    "type": "object",
                    "required": ["sql"],
                    "properties": {"sql": {"type": "string"}},
                },
            },
            {
                "name": "read_incident",
                "description": "Đọc thông tin sự cố, cảnh báo liên quan và vi phạm contract trong cửa sổ.",
                "input_schema": {
                    "type": "object",
                    "required": ["start", "end"],
                    "properties": {
                        "incident_id": {"type": "string"},
                        "start": {"type": "string"},
                        "end": {"type": "string"},
                        "source": {"type": "string"},
                    },
                },
            },
            {
                "name": "read_config",
                "description": "Đọc cấu hình hoặc schema giao dịch công khai. Chọn chính xác một đường dẫn.",
                "input_schema": {
                    "type": "object",
                    "required": ["path"],
                    "properties": {"path": {"type": "string", "enum": sorted(PUBLIC_CONFIGS)}},
                },
            },
        ]

    def call(self, name: str, args: dict[str, Any] | None = None) -> dict[str, Any]:
        args = dict(args or {})
        if name == "read_metrics":
            return self.toolbox.call("query_metric", args)

        if name == "read_lineage":
            return self.toolbox.call("get_lineage", args)

        if name == "query_table":
            try:
                parsed = validate_readonly_sql(str(args.get("sql", "")))
            except SecurityValidationError as exc:
                return {"error": {"code": "forbidden_sql", "message": str(exc)}}
            tbl = parsed["tables"][0]
            if self.sql_executor is not None:
                sql = parsed["sql"] if LIMIT_RE.search(parsed["sql"]) else f"{parsed['sql']} LIMIT {parsed['limit']}"
                try:
                    rows = self.sql_executor(sql, tbl)[: parsed["limit"]]
                except Exception as exc:  # noqa: BLE001 — lỗi SQL/backend trả cho agent tự sửa
                    return {"error": {"code": "query_failed", "message": str(exc)[:500]}}
            else:
                rows = self.table_rows.get(tbl, [])[: parsed["limit"]]
            return {"table": tbl, "row_count": len(rows), "rows": rows}

        if name == "read_incident":
            inc_id = args.get("incident_id")
            if inc_id and self.incidents:
                matched = [i for i in self.incidents if i.get("incident_id") == inc_id]
                if matched:
                    return {"incident": matched[0]}
            start = args.get("start", "2026-10-27T03:00:00.000Z")
            end = args.get("end", "2026-10-27T03:20:00.000Z")
            alerts = self.toolbox.call("list_alerts", {"start": start, "end": end})
            sources = [args["source"]] if args.get("source") else sorted({
                a.get("group", {}).get("source") for a in alerts.get("alerts", []) if a.get("group", {}).get("source")
            }) or ["binance"]
            violations = {
                s: self.toolbox.call("get_contract_violations", {"source": s, "start": start, "end": end})
                for s in sources
            }
            return {
                "incident_id": inc_id or "INC-CURRENT",
                "alerts": alerts,
                "contract_violations": violations[sources[0]] if len(sources) == 1 else violations,
            }

        if name == "read_config":
            try:
                target = resolve_safe_config_path(str(args.get("path", "")), repo_root=self.repo_root)
            except SecurityValidationError as exc:
                return {"error": {"code": "forbidden_path", "message": str(exc)}}
            except FileNotFoundError as exc:
                return {"error": {"code": "not_found", "message": str(exc)}}
            content = target.read_text(encoding="utf-8")
            return {"path": target.relative_to(self.repo_root.resolve()).as_posix(), "content": content[:4000]}

        return {"error": {"code": "unknown_tool", "message": f"Không có tool '{name}'"}}


class LiveSqlExecutor:
    """Chạy SELECT đã kiểm: bảng Iceberg qua Trino (catalog iceberg), metric_observations qua PostgreSQL."""

    def __init__(self, dsn: str, trino_url: str = "http://trino:8080", timeout: float = 30.0) -> None:
        self.dsn = dsn
        self.trino_url = trino_url
        self.timeout = timeout

    def __call__(self, sql: str, table: str) -> list[dict[str, Any]]:
        if table == "metric_observations":
            import psycopg
            from psycopg.rows import dict_row

            with psycopg.connect(self.dsn, connect_timeout=5, row_factory=dict_row) as conn:
                conn.execute("SET TRANSACTION READ ONLY")
                return [{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in row.items()}
                        for row in conn.execute(sql).fetchall()]
        from observability.collectors.trino_client import TrinoClient

        return TrinoClient(self.trino_url, timeout=self.timeout).query(sql)
