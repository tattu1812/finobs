"""Static pipeline topology + measured state.

Topology follows README (architecture), ``observability/rca/live_rca.STATIC_JOBS`` (lineage job and
dataset names) and ``docs/integration/system-audit.md``. State comes only from measurements:
Prometheus ``up`` via ``/pipeline/health``, or a successful query through Trino / the metric store.
Anything else is "not measured" — the topology alone never implies health.
"""
from __future__ import annotations

from dataclasses import dataclass

from streamlit_app.components.theme import BORDER, MUTED, PANEL_2, STATUS_COLORS, TEXT

# node id -> (label, kind)
NODES: dict[str, tuple[str, str]] = {
    "binance": ("Binance WS", "source"),
    "coinbase": ("Coinbase WS", "source"),
    "kraken_vn": ("Kraken WS · VNStock\n(also supported)", "source"),
    "producer": ("producer\ncontract gate", "job"),
    "kafka": ("Kafka\nraw.<source>.trade", "store"),
    "dlq": ("raw.dlq", "store"),
    "bronze_job": ("bronze-stream\nSpark", "job"),
    "bronze": ("Bronze\nbronze.trades_raw", "table"),
    "silver_job": ("silver-gold\nSpark", "job"),
    "silver": ("Silver\nsilver.trades", "table"),
    "gold": ("Gold\nohlcv_1m · cross_exchange_spread", "table"),
    "iceberg": ("Iceberg REST + MinIO", "store"),
    "trino": ("Trino", "service"),
    "collector": ("metrics-collector", "job"),
    "metric_store": ("Metric store\nPostgreSQL", "store"),
    "detector": ("detector-runner\nrule · z-score · bounds · C1", "job"),
    "rca": ("RCA (LiveRca)\nlineage · BARO · RCD · hybrid", "job"),
    "api": ("FastAPI\nread-only", "service"),
    "prometheus": ("Prometheus", "service"),
    "alertmanager": ("Alertmanager", "service"),
    "airflow": ("Airflow D+1\nreconcile", "job"),
}
EDGES = [
    ("binance", "producer"), ("coinbase", "producer"), ("kraken_vn", "producer"),
    ("producer", "kafka"), ("producer", "dlq"), ("kafka", "bronze_job"), ("bronze_job", "bronze"),
    ("bronze", "silver_job"), ("silver_job", "silver"), ("silver_job", "gold"),
    ("bronze", "iceberg"), ("silver", "iceberg"), ("gold", "iceberg"), ("iceberg", "trino"),
    ("producer", "collector"), ("trino", "collector"), ("collector", "metric_store"),
    ("metric_store", "detector"), ("detector", "metric_store"), ("metric_store", "rca"), ("rca", "api"),
    ("metric_store", "api"), ("trino", "api"),
    ("bronze_job", "prometheus"), ("silver_job", "prometheus"), ("detector", "prometheus"),
    ("prometheus", "alertmanager"), ("airflow", "iceberg"),
]
ROWS = [
    ["binance", "coinbase", "kraken_vn"],
    ["producer", "kafka", "dlq", "airflow"],
    ["bronze_job", "bronze", "silver_job", "silver", "gold"],
    ["iceberg", "trino", "prometheus", "alertmanager"],
    ["collector", "metric_store", "detector", "rca", "api"],
]
# Prometheus scrape job/instance -> node
UP_TARGETS = {("producer", None): "producer", ("spark-streaming", "bronze-stream"): "bronze_job",
              ("spark-streaming", "silver-gold"): "silver_job", ("detector-runner", None): "detector",
              ("alertmanager", None): "alertmanager", ("prometheus", None): "prometheus",
              ("airflow", None): "airflow"}

STATE_STYLE = {
    "up": (STATUS_COLORS["ok"], "UP"),
    "reachable": (STATUS_COLORS["info"], "QUERY OK"),
    "down": (STATUS_COLORS["error"], "DOWN"),
    "error": (STATUS_COLORS["error"], "QUERY FAILED"),
    "unmeasured": (MUTED, "NOT MEASURED"),
}


@dataclass
class NodeState:
    state: str = "unmeasured"
    detail: str = ""


def node_for_target(job: str, instance: str) -> str | None:
    host = instance.split(":", 1)[0]
    return UP_TARGETS.get((job, host)) or UP_TARGETS.get((job, None))


def measure(gauges: list | None, *, trino_ok: bool | None, metric_store_ok: bool | None,
            incidents_ok: bool | None, api_ok: bool | None) -> dict[str, NodeState]:
    """Combine measurements; ``None`` = the probe was not run (keeps NOT MEASURED)."""
    states = {node: NodeState() for node in NODES}
    for g in gauges or []:
        if g.metric != "up":
            continue
        node = node_for_target(g.job, g.instance)
        if node is None:
            continue
        if g.value is None:
            states[node] = NodeState("unmeasured", f"{g.job}@{g.instance}: non-finite sample")
        else:
            up = g.value >= 1
            states[node] = NodeState("up" if up else "down", f"Prometheus up{{job={g.job}, instance={g.instance}}}"
                                     f" = {g.value:g}")
    for node, ok, what in (("trino", trino_ok, "GET /layers/stats via Trino"),
                           ("metric_store", metric_store_ok, "GET /metrics via PostgreSQL"),
                           ("rca", incidents_ok, "GET /incidents (LiveRca in the API)"),
                           ("api", api_ok, "GET /health")):
        if ok is not None:
            states[node] = NodeState("reachable" if ok else "error", what)
    if trino_ok:
        states["iceberg"] = NodeState("reachable", "Iceberg tables answered through Trino")
    return states


def topology_dot(states: dict[str, NodeState], highlight: set[str] | None = None) -> str:
    lines = ["digraph G {", 'rankdir=TB; bgcolor="transparent"; nodesep=0.35; ranksep=0.5; newrank=true;',
             f'node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=13, fontcolor="{TEXT}", '
             f'fillcolor="{PANEL_2}", color="{BORDER}", penwidth=1.4, margin="0.14,0.07"];',
             f'edge [color="{MUTED}", arrowsize=0.6, penwidth=0.9];']
    # A compact grid (ingest -> lakehouse -> query/monitoring -> observability) instead of one long chain,
    # so labels stay readable at laptop widths.
    for row in ROWS:
        lines.append("{rank=same; " + " ".join(f'"{n}";' for n in row) + "}")
    for node, (label, kind) in NODES.items():
        st_ = states.get(node, NodeState())
        color, text = STATE_STYLE[st_.state]
        border = "#e0b400" if highlight and node in highlight else color
        width = 2.6 if highlight and node in highlight else 1.4
        style = '"rounded,filled,dashed"' if node == "kraken_vn" else '"rounded,filled"'
        safe = label.replace('"', "'").replace("\n", "\\n")
        lines.append(f'"{node}" [label="{safe}\\n[{text}]", color="{border}", penwidth={width}, style={style}];')
    for a, b in EDGES:
        lines.append(f'"{a}" -> "{b}";')
    lines.append("}")
    return "\n".join(lines)


def lineage_dot(edges: list[tuple[str, str]], candidates: dict[str, int], impacted: set[str],
                affected: set[str]) -> str:
    """Dataset lineage with RCA rank annotations (rank 1 = strongest candidate)."""
    from streamlit_app.utils.transform import node_label

    nodes = sorted({n for e in edges for n in e} | set(candidates))
    lines = ["digraph L {", 'rankdir=LR; bgcolor="transparent"; nodesep=0.3; ranksep=0.5;',
             f'node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=10, fontcolor="{TEXT}", '
             f'fillcolor="{PANEL_2}", color="{BORDER}", penwidth=1.3];', f'edge [color="{MUTED}", arrowsize=0.6];']
    for n in nodes:
        tags = []
        color, width = BORDER, 1.3
        if n in candidates:
            tags.append(f"candidate #{candidates[n]}")
            color, width = ("#f2495c", 2.8) if candidates[n] == 1 else ("#ff9830", 2.0)
        if n in affected:
            tags.append("alerting asset")
        if n in impacted:
            tags.append("impacted downstream")
            if n not in candidates:
                color = "#e0b400"
        label = node_label(n) + (f"\\n[{', '.join(tags)}]" if tags else "")
        lines.append(f'"{n}" [label="{label}", color="{color}", penwidth={width}];')
    for a, b in edges:
        lines.append(f'"{a}" -> "{b}";')
    lines.append("}")
    return "\n".join(lines)
