"""Readers for the sanitized, committed evidence in ``docs/integration/evidence/20261213``.

Files are small (largest ~3.5k lines); each is read once per process and cached by path + mtime.
Nothing here computes new metrics: functions only reshape what the runs recorded.
"""
from __future__ import annotations

import csv
import json
from functools import lru_cache
from pathlib import Path
from typing import Any

from streamlit_app.config import REPO_ROOT

DEFAULT_DIR = REPO_ROOT / "docs/integration/evidence/20261213"

# Runs are kept apart: each has its own window and seed. Never merge their numbers.
RUNS = {
    "e2e-2": {"title": "E2E-2 (`--suite all`, seed 31)", "when": "2026-12-13 14:59–15:38 UTC"},
    "e2e-1": {"title": "E2E-1 (first full run, found BUG-19)", "when": "2026-12-13 ~13:50–14:15 UTC"},
    "faults-3": {"title": "faults-3 (re-scored after BUG-21)", "when": "2026-12-13 14:42–14:58 UTC"},
    "golden-1": {"title": "golden-1 (independent golden)", "when": "2026-12-13"},
}


class EvidenceMissing(FileNotFoundError):
    pass


def _path(base: Path, rel: str) -> Path:
    path = (base / rel).resolve()
    if base.resolve() not in path.parents and path != base.resolve():
        raise EvidenceMissing(f"{rel} is outside the evidence directory")
    if not path.is_file():
        raise EvidenceMissing(f"{rel} not found in {base}")
    return path


@lru_cache(maxsize=64)
def _read_cached(path: str, mtime: float, kind: str) -> Any:
    text = Path(path).read_text(encoding="utf-8")
    if kind == "json":
        return json.loads(text)
    if kind == "csv":
        return list(csv.DictReader(text.splitlines()))
    return text


def read(rel: str, kind: str = "json", base: Path = DEFAULT_DIR) -> Any:
    path = _path(base, rel)
    return _read_cached(str(path), path.stat().st_mtime, kind)


def exists(rel: str, base: Path = DEFAULT_DIR) -> bool:
    try:
        _path(base, rel)
        return True
    except EvidenceMissing:
        return False


# ------------------------------------------------------------------ RCA / incidents (E2E-2)
def live_shape_incident(inc: dict) -> dict:
    """Same mapping as ``api.main.LiveBackend.snapshot`` (LiveRca output -> API ``Incident``).

    Fields the live API does not expose (sources, impacted downstream, per-method ranking) are kept
    under ``evidence_context`` so pages can show them with their provenance.
    """
    first = inc["alerts"][0]
    return {
        "id": inc["incident_id"],
        "detected_at": inc["started_at"],
        "detector": ",".join(inc["detectors"]),
        "alert_evidence": {"first_alert": first, "evidence": inc.get("first_alert_evidence") or {},
                           "alert_count": len(inc["alerts"]), "lineage_source": inc.get("lineage_source"),
                           "grouping_reasons": inc.get("grouping_reasons", [])},
        "candidates": [{"candidate_node": c["candidate_node"], "rank": c["rank"], "score": float(c["score"]),
                        "evidence": [str(e) for e in c.get("evidence", [])]} for c in inc.get("candidates", [])],
        "evidence_context": {
            "ended_at": inc.get("ended_at"), "severity": inc.get("severity"), "sources": inc.get("sources", []),
            "symbols": inc.get("symbols", []), "affected_assets": inc.get("affected_assets", []),
            "impacted_downstream": inc.get("impacted_downstream", []),
            "candidates_by_method": inc.get("candidates_by_method", {}),
            "diagnosed_at": inc.get("diagnosed_at"),
        },
    }


def e2e_rca(base: Path = DEFAULT_DIR) -> dict:
    return read("e2e-2/rca-results.json", base=base)


def e2e_incidents(base: Path = DEFAULT_DIR) -> list[dict]:
    return [live_shape_incident(inc) for inc in e2e_rca(base)["result"]["incidents"]]


def e2e_alerts(base: Path = DEFAULT_DIR) -> list[dict]:
    """Alerts of the E2E-2 RCA window. ``ts`` = anomaly time (as in ``/alerts``); status was not recorded."""
    rows = []
    for inc in e2e_rca(base)["result"]["incidents"]:
        for a in inc["alerts"]:
            rows.append({**a, "ts": a["anomaly_ts"], "status": None, "incident_id": inc["incident_id"]})
    return sorted(rows, key=lambda r: (r["ts"], r["alert_id"]), reverse=True)


def run_steps(run: str, base: Path = DEFAULT_DIR) -> list[dict]:
    return read(f"{run}/test-results.json", base=base)


def step_evidence(run: str, prefix: str, base: Path = DEFAULT_DIR) -> dict | None:
    for step in run_steps(run, base):
        if step["step"].startswith(prefix):
            return step
    return None


def e2e_trust(base: Path = DEFAULT_DIR) -> list[dict]:
    """``/sources/trust`` as answered by the live API during E2E-2 (step 'FastAPI live mode')."""
    step = step_evidence("e2e-2", "FastAPI live mode", base)
    return list((step or {}).get("evidence", {}).get("trust", []))


def e2e_window(base: Path = DEFAULT_DIR) -> tuple[str, str]:
    window = e2e_rca(base)["result"]["window"]
    return window["start"], window["end"]


def summary_md(run: str, base: Path = DEFAULT_DIR) -> str | None:
    try:
        return read(f"{run}/summary.md", "text", base)
    except EvidenceMissing:
        return None


def csv_rows(rel: str, base: Path = DEFAULT_DIR) -> list[dict]:
    return read(rel, "csv", base)


def parse_json_cell(value: str | None) -> Any:
    if not value:
        return None
    try:
        return json.loads(value)
    except ValueError:
        return value
