"""Read-only incident API.

Hai chế độ (biến môi trường ``FINOBS_API_MODE``):
  snapshot (mặc định)  replay tổng hợp bất biến (api/replay.py) hoặc file ``FINOBS_API_SNAPSHOT``: demo offline.
  live                 đọc metric store THẬT của môi trường đang chạy (``FINOBS_METRIC_DSN``): bảng
                       ``alerts`` -> gộp sự cố -> RCA tất định (observability/rca/live_rca.py). Chỉ đọc,
                       không ghi ngược vào hệ thống. Cửa sổ mặc định ``FINOBS_API_LOOKBACK_MINUTES`` (180).
``/health`` luôn trả ``mode`` để phân biệt snapshot với live.
"""
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from api.dashboard import router as dashboard
from api.replay import snapshot


class Candidate(BaseModel):
    candidate_node: str
    rank: int
    score: float
    evidence: list[str]


class IncidentSummary(BaseModel):
    id: str
    detected_at: str
    detector: str


class Incident(IncidentSummary):
    alert_evidence: dict[str, Any]
    candidates: list[Candidate]


class Trust(BaseModel):
    source: str
    ts: str
    trust_score: float = Field(ge=0, le=1)


class Snapshot(BaseModel):
    mode: str
    incidents: list[Incident]
    trust: list[Trust]


class Health(BaseModel):
    status: str
    mode: str
    backend: str | None = None


class Slo(BaseModel):
    name: str
    target: float
    window_days: int


class LiveBackend:
    """Backend live chỉ đọc, có cache ngắn để không quét metric store mỗi request."""

    def __init__(self, dsn: str, lookback_minutes: int = 180, ttl_s: float = 15.0,
                 marquez_url: str | None = None, rca=None):
        from observability.rca.live_rca import LiveRca

        self.dsn = dsn
        self.lookback = timedelta(minutes=lookback_minutes)
        self.ttl_s = ttl_s
        self.rca = rca or LiveRca(dsn, marquez_url=marquez_url)
        self._cache: tuple[float, Snapshot] | None = None

    def ping(self) -> str:
        with self.rca._connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM alerts")
            return f"metric_store ok, {cur.fetchone()[0]} alerts"

    def snapshot(self) -> Snapshot:
        if self._cache and time.monotonic() - self._cache[0] < self.ttl_s:
            return self._cache[1]
        end = datetime.now(timezone.utc)
        start = end - self.lookback
        alerts = self.rca.alerts(start, end)
        result = self.rca.incidents(start, end, alerts=alerts)
        incidents = []
        for inc in result["incidents"]:
            first = inc["alerts"][0]
            incidents.append(Incident(
                id=inc["incident_id"], detected_at=inc["started_at"],
                detector=",".join(inc["detectors"]),
                alert_evidence={"first_alert": first, "evidence": inc["first_alert_evidence"],
                                "alert_count": len(inc["alerts"]), "lineage_source": inc["lineage_source"],
                                "grouping_reasons": inc["grouping_reasons"]},
                candidates=[Candidate(candidate_node=c["candidate_node"], rank=c["rank"], score=float(c["score"]),
                                      evidence=[str(e) for e in c["evidence"]]) for c in inc["candidates"]],
            ))
        trust: dict[str, Trust] = {}
        for a in alerts:
            score = (a.get("evidence") or {}).get("source_trust_score")
            if a["detector"] == "cross_source_c1" and isinstance(score, (int, float)):
                trust[a["source"]] = Trust(source=a["source"], ts=a["anomaly_ts"],
                                           trust_score=max(0.0, min(1.0, float(score))))
        snap = Snapshot(mode="live", incidents=incidents, trust=sorted(trust.values(), key=lambda t: t.source))
        self._cache = (time.monotonic(), snap)
        return snap


def _current(app) -> Snapshot:
    if app.state.live is not None:
        try:
            return app.state.live.snapshot()
        except Exception as exc:  # noqa: BLE001 — backend tạm mất: báo 503 rõ ràng, không trả dữ liệu cũ giả
            raise HTTPException(503, detail=f"Live backend unavailable: {type(exc).__name__}") from exc
    return app.state.snapshot


@asynccontextmanager
async def lifespan(app):
    mode = os.getenv("FINOBS_API_MODE", "snapshot").strip().lower()
    app.state.live = None
    if mode == "live":
        dsn = os.getenv("FINOBS_METRIC_DSN")
        if not dsn:
            raise RuntimeError("FINOBS_API_MODE=live cần FINOBS_METRIC_DSN")
        app.state.live = LiveBackend(dsn, int(os.getenv("FINOBS_API_LOOKBACK_MINUTES", "180")),
                                     marquez_url=os.getenv("MARQUEZ_URL") or None)
        app.state.snapshot = None
    else:
        path = os.getenv("FINOBS_API_SNAPSHOT")
        app.state.snapshot = (Snapshot.model_validate_json(Path(path).read_bytes()) if path
                              else Snapshot.model_validate(snapshot()))
    config = Path(__file__).resolve().parents[1] / "observability/slo/slos.yaml"
    app.state.slos = [Slo.model_validate(row) for row in yaml.safe_load(config.read_text(encoding="utf8"))["slos"]]
    yield


app = FastAPI(title="FinObs", lifespan=lifespan)
app.include_router(dashboard)


@app.get("/health")
def health() -> Health:
    if app.state.live is not None:
        try:
            return Health(status="ok", mode="live", backend=app.state.live.ping())
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(503, detail=f"Live backend unavailable: {type(exc).__name__}") from exc
    return Health(status="ok", mode=app.state.snapshot.mode)


@app.get("/incidents", response_model=list[IncidentSummary])
def incidents():
    return _current(app).incidents


@app.get("/incidents/{id}", response_model=Incident)
def incident(id: str, k: int = Query(5, ge=1, le=50)):
    for row in _current(app).incidents:
        if row.id == id:
            return row.model_copy(update={"candidates": [c for c in row.candidates if c.rank <= k]})
    raise HTTPException(404, detail="Unknown incident")


@app.get("/sources/trust", response_model=list[Trust])
def trust():
    return _current(app).trust


@app.get("/slo", response_model=list[Slo])
def slo():
    return app.state.slos
