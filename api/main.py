"""Read-only incident API backed by an immutable replay export."""
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import yaml
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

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


class Slo(BaseModel):
    name: str
    target: float
    window_days: int


@asynccontextmanager
async def lifespan(app):
    path = os.getenv("FINOBS_API_SNAPSHOT")
    app.state.snapshot = (Snapshot.model_validate_json(Path(path).read_bytes()) if path
                          else Snapshot.model_validate(snapshot()))
    config = Path(__file__).resolve().parents[1] / "observability/slo/slos.yaml"
    app.state.slos = [Slo.model_validate(row) for row in yaml.safe_load(config.read_text(encoding="utf8"))["slos"]]
    yield


app = FastAPI(title="FinObs", lifespan=lifespan)


@app.get("/health")
def health() -> Health:
    return Health(status="ok", mode=app.state.snapshot.mode)


@app.get("/incidents", response_model=list[IncidentSummary])
def incidents():
    return app.state.snapshot.incidents


@app.get("/incidents/{id}", response_model=Incident)
def incident(id: str, k: int = Query(5, ge=1, le=50)):
    for row in app.state.snapshot.incidents:
        if row.id == id:
            return row.model_copy(update={"candidates": [c for c in row.candidates if c.rank <= k]})
    raise HTTPException(404, detail="Unknown incident")


@app.get("/sources/trust", response_model=list[Trust])
def trust():
    return app.state.snapshot.trust


@app.get("/slo", response_model=list[Slo])
def slo():
    return app.state.slos

