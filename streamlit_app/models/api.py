"""Response models mirroring api/main.py and docs/integration/dashboard-api-contract.md.

Models accept extra fields (the backend may add some) but never invent missing ones: optional
fields stay ``None`` and the UI shows them as unavailable. ``dec`` fields are decimal strings and
are parsed with :class:`~decimal.Decimal`.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Any, Generic, TypeVar

from pydantic import BaseModel, ConfigDict, Field

T = TypeVar("T")


class _Model(BaseModel):
    model_config = ConfigDict(extra="allow")


# ---------------------------------------------------------------- five compatible endpoints
class Health(_Model):
    status: str
    mode: str
    backend: str | None = None


class IncidentSummary(_Model):
    id: str
    detected_at: str
    detector: str


class Candidate(_Model):
    candidate_node: str
    rank: int
    score: float
    evidence: list[str] = Field(default_factory=list)


class Incident(IncidentSummary):
    alert_evidence: dict[str, Any] = Field(default_factory=dict)
    candidates: list[Candidate] = Field(default_factory=list)


class Trust(_Model):
    source: str
    ts: str
    trust_score: float = Field(ge=0, le=1)


class QualityDay(_Model):
    day: str
    source: str
    minutes: int = Field(gt=0)
    fresh: int = Field(ge=0)
    active: int = Field(ge=0)


class ArchiveQuality(_Model):
    snapshot_id: str
    age_limit: float
    min_trades: int
    days: list[QualityDay]

    @property
    def day_count(self) -> int:
        return len({r.day for r in self.days})

    def share(self, field: str) -> float:
        return sum(getattr(r, field) for r in self.days) / sum(r.minutes for r in self.days)


class Slo(_Model):
    name: str
    target: float
    window_days: int


# ---------------------------------------------------------------- paged endpoints
class Page(_Model, Generic[T]):
    mode: str
    backend: str
    offset: int
    limit: int
    next_offset: int | None = None
    items: list[T] = Field(default_factory=list)


class MetricObservation(_Model):
    observed_at: str
    metric_name: str
    dimensions: dict[str, Any] = Field(default_factory=dict)
    window_start: str | None = None
    window_end: str | None = None
    value: Decimal | None = None
    status: str
    sample_count: int | None = None
    unit: str | None = None
    pillar: str | None = None


class Alert(_Model):
    alert_id: str
    detector: str
    metric: str
    source: str
    symbol: str
    asset: str
    ts: str
    detected_at: str
    severity: str
    status: str | None = None  # absent in older evidence files
    score: float
    observed: float | None = None
    baseline: float | None = None


class LayerStat(_Model):
    layer: str
    source: str
    symbol_canonical: str
    row_count: int


class Ohlcv(_Model):
    minute: str
    source: str
    symbol_std: str
    symbol_canonical: str
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal | None = None  # contract: always present; None only for the synthetic replay fixture
    trade_count: int


class Gauge(_Model):
    metric: str
    job: str
    instance: str
    query: str | None = None
    stat: str | None = None
    ts: str
    value: float | None = None


class Check(_Model):
    layer: str
    expected: int
    actual: int | None = None
    result: str


class Pilot(_Model):
    pilot: str
    dataset_profile: str
    snapshot_id: str
    event_time_range: list[str] = Field(default_factory=list)
    records: int
    by_symbol: dict[str, int] = Field(default_factory=dict)
    contract_invalid: int
    duplicate_event_ids: int
    reconciliation: str
    rows: list[Check] = Field(default_factory=list)
    audit: str | None = None
    kafka_lag: int | None = None
    has_historical: bool = False


class HistoricalPoint(_Model):
    pilot: str
    dataset_profile: str
    snapshot_id: str
    scenario: str
    source: str
    symbol: str
    metric: str
    ts: str
    value: float | None = None
    alerts: int


class HistoricalIncident(_Model):
    start: str
    end: str
    alerts: int
    reasons: list[str] = Field(default_factory=list)
    top: dict[str, list[str]] = Field(default_factory=dict)


class HistoricalScenario(_Model):
    pilot: str
    dataset_profile: str
    snapshot_id: str
    scenario: str
    injection_window: list[str] = Field(default_factory=list)
    warmup_end: str | None = None
    changed_records: int
    expected: list[str] = Field(default_factory=list)
    alerts: int
    new_alerts: int
    matches: int
    first_match: str | None = None
    ambiguous: int
    incidents: list[HistoricalIncident] = Field(default_factory=list)
    result: str
