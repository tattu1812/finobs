"""Provider interface shared by snapshot, live and historical modes.

Every call returns a :class:`Result` carrying the data *and* where it came from (``label``, ``origin``,
``mode`` reported by the API). A provider that cannot serve a feature returns ``UNAVAILABLE`` with the
reason; it never borrows another mode's data.
"""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Generic, Protocol, TypeVar

from streamlit_app.services.api_client import ApiError, ErrorKind, utc_now_iso

T = TypeVar("T")


class DataLabel(str, Enum):
    LIVE = "LIVE"
    HISTORICAL = "HISTORICAL"
    SYNTHETIC = "SYNTHETIC"
    SNAPSHOT = "SNAPSHOT"          # API serves a snapshot file whose mode is neither of the above
    SIMULATED = "SIMULATED"
    STALE = "STALE"
    DISCONNECTED = "DISCONNECTED"
    UNAVAILABLE = "UNAVAILABLE"    # feature not provided by this mode/backend


LABEL_HELP = {
    DataLabel.LIVE: "Read now from the running finobs-it API (mode=live).",
    DataLabel.HISTORICAL: "Stored report or verified evidence from a past run; not the current state.",
    DataLabel.SYNTHETIC: "Deterministic synthetic replay (api/replay.py), the API's offline demo snapshot.",
    DataLabel.SNAPSHOT: "API serves a snapshot file; see the mode string reported by /health.",
    DataLabel.SIMULATED: "Component simulated for testing (e.g. fake LLM); not a measurement.",
    DataLabel.STALE: "Connected, but the newest record is older than the staleness threshold.",
    DataLabel.DISCONNECTED: "The API or one of its backends did not answer; no data is shown in its place.",
    DataLabel.UNAVAILABLE: "Not provided by this mode or by the backend yet (see api-requirements.md).",
}


def label_for_mode(mode: str | None) -> DataLabel:
    if not mode:
        return DataLabel.UNAVAILABLE
    return {"live": DataLabel.LIVE, "synthetic_replay": DataLabel.SYNTHETIC,
            "historical": DataLabel.HISTORICAL, "simulated": DataLabel.SIMULATED}.get(mode, DataLabel.SNAPSHOT)


DISCONNECT_KINDS = (ErrorKind.UNAVAILABLE, ErrorKind.TIMEOUT, ErrorKind.SERVICE, ErrorKind.SERVER)


@dataclass(frozen=True)
class TimeWindow:
    """Half-open UTC window ``[start, end)``; fixed while paging (the contract's ``W``)."""

    start: datetime
    end: datetime

    def __post_init__(self):
        if self.start.tzinfo is None or self.end.tzinfo is None:
            raise ValueError("TimeWindow needs timezone-aware datetimes")
        if not self.start < self.end:
            raise ValueError("TimeWindow start must be before end")

    @property
    def minutes(self) -> float:
        return (self.end - self.start).total_seconds() / 60

    def params(self) -> dict[str, datetime]:
        return {"start": self.start.astimezone(timezone.utc), "end": self.end.astimezone(timezone.utc)}


@dataclass
class Result(Generic[T]):
    data: T | None
    label: DataLabel
    origin: str
    fetched_at: str = field(default_factory=utc_now_iso)
    mode: str | None = None
    backend: str | None = None
    error: ApiError | None = None
    truncated: bool = False
    note: str | None = None
    latency_ms: float | None = None
    newest_ts: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None and self.label not in (DataLabel.DISCONNECTED, DataLabel.UNAVAILABLE)

    @property
    def is_empty(self) -> bool:
        return self.ok and not self.data

    def with_staleness(self, newest_ts: str | None, stale_after_s: int, now: datetime | None = None) -> "Result[T]":
        """Mark live data STALE when its newest timestamp is older than ``stale_after_s``."""
        if newest_ts is None or self.label != DataLabel.LIVE:
            return replace(self, newest_ts=newest_ts)
        from streamlit_app.utils.timefmt import age_seconds

        age = age_seconds(newest_ts, now)
        if age is not None and age > stale_after_s:
            from streamlit_app.utils.timefmt import humanize_seconds

            return replace(self, label=DataLabel.STALE, newest_ts=newest_ts,
                           note=f"Newest record is {humanize_seconds(age)} old (threshold "
                                f"{humanize_seconds(stale_after_s)}).")
        return replace(self, newest_ts=newest_ts)


def unavailable(origin: str, reason: str) -> Result[Any]:
    return Result(data=None, label=DataLabel.UNAVAILABLE, origin=origin, note=reason)


def failed(origin: str, error: ApiError, *, latency_ms: float | None = None, mode: str | None = None) -> Result[Any]:
    """Network/5xx -> DISCONNECTED; 404/422/bad payload keep the mode label and carry the error."""
    if error.kind in DISCONNECT_KINDS or not mode:
        label = DataLabel.DISCONNECTED
    else:
        label = label_for_mode(mode)
    return Result(data=None, label=label, origin=origin, error=error, latency_ms=latency_ms, mode=mode)


class DataProvider(Protocol):
    """What every mode offers. Methods not supported by a mode return ``UNAVAILABLE``."""

    key: str
    name: str
    description: str

    def capabilities(self) -> dict[str, str | None]: ...
    def health(self) -> Result: ...
    def incidents(self) -> Result: ...
    def incident(self, incident_id: str, k: int = 5) -> Result: ...
    def trust(self) -> Result: ...
    def slo(self) -> Result: ...
    def metrics(self, window: TimeWindow, **filters: str | None) -> Result: ...
    def alerts(self, window: TimeWindow, **filters: str | None) -> Result: ...
    def layer_stats(self, window: TimeWindow, **filters: str | None) -> Result: ...
    def ohlcv(self, window: TimeWindow, **filters: str | None) -> Result: ...
    def pipeline_health(self, at: datetime | None = None) -> Result: ...
    def pilots(self, window: TimeWindow | None = None, **filters: str | None) -> Result: ...
    def historical(self, window: TimeWindow | None = None, **filters: str | None) -> Result: ...
    def scenarios(self, window: TimeWindow | None = None, **filters: str | None) -> Result: ...
