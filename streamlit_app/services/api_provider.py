"""Provider backed by the FinObs HTTP API (live server or the in-process snapshot app)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Protocol
from urllib.parse import quote

from streamlit_app.models import api as m
from streamlit_app.services.api_client import ApiResponse, FinObsApiClient, PagedResponse, normalize_params
from streamlit_app.services.data_provider import (
    DataLabel,
    Result,
    TimeWindow,
    failed,
    label_for_mode,
    unavailable,
)
from streamlit_app.utils.timefmt import newest

ITEM_MODELS: dict[str, Any] = {
    "MetricObservation": m.MetricObservation, "Alert": m.Alert, "LayerStat": m.LayerStat, "Ohlcv": m.Ohlcv,
    "Gauge": m.Gauge, "Pilot": m.Pilot, "HistoricalPoint": m.HistoricalPoint,
    "HistoricalScenario": m.HistoricalScenario,
}

# Endpoint -> (item model, timestamp field used for staleness)
PAGED = {
    "/metrics": ("MetricObservation", "observed_at"),
    "/alerts": ("Alert", "ts"),
    "/layers/stats": ("LayerStat", None),
    "/ohlcv": ("Ohlcv", "minute"),
    "/pipeline/health": ("Gauge", None),
    "/pilots": ("Pilot", None),
    "/historical": ("HistoricalPoint", None),
    "/historical/scenarios": ("HistoricalScenario", None),
}
COMPAT = ("/health", "/incidents", "/incidents/{id}", "/sources/trust", "/slo")


class Fetcher(Protocol):
    """Transport used by providers; the Streamlit app wires a cached implementation."""

    def get(self, path: str, params: tuple[tuple[str, str], ...]) -> ApiResponse: ...
    def get_all(self, path: str, params: tuple[tuple[str, str], ...], model_name: str,
                max_items: int) -> PagedResponse: ...


class DirectFetcher:
    """No cache: one HTTP request per call (tests, scripts)."""

    def __init__(self, client: FinObsApiClient):
        self.client = client

    def get(self, path, params):
        return self.client.get(path, params)

    def get_all(self, path, params, model_name, max_items):
        return self.client.get_all_pages(path, dict(params), ITEM_MODELS[model_name], max_items=max_items)


class ApiProvider:
    """Reads the documented GET endpoints. Labels come from the ``mode`` the API reports."""

    def __init__(self, key: str, name: str, description: str, fetcher: Fetcher, *, base_url: str,
                 paged_endpoints: bool = True, stale_after_s: int = 900, max_rows: int = 5000):
        self.key = key
        self.name = name
        self.description = description
        self.fetcher = fetcher
        self.base_url = base_url
        self.paged_endpoints = paged_endpoints
        self.stale_after_s = stale_after_s
        self.max_rows = max_rows
        # Provider instances are local to a rerun. Never share a user's chosen
        # archive window via the cached HTTP client.
        self.archive_window: TimeWindow | None = None

    # ------------------------------------------------------------------ capabilities
    def capabilities(self) -> dict[str, str | None]:
        reason = None if self.paged_endpoints else (
            "Bản mô phỏng chỉ có sự cố, độ tin cậy của nguồn và mục tiêu dịch vụ.")
        return {"incidents": None, "rca": None, "trust": None, "slo": None, "metrics": reason, "alerts": reason,
                "layer_stats": reason, "ohlcv": reason, "pipeline_health": reason, "pilots": reason,
                "historical": reason}

    def default_window(self) -> TimeWindow:
        end = datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=1)
        return TimeWindow(end - timedelta(hours=1), end)

    # ------------------------------------------------------------------ compatible endpoints
    def health(self) -> Result:
        resp = self.fetcher.get("/health", ())
        health, resp = FinObsApiClient.parse(resp, m.Health)
        if not resp.ok:
            return failed("GET /health", resp.error, latency_ms=resp.latency_ms)
        return Result(data=health, label=label_for_mode(health.mode), origin="GET /health", mode=health.mode,
                      backend=health.backend, fetched_at=resp.fetched_at, latency_ms=resp.latency_ms)

    def _mode(self) -> str | None:
        health = self.health()
        return health.mode if health.ok else None

    def _compat(self, path: str, model: Any, params: tuple = (), origin: str | None = None) -> Result:
        origin = origin or f"GET {path}"
        resp = self.fetcher.get(path, params)
        data, resp = FinObsApiClient.parse(resp, model)
        mode = self._mode()
        if not resp.ok:
            return failed(origin, resp.error, latency_ms=resp.latency_ms, mode=mode)
        note = None if mode else "Chưa xác nhận chế độ do dịch vụ không phản hồi."
        return Result(data=data, label=label_for_mode(mode) if mode else DataLabel.DISCONNECTED, origin=origin,
                      mode=mode, fetched_at=resp.fetched_at, latency_ms=resp.latency_ms, note=note)

    def incidents(self) -> Result:
        params = self.archive_window.params() if self.archive_window else {}
        return self._compat("/incidents", list[m.IncidentSummary], normalize_params(params))

    def incident(self, incident_id: str, k: int = 5) -> Result:
        path = f"/incidents/{quote(incident_id, safe='')}"
        params = self.archive_window.params() if self.archive_window else {}
        return self._compat(path, m.Incident, normalize_params({**params, "k": k}), origin=f"GET {path}?k={k}")

    def trust(self) -> Result:
        return self._compat("/sources/trust", list[m.Trust])

    def archive_quality(self) -> Result:
        return self._compat("/history/quality", m.ArchiveQuality)

    def slo(self) -> Result:
        return self._compat("/slo", list[m.Slo])

    # ------------------------------------------------------------------ paged endpoints
    def _paged(self, path: str, params: dict[str, Any], window: TimeWindow | None = None,
               capability: str = "metrics") -> Result:
        reason = self.capabilities().get(capability)
        if reason:
            return unavailable(f"GET {path}", reason)
        model_name, ts_field = PAGED[path]
        query = dict(params)
        if window is not None:
            query.update(window.params())
        norm = normalize_params(query)
        origin = f"GET {path}" + (f" [{norm_text(norm)}]" if norm else "")
        page = self.fetcher.get_all(path, norm, model_name, self.max_rows)
        if not page.ok:
            return failed(origin, page.error, latency_ms=page.latency_ms, mode=page.mode)
        result = Result(data=page.items, label=label_for_mode(page.mode), origin=origin, mode=page.mode,
                        backend=page.backend, fetched_at=page.fetched_at, truncated=page.truncated,
                        latency_ms=page.latency_ms,
                        note=(f"Chỉ hiển thị {self.max_rows} dòng đầu tiên. Hãy thu hẹp khoảng thời gian hoặc bộ lọc." if page.truncated
                              else None))
        if ts_field and window is not None:
            # Staleness only makes sense for a window that ends now; a past window is old by design.
            live_window = abs((datetime.now(timezone.utc) - window.end).total_seconds()) < self.stale_after_s
            newest_ts = newest(getattr(item, ts_field) for item in page.items)
            if live_window and page.items:
                return result.with_staleness(newest_ts, self.stale_after_s)
            result.newest_ts = newest_ts
        return result

    def metrics(self, window: TimeWindow, *, metric=None, source=None, symbol=None, pillar=None) -> Result:
        return self._paged("/metrics", {"metric": metric, "source": source, "symbol": symbol, "pillar": pillar},
                           window, "metrics")

    def alerts(self, window: TimeWindow, *, detector=None, source=None, symbol=None, severity=None,
               status=None) -> Result:
        return self._paged("/alerts", {"detector": detector, "source": source, "symbol": symbol,
                                       "severity": severity, "status": status}, window, "alerts")

    def layer_stats(self, window: TimeWindow, *, source=None, symbol_canonical=None) -> Result:
        params = {"source": source, "symbol_canonical": symbol_canonical}
        if self.archive_window:
            params["rollup"] = True
        return self._paged("/layers/stats", params, window, "layer_stats")

    def ohlcv(self, window: TimeWindow, *, source=None, symbol_std=None) -> Result:
        return self._paged("/ohlcv", {"source": source, "symbol_std": symbol_std}, window, "ohlcv")

    def pipeline_health(self, at: datetime | None = None) -> Result:
        if self.archive_window:
            return unavailable("GET /pipeline/health", "Kho lịch sử chỉ lưu số lượng từng tầng.")
        return self._paged("/pipeline/health", {"at": at}, None, "pipeline_health")

    def pilots(self, window: TimeWindow | None = None, *, pilot=None) -> Result:
        return self._paged("/pilots", {"pilot": pilot}, window, "pilots")

    def historical(self, window: TimeWindow | None = None, *, pilot=None, scenario=None, source=None, symbol=None,
                   metric=None) -> Result:
        return self._paged("/historical", {"pilot": pilot, "scenario": scenario, "source": source,
                                           "symbol": symbol, "metric": metric}, window, "historical")

    def scenarios(self, window: TimeWindow | None = None, *, pilot=None, scenario=None) -> Result:
        return self._paged("/historical/scenarios", {"pilot": pilot, "scenario": scenario}, window, "historical")


def norm_text(norm: tuple[tuple[str, str], ...]) -> str:
    return "&".join(f"{k}={v}" for k, v in norm)
