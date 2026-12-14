"""Read-only HTTP client for the FinObs API (GET only, finite timeout, bounded retry).

The client never raises for HTTP or network problems: every call returns an :class:`ApiResponse`
whose ``error`` says what went wrong (unavailable, timeout, 404, 422, 5xx, bad payload). Pages decide
how to show the error; nothing here substitutes demo data.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable

import httpx
from pydantic import BaseModel, TypeAdapter, ValidationError

# Retrying is only safe and useful for transient failures of an idempotent GET.
RETRY_STATUS = frozenset({502, 503, 504})
PAGE_LIMIT_MAX = 500


class ErrorKind(str, Enum):
    UNAVAILABLE = "unavailable"      # connection refused / DNS / transport error
    TIMEOUT = "timeout"
    NOT_FOUND = "not_found"          # 404
    VALIDATION = "validation"        # 422 (bad window, k out of range, bad enum ...)
    NOT_ALLOWED = "not_allowed"      # 405
    SERVICE = "service_unavailable"  # 503 (backend such as Trino or the metric store is down)
    SERVER = "server_error"          # other 5xx
    CLIENT = "client_error"          # other 4xx
    BAD_PAYLOAD = "bad_payload"      # 200 but not the documented schema


@dataclass(frozen=True)
class ApiError:
    kind: ErrorKind
    message: str
    status: int | None = None
    detail: Any = None

    def describe(self) -> str:
        code = f"HTTP {self.status} · " if self.status else ""
        return f"{code}{self.kind.value}: {self.message}"


@dataclass(frozen=True)
class ApiResponse:
    path: str
    params: tuple[tuple[str, str], ...]
    status: int | None
    data: Any
    latency_ms: float
    fetched_at: str
    attempts: int = 1
    error: ApiError | None = None

    @property
    def ok(self) -> bool:
        return self.error is None


@dataclass
class PagedResponse:
    """All pages of a paged endpoint for one fixed filter (``offset`` follows ``next_offset``)."""

    path: str
    items: list[Any] = field(default_factory=list)
    mode: str | None = None
    backend: str | None = None
    pages: int = 0
    truncated: bool = False
    latency_ms: float = 0.0
    fetched_at: str = ""
    error: ApiError | None = None

    @property
    def ok(self) -> bool:
        return self.error is None


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def iso_z(value: datetime) -> str:
    """UTC ISO-8601 with ``Z`` (the contract asks for UTC; avoids encoding ``+`` in offsets)."""
    if value.tzinfo is None:
        raise ValueError("naive datetime: pass a timezone-aware value")
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_params(params: dict[str, Any] | None) -> tuple[tuple[str, str], ...]:
    """Stable, hashable query parameters (drops ``None`` and empty strings, formats datetimes)."""
    out = []
    for key, value in sorted((params or {}).items()):
        if value is None or value == "":
            continue
        if isinstance(value, datetime):
            value = iso_z(value)
        elif isinstance(value, bool):
            value = "true" if value else "false"
        out.append((key, str(value)))
    return tuple(out)


def _detail(response: httpx.Response) -> Any:
    try:
        body = response.json()
    except ValueError:
        return response.text[:300]
    return body.get("detail", body) if isinstance(body, dict) else body


def _error_for_status(status: int, detail: Any) -> ApiError:
    text = detail if isinstance(detail, str) else _validation_text(detail)
    if status == 404:
        return ApiError(ErrorKind.NOT_FOUND, text or "Not found", status, detail)
    if status == 422:
        return ApiError(ErrorKind.VALIDATION, text or "Invalid request", status, detail)
    if status == 405:
        return ApiError(ErrorKind.NOT_ALLOWED, text or "Method not allowed (read-only API)", status, detail)
    if status == 503:
        return ApiError(ErrorKind.SERVICE, text or "Service unavailable", status, detail)
    if status >= 500:
        return ApiError(ErrorKind.SERVER, text or "Server error", status, detail)
    return ApiError(ErrorKind.CLIENT, text or f"HTTP {status}", status, detail)


def _validation_text(detail: Any) -> str:
    """FastAPI 422 ``detail`` is a list of ``{loc, msg}``; make it one readable line."""
    if isinstance(detail, list):
        parts = []
        for item in detail[:3]:
            if isinstance(item, dict):
                loc = ".".join(str(x) for x in item.get("loc", []) if x not in ("query", "path"))
                parts.append(f"{loc}: {item.get('msg', '')}".strip(": "))
        return "; ".join(parts)
    return "" if detail is None else str(detail)[:300]


class FinObsApiClient:
    """GET-only client. ``http_client`` may be any :class:`httpx.Client` (e.g. an in-process TestClient)."""

    def __init__(self, base_url: str, *, timeout_s: float = 8.0, retries: int = 1, backoff_s: float = 0.4,
                 http_client: httpx.Client | None = None, sleep: Callable[[float], None] = time.sleep):
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s
        self.retries = max(0, retries)
        self.backoff_s = backoff_s
        self._sleep = sleep
        self._http = http_client or httpx.Client(timeout=httpx.Timeout(timeout_s, connect=min(3.0, timeout_s)),
                                                 headers={"Accept": "application/json",
                                                          "User-Agent": "finobs-dashboard"})

    def close(self) -> None:
        self._http.close()

    # ------------------------------------------------------------------ raw GET
    def get(self, path: str, params: dict[str, Any] | tuple | None = None) -> ApiResponse:
        norm = params if isinstance(params, tuple) else normalize_params(params)
        url = f"{self.base_url}{path}"
        started = time.perf_counter()
        attempts = 0
        error: ApiError | None = None
        status = None
        data = None
        while True:
            attempts += 1
            error, status, data = None, None, None
            try:
                response = self._http.get(url, params=list(norm), timeout=self.timeout_s)
                status = response.status_code
                if status == 200:
                    try:
                        data = response.json()
                    except ValueError:
                        error = ApiError(ErrorKind.BAD_PAYLOAD, "Response is not JSON", status)
                else:
                    error = _error_for_status(status, _detail(response))
            except httpx.TimeoutException:
                error = ApiError(ErrorKind.TIMEOUT, f"No answer within {self.timeout_s:g} s")
            except httpx.TransportError as exc:
                error = ApiError(ErrorKind.UNAVAILABLE, f"{type(exc).__name__}: cannot reach {self.base_url}")
            retryable = error is not None and (
                error.kind in (ErrorKind.TIMEOUT, ErrorKind.UNAVAILABLE) or status in RETRY_STATUS)
            if not retryable or attempts > self.retries:
                break
            self._sleep(self.backoff_s * attempts)
        return ApiResponse(path=path, params=norm, status=status, data=data,
                           latency_ms=round((time.perf_counter() - started) * 1000, 1),
                           fetched_at=utc_now_iso(), attempts=attempts, error=error)

    # ------------------------------------------------------------------ typed helpers
    @staticmethod
    def parse(response: ApiResponse, model: Any) -> tuple[Any, ApiResponse]:
        """Validate ``response.data`` against a model or ``list[Model]``; schema drift -> BAD_PAYLOAD."""
        if not response.ok:
            return None, response
        try:
            if isinstance(model, type) and issubclass(model, BaseModel):
                return model.model_validate(response.data), response
            return TypeAdapter(model).validate_python(response.data), response
        except ValidationError as exc:
            first = exc.errors()[0] if exc.errors() else {}
            where = ".".join(str(x) for x in first.get("loc", []))
            bad = ApiError(ErrorKind.BAD_PAYLOAD, f"Unexpected schema at '{where}': {first.get('msg', exc)}",
                           response.status)
            return None, ApiResponse(**{**response.__dict__, "error": bad})

    def get_all_pages(self, path: str, params: dict[str, Any] | None, item_model: Any, *,
                      max_items: int = 5000, page_size: int = PAGE_LIMIT_MAX) -> PagedResponse:
        """Follow ``next_offset`` with the same filter until it is null or ``max_items`` is reached."""
        base = dict(params or {})
        base["limit"] = max(1, min(PAGE_LIMIT_MAX, page_size))
        result = PagedResponse(path=path, fetched_at=utc_now_iso())
        offset = 0
        adapter = TypeAdapter(list[item_model])
        while True:
            response = self.get(path, {**base, "offset": offset})
            result.pages += 1
            result.latency_ms += response.latency_ms
            if not response.ok:
                result.error = response.error
                return result
            body = response.data
            if not isinstance(body, dict) or "items" not in body:
                result.error = ApiError(ErrorKind.BAD_PAYLOAD, "Paged response without 'items'", response.status)
                return result
            try:
                items = adapter.validate_python(body.get("items") or [])
            except ValidationError as exc:
                first = exc.errors()[0] if exc.errors() else {}
                where = ".".join(str(x) for x in first.get("loc", []))
                result.error = ApiError(ErrorKind.BAD_PAYLOAD, f"Unexpected item schema at '{where}': "
                                        f"{first.get('msg', exc)}", response.status)
                return result
            result.mode = body.get("mode")
            result.backend = body.get("backend")
            result.items.extend(items)
            next_offset = body.get("next_offset")
            if next_offset is None:
                return result
            if len(result.items) >= max_items:
                result.items = result.items[:max_items]
                result.truncated = True
                return result
            if not isinstance(next_offset, int) or next_offset <= offset:
                result.error = ApiError(ErrorKind.BAD_PAYLOAD, f"next_offset {next_offset!r} does not advance")
                return result
            offset = next_offset
