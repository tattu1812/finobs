"""Dashboard settings read from environment variables (no secrets, no DSN).

Every value has a safe default so the app starts offline in snapshot mode.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
APP_NAME = "FinObs"
APP_SUBTITLE = "Financial Data Observability Platform"

MODES = ("snapshot", "live", "historical")
TIMEZONES = ("UTC", "Asia/Ho_Chi_Minh")
DEFAULT_LIVE_URL = "http://127.0.0.1:18090"


def _int(name: str, default: int, lo: int, hi: int) -> int:
    try:
        value = int(os.getenv(name, default))
    except ValueError:
        value = default
    return max(lo, min(hi, value))


def _float(name: str, default: float, lo: float, hi: float) -> float:
    try:
        value = float(os.getenv(name, default))
    except ValueError:
        value = default
    return max(lo, min(hi, value))


@dataclass(frozen=True)
class Settings:
    mode: str = "snapshot"
    live_url: str = DEFAULT_LIVE_URL
    timeout_s: float = 8.0
    retries: int = 1
    cache_ttl_s: int = 15
    stale_after_s: int = 900
    timezone: str = "UTC"
    evidence_dir: Path = field(default_factory=lambda: REPO_ROOT / "docs/integration/evidence/20261213")
    max_rows: int = 5000

    @classmethod
    def from_env(cls) -> "Settings":
        mode = os.getenv("FINOBS_DASHBOARD_MODE", "snapshot").strip().lower()
        tz = os.getenv("FINOBS_DASHBOARD_TZ", "UTC").strip()
        evidence = os.getenv("FINOBS_EVIDENCE_DIR")
        return cls(
            mode=mode if mode in MODES else "snapshot",
            live_url=(os.getenv("FINOBS_API_URL") or DEFAULT_LIVE_URL).rstrip("/"),
            timeout_s=_float("FINOBS_HTTP_TIMEOUT_S", 8.0, 1.0, 60.0),
            retries=_int("FINOBS_HTTP_RETRIES", 1, 0, 3),
            # The live API caches incidents for 15 s: refreshing faster only repeats the same answer.
            cache_ttl_s=_int("FINOBS_CACHE_TTL_S", 15, 15, 600),
            stale_after_s=_int("FINOBS_STALE_AFTER_S", 900, 60, 86400),
            timezone=tz if tz in TIMEZONES else "UTC",
            evidence_dir=(REPO_ROOT / evidence) if evidence else REPO_ROOT / "docs/integration/evidence/20261213",
            max_rows=_int("FINOBS_MAX_ROWS", 5000, 100, 20000),
        )


def redact_url(url: str) -> str:
    """Hide credentials in a URL (``scheme://user:pass@host`` -> ``scheme://***@host``)."""
    if "@" not in url or "://" not in url:
        return url
    scheme, rest = url.split("://", 1)
    return f"{scheme}://***@{rest.split('@', 1)[1]}"
