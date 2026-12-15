"""Timestamp parsing and display. API timestamps are UTC; conversion happens only for display."""
from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

TZ_LABELS = {"UTC": "UTC", "Asia/Ho_Chi_Minh": "ICT (UTC+7)"}


def parse_ts(value: str | datetime | None) -> datetime | None:
    """Parse ISO-8601 (``Z``, offsets, Trino's `` UTC`` suffix). Naive values are treated as UTC."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if text.endswith(" UTC"):
            text = text[:-4]
        text = text.replace(" ", "T", 1).replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def zone(tz_name: str) -> ZoneInfo:
    try:
        return ZoneInfo(tz_name)
    except Exception:  # noqa: BLE001 — missing tzdata: fall back to UTC rather than crash the page
        return ZoneInfo("UTC")


def to_tz(value: str | datetime | None, tz_name: str) -> datetime | None:
    dt = parse_ts(value)
    return None if dt is None else dt.astimezone(zone(tz_name))


def fmt_ts(value: str | datetime | None, tz_name: str = "UTC", *, seconds: bool = True) -> str:
    """``2026-12-13 22:18:00 ICT`` style; ``—`` when missing or unparseable."""
    dt = to_tz(value, tz_name)
    if dt is None:
        return "—"
    suffix = "UTC" if tz_name == "UTC" else "ICT"
    return dt.strftime("%Y-%m-%d %H:%M:%S" if seconds else "%Y-%m-%d %H:%M") + f" {suffix}"


def age_seconds(value: str | datetime | None, now: datetime | None = None) -> float | None:
    dt = parse_ts(value)
    if dt is None:
        return None
    return ((now or datetime.now(timezone.utc)) - dt).total_seconds()


def humanize_seconds(seconds: float | None) -> str:
    if seconds is None:
        return "—"
    if abs(seconds) < 90:
        return f"{seconds:.0f} giây"
    if abs(seconds) < 90 * 60:
        divisor, unit = 60, "phút"
    elif abs(seconds) < 48 * 3600:
        divisor, unit = 3600, "giờ"
    else:
        divisor, unit = 86400, "ngày"
    return f"{seconds / divisor:.1f} {unit}".replace(".", ",")


def newest(values) -> str | None:
    """Newest timestamp string among ``values`` (ignores unparseable ones)."""
    best, best_dt = None, None
    for value in values:
        dt = parse_ts(value)
        if dt is not None and (best_dt is None or dt > best_dt):
            best, best_dt = value, dt
    return best if isinstance(best, str) or best is None else best.isoformat()
