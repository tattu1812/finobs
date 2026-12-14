"""Shared page-level loaders (each API call is cached per mode + params by the provider's fetcher)."""
from __future__ import annotations

from dataclasses import dataclass, field

from streamlit_app.services.data_provider import Result

DETAIL_LIMIT = 30  # detail calls for the incident table; the live lookback normally holds a handful


@dataclass
class IncidentBundle:
    listing: Result
    details: dict = field(default_factory=dict)
    detail_errors: dict = field(default_factory=dict)
    skipped: int = 0


def load_incidents(provider, k: int = 5) -> IncidentBundle:
    listing = provider.incidents()
    bundle = IncidentBundle(listing=listing)
    if not listing.ok or not listing.data:
        return bundle
    ordered = sorted(listing.data, key=lambda s: s.detected_at, reverse=True)
    for summary in ordered[:DETAIL_LIMIT]:
        detail = provider.incident(summary.id, k)
        if detail.ok and detail.data is not None:
            bundle.details[summary.id] = detail.data
        else:
            bundle.detail_errors[summary.id] = detail
    bundle.skipped = max(0, len(ordered) - DETAIL_LIMIT)
    return bundle


def static_lineage_edges() -> list[tuple[str, str]]:
    """Dataset lineage from ``observability.rca.live_rca.STATIC_JOBS`` (the real job/dataset names)."""
    from observability.rca.live_rca import static_lineage_edges as edges

    return sorted(edges())
