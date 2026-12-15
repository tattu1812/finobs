"""Shared page-level loaders (each API call is cached per mode + params by the provider's fetcher)."""
from __future__ import annotations

from dataclasses import dataclass, field

import pandas as pd
import streamlit as st

from streamlit_app.services.data_provider import Result
from streamlit_app.utils.transform import parse_candidate_evidence
from streamlit_app.utils.vi import COLUMNS, label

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


# Keys are used for row selection and column configuration. Translate only the copy
# sent to Streamlit, leaving numeric/datetime columns, nulls and exported CSV intact.
_CATEGORIES = frozenset({
    "source", "first_source", "severity", "first_severity", "metric", "first_metric", "detector",
    "status", "unit", "pillar", "series", "mode", "state", "result", "phase", "fault_type",
    "slo", "schedule", "unmatched_class", "field", "verdict", "layer",
})
_DETECTOR_LISTS = {"detectors", "actual_detectors", "expected_detectors"}


def _display_value(value):
    if not isinstance(value, str):
        return value
    return label(value)


def _detector_list(value):
    if not isinstance(value, str):
        return value
    return ", ".join(label(v.strip()) for v in value.replace("|", ",").split(","))


def _rank_evidence(value):
    if not isinstance(value, str):
        return value
    parts = value.split("; ")
    ranks = parse_candidate_evidence(parts)
    if ranks and len(parts) == len(ranks):
        return " · ".join(f"{label(name)} hạng {rank}" for name, rank in ranks.items())
    # Preserve dataset names and original provenance when translating heuristic notes.
    return (value.replace("alert sớm nhất", "cảnh báo sớm nhất")
            .replace("alert phía sau", "cảnh báo phía sau")
            .replace("alert nào phía sau", "cảnh báo nào phía sau")
            .replace("dataset con", "bảng con"))


def dataframe(frame: pd.DataFrame, *, column_config=None, **kwargs):
    """Render translated headers without changing the DataFrame's column identifiers."""
    display = frame.copy(deep=False)
    config = dict(column_config or {})
    for key in frame:
        title = COLUMNS.get(key, label(key))
        if key not in config:
            config[key] = title
        elif isinstance(config[key], dict):
            col = config[key]
            config[key] = {**col, "label": label(col["label"]) if col.get("label") else title}
        if key in _DETECTOR_LISTS:
            display[key] = frame[key].map(_detector_list, na_action="ignore")
        elif key == "evidence" and "candidate" in frame:
            display[key] = frame[key].map(_rank_evidence, na_action="ignore")
        elif key == "status" and "observed_at" in frame:
            display[key] = frame[key].map(lambda v: "Đã đo" if v == "ok" else label(v), na_action="ignore")
        elif key in _CATEGORIES or (key == "value" and "field" in frame):
            display[key] = frame[key].map(_display_value, na_action="ignore")
    return st.dataframe(display, column_config=config, **kwargs)
