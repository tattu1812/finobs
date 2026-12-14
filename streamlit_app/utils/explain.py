"""Deterministic, template-based incident explanation (no LLM).

Every sentence is filled only from fields present in the API answer; missing fields are skipped, not
guessed. Output is labelled TEMPLATE in the UI and kept apart from algorithm output and raw evidence.
"""
from __future__ import annotations

from typing import Any

from streamlit_app.utils.transform import detector_config, node_label, parse_candidate_evidence

METHOD_TEXT = {"heuristic": "lineage heuristic", "baro": "BARO (change-point on metric series)",
               "rcd": "RCD (peer comparison)"}


def detector_info(detector: str) -> str:
    cfg = detector_config()
    if detector == "rule_threshold":
        rules = ", ".join(f"{r['metric']} {r['op']} {r['threshold']}" for r in cfg.get("rules", []))
        return f"Fixed rules from config/detectors.yaml: {rules}."
    if detector == "zscore_single":
        z = cfg.get("zscore_single", {})
        return (f"Robust z-score on {', '.join(z.get('metrics', []))} (window {z.get('window')}, threshold "
                f"{z.get('threshold')}, MAD={z.get('robust_mad')}).")
    if detector == "historical_bounds":
        h = cfg.get("historical_bounds", {})
        return (f"Quantile bounds [{h.get('lower_quantile')}, {h.get('upper_quantile')}] fitted on history of "
                f"{', '.join(h.get('metrics', []))} (known limit ALG-01: history includes already-alerted points).")
    if detector == "cross_source_c1":
        c = cfg.get("cross_source_c1", {})
        return (f"C1 cross-source check: level deviation > {c.get('level_threshold_bps')} bps or return deviation > "
                f"{c.get('return_threshold_bps')} bps vs other exchanges, BOCPD change detection, market-event "
                "filter; emits source_trust_score.")
    return "No configuration found for this detector name."


def _fmt(value: Any) -> str:
    if isinstance(value, float):
        return f"{value:,.4g}"
    return str(value)


def explain(incident: Any, edges: list[tuple[str, str]] | None = None) -> list[str]:
    """Return explanation sentences for an ``Incident`` (pydantic model)."""
    lines: list[str] = []
    ev = incident.alert_evidence or {}
    first = ev.get("first_alert") if isinstance(ev.get("first_alert"), dict) else None
    detectors = [d for d in (incident.detector or "").split(",") if d]
    start = f"The incident starts at {incident.detected_at}"
    if first:
        what = first.get("metric")
        where = " / ".join(str(x) for x in (first.get("source"), first.get("symbol")) if x)
        obs = first.get("observed")
        base = first.get("baseline")
        detail = f" (observed {_fmt(obs)}" + (f", baseline {_fmt(base)}" if base is not None else "") + ")" \
            if obs is not None else ""
        lines.append(f"{start}: detector **{first.get('detector')}** flagged **{what}** on {where}{detail}.")
    else:
        lines.append(f"{start}, flagged by {', '.join(detectors) or 'an unnamed detector'}.")
    detail_ev = ev.get("evidence") if first else ev
    if isinstance(detail_ev, dict) and detail_ev.get("rule"):
        lines.append(f"Rule evidence: `{detail_ev['rule']}` with value {_fmt(detail_ev.get('value'))}.")
    if isinstance(detail_ev, dict) and detail_ev.get("classification"):
        trust = detail_ev.get("source_trust_score")
        lines.append(f"C1 classified the deviation as **{detail_ev['classification']}**"
                     + (f"; source trust score {_fmt(trust)}" if trust is not None else "") + ".")
    if ev.get("alert_count"):
        lines.append(f"{ev['alert_count']} alerts were grouped into this incident "
                     f"({', '.join(ev.get('grouping_reasons', [])[:4]) or 'no grouping reason given'}).")
    if not incident.candidates:
        lines.append("The RCA returned no candidate, so no root cause can be proposed from the API data.")
        return lines
    top = incident.candidates[0]
    ties = [c for c in incident.candidates if c.rank == top.rank and c is not top]
    ranks = parse_candidate_evidence(top.evidence)
    agree = ", ".join(f"{METHOD_TEXT.get(m, m)} #{r}" for m, r in sorted(ranks.items(), key=lambda x: x[1]))
    lines.append(f"The hybrid ranking puts **{node_label(top.candidate_node)}** first (score {top.score:.4f}"
                 + (f"; {agree}" if agree else "") + ").")
    if ties:
        lines.append("It is tied with " + ", ".join(node_label(c.candidate_node) for c in ties)
                     + ": the evidence does not separate them.")
    elif len(incident.candidates) > 1:
        second = incident.candidates[1]
        lines.append(f"Next candidate: {node_label(second.candidate_node)} (rank {second.rank}, score "
                     f"{second.score:.4f}).")
    if edges:
        children: dict[str, set[str]] = {}
        for a, b in edges:
            children.setdefault(a, set()).add(b)
        seen, stack = set(), [top.candidate_node]
        while stack:
            for nxt in children.get(stack.pop(), ()):
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        if seen:
            lines.append("In the static lineage, data from this node flows into "
                         + ", ".join(node_label(n) for n in sorted(seen)) + "; those layers may show the impact.")
    lines.append("Scores order candidates by the available evidence; they are not probabilities. Confirm with the "
                 "Data Quality metrics of that source around the start time.")
    return lines
