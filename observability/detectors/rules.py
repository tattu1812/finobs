"""Detector luật ngưỡng cho tín hiệu cấu trúc (OB, Sprint 6).

Một số lỗi không cần thống kê: bản ghi vi phạm contract, trade ID bị trùng / hở / đảo thứ tự,
feed im lặng quá lâu. Detector này áp luật ``metric op threshold`` cố định (đọc từ
``config/detectors.yaml``, mục ``rules``) lên chính các metric collector đã tính. Nó không biết
gì về kịch bản tiêm lỗi: chỉ nhìn metric, như cảnh báo Prometheus ``ContractViolations``.

Thay cho ``stub_structural_check`` của runner Sprint 5 (stub đó đọc ``fault_type`` của kịch bản,
tức nhìn trộm ground truth; xem docs/sprint6/summary.md).
"""

from __future__ import annotations

import math
import operator
from typing import Any

from observability.detectors.base import BaseDetector, DetectorAlert

OPS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le}

DEFAULT_RULES = [
    {"metric": "contract_violation_count_1m", "op": ">", "threshold": 0, "severity": "high"},
    {"metric": "trade_id_duplicate_count_1m", "op": ">", "threshold": 0, "severity": "medium"},
    {"metric": "trade_id_out_of_order_count_1m", "op": ">", "threshold": 0, "severity": "medium"},
    {"metric": "trade_id_gap_missing_1m", "op": ">", "threshold": 50, "severity": "medium"},
    {"metric": "last_live_trade_age_seconds", "op": ">", "threshold": 180, "severity": "high"},
]


class RuleThresholdDetector(BaseDetector):
    name = "rule_threshold"

    def __init__(self, rules: list[dict[str, Any]] | None = None) -> None:
        self.rules = []
        for rule in rules if rules is not None else DEFAULT_RULES:
            op = rule.get("op", ">")
            if op not in OPS:
                raise ValueError(f"Toán tử không hỗ trợ: {op}")
            self.rules.append({
                "metric": rule["metric"], "op": op, "threshold": float(rule["threshold"]),
                "severity": rule.get("severity", "medium"),
                "symbols": set(rule.get("symbols") or []),  # rỗng = mọi mã
            })

    def detect(self, observations: list[dict[str, Any]]) -> list[DetectorAlert]:
        by_metric: dict[str, list[dict]] = {}
        for rule in self.rules:
            by_metric.setdefault(rule["metric"], []).append(rule)
        alerts: list[DetectorAlert] = []
        for obs in sorted(observations, key=lambda o: str(o.get("ts", ""))):
            rules = by_metric.get(str(obs.get("metric")))
            if not rules:
                continue
            try:
                val = float(obs.get("value"))
            except (TypeError, ValueError):
                continue
            if not math.isfinite(val):
                continue
            symbol = str(obs.get("symbol", ""))
            for rule in rules:
                if rule["symbols"] and symbol not in rule["symbols"]:
                    continue
                if OPS[rule["op"]](val, rule["threshold"]):
                    source = str(obs.get("source", "unknown"))
                    alerts.append(DetectorAlert(
                        detector=self.name, source=source, symbol=symbol, ts=str(obs["ts"]),
                        detected_at=str(obs["ts"]),
                        asset=str(obs.get("asset") or f"finobs:raw.{source}.trade"),
                        score=round(val, 4), severity=rule["severity"], metric=rule["metric"],
                        evidence={"value": val, "rule": f"{rule['metric']} {rule['op']} {rule['threshold']:g}"},
                    ))
        return alerts
