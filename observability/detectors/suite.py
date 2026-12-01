"""Bộ detector chạy chung một cấu hình (OB, Sprint 6).

Dùng ở hai nơi với cùng tham số (``config/detectors.yaml``):
  - ``observability/detectors/runner.py``: service ``detector-runner`` chạy liên tục trên metric store.
  - ``evaluation/bench/run_sprint6_eval.py``: bench offline trên dữ liệu thật đã replay.

    from observability.detectors.suite import run_suite
    alerts = run_suite(observations, config, history=history_observations)

``history``: observation TRƯỚC cửa sổ cần phát hiện. Detector thống kê dùng để khởi động (warm-up)
và ``historical_bounds`` dùng để ``fit``; cảnh báo chỉ được tính trong ``observations``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from observability.detectors.cross_source import CrossSourceDetector
from observability.detectors.historical_bounds import HistoricalBoundsDetector
from observability.detectors.rules import RuleThresholdDetector
from observability.detectors.zscore_single import ZScoreSingleSourceDetector

ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "config" / "detectors.yaml"


def load_config(path: Path = CONFIG_PATH) -> dict[str, Any]:
    path = Path(path)
    if not path.is_file():
        return {}
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def _enabled(cfg: dict) -> bool:
    return bool(cfg) and cfg.get("enabled", True)


def build_detectors(config: dict[str, Any]):
    """Trả [(tên, detector, cần_fit)] theo cấu hình; mục nào enabled: false thì bỏ."""
    out = []
    z = config.get("zscore_single", {})
    if _enabled(z):
        out.append(("zscore_single", ZScoreSingleSourceDetector(
            window=int(z.get("window", 30)), threshold=float(z.get("threshold", 3.5)),
            min_samples=int(z.get("min_samples", 10)), robust_mad=bool(z.get("robust_mad", True)),
            min_scale=float(z.get("min_scale", 1e-6)), directions=z.get("directions"),
            metrics=z.get("metrics"),
        ), False))
    b = config.get("historical_bounds", {})
    if _enabled(b):
        out.append(("historical_bounds", HistoricalBoundsDetector(
            lower_quantile=float(b.get("lower_quantile", 0.01)), upper_quantile=float(b.get("upper_quantile", 0.99)),
            margin_factor=float(b.get("margin_factor", 0.25)), min_fit_samples=int(b.get("min_fit_samples", 10)),
            kll_k=int(b.get("kll_k", 200)),
        ), True))
    c = config.get("cross_source_c1", {})
    if _enabled(c):
        out.append(("cross_source_c1", CrossSourceDetector(
            level_threshold_bps=float(c.get("level_threshold_bps", 150.0)),
            return_threshold_bps=float(c.get("return_threshold_bps", 40.0)),
            k_mad=float(c.get("k_mad", 8.0)), window=int(c.get("window", 120)),
            min_samples=int(c.get("min_samples", 10)),
            residual_z_threshold=float(c.get("residual_z_threshold", 8.0)),
            bocpd_hazard=float(c.get("bocpd_hazard", 1 / 120)),
            bocpd_change_threshold=float(c.get("bocpd_change_threshold", 0.6)),
            bocpd_max_run_length=int(c.get("bocpd_max_run_length", 240)),
            bocpd_min_samples=int(c.get("bocpd_min_samples", 20)),
            market_return_threshold_bps=float(c.get("market_return_threshold_bps", 80.0)),
            market_dispersion_threshold_bps=float(c.get("market_dispersion_threshold_bps", 20.0)),
            emit_market_events=bool(c.get("emit_market_events", False)),
        ), False))
    r = config.get("rules")
    if r is None or r:
        out.append(("rule_threshold", RuleThresholdDetector(r), False))
    return out


def run_suite(
    observations: list[dict[str, Any]],
    config: dict[str, Any] | None = None,
    *,
    history: list[dict[str, Any]] | None = None,
    diagnostics: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    cfg = load_config() if config is None else config
    history = history or []
    window_start = min((str(o["ts"]) for o in observations), default=None)
    bounds_metrics = set((cfg.get("historical_bounds") or {}).get("metrics") or [])
    alerts: list[dict[str, Any]] = []
    for _name, det, needs_fit in build_detectors(cfg):
        if needs_fit:
            train = [o for o in history if not bounds_metrics or o.get("metric") in bounds_metrics]
            det.fit(train)
            obs = [o for o in observations if not bounds_metrics or o.get("metric") in bounds_metrics]
            found = det.detect(obs)
        else:
            # Detector luồng: chạy qua lịch sử để khởi động, chỉ giữ cảnh báo trong cửa sổ.
            found = [a for a in det.detect(history + observations)
                     if window_start is None or a.ts >= window_start]
        if diagnostics is not None:
            found_diagnostics = getattr(det, "last_diagnostics", None)
            if found_diagnostics:
                diagnostics.extend(found_diagnostics)
        alerts.extend(a.as_dict() for a in found)
    alerts.sort(key=lambda a: (a["detected_at"], a["detector"], a["source"], a["symbol"]))
    return alerts
