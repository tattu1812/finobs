"""Detector C1: đối chứng chéo nhiều sàn (OB, Sprint 6).

Ý tưởng: cùng một tài sản (BTC, ETH...) được giao dịch trên Binance (USDT), Coinbase và Kraken
(USD). Biến động thị trường thật làm MỌI sàn cùng đi; lỗi dữ liệu (sai đơn vị giá, parse sai,
feed lệch) chỉ làm MỘT sàn lệch khỏi phần còn lại. Hai tín hiệu:

1. Lệch MỨC GIÁ: ``level_dev_bps = |p_s / ref - 1| * 1e4``. Chênh USDT/USD và chênh
   giữa sàn (basis) là nền ổn định vài bps, nên so với trung vị lịch sử của chính độ lệch đó:
   cảnh báo khi vượt nền ``max(level_threshold_bps, k_mad * MAD)``. Bắt lỗi kéo dài (giá x1000
   suốt cửa sổ, giá trượt +2 %), không chỉ điểm bắt đầu.
2. Lệch LỢI SUẤT phút: ``ret_dev_bps = r_s - ref_r``. Bắt bước nhảy đột ngột ở một sàn
   khi các sàn khác đứng yên; không báo khi cả thị trường cùng nhảy (kịch bản S021, S100).

Mốc so ``ref``: với >= 3 sàn là TRUNG VỊ CỦA MỌI SÀN (kể cả chính nó). Trung vị miễn nhiễm với
một sàn lệch: sàn x1000 không kéo mốc đi, nên chỉ chính nó vượt ngưỡng. (Trung vị "bỏ một ra"
của 2 sàn còn lại chỉ là trung bình, bị sàn lỗi kéo theo và làm sàn đúng bị cờ oan.)

Quy kết nguồn lỗi:
  - >= 3 sàn: sàn nào tự vượt ngưỡng so với trung vị chung thì bị cờ.
  - đúng 2 sàn: mốc là sàn kia, độ lệch đối xứng; không tách được ai sai chỉ từ một cặp; chọn sàn có lợi suất bất thường hơn so với
    lịch sử của chính nó và ghi ``attribution = "ambiguous_2_sources"`` trong evidence.

Đầu vào: observations chuẩn ``{"ts", "source", "symbol", "metric", "value", "asset"}`` với
metric ``close_price`` (giá đóng cửa phút). ``symbol`` có thể là mã sàn (BTCUSDT, BTC-USD, BTC/USD)
hoặc mã chuẩn; detector tự quy về tài sản gốc (BTC).
"""

from __future__ import annotations

import math
from collections import defaultdict, deque
from statistics import median
from typing import Any

from observability.detectors.base import BaseDetector, DetectorAlert
from observability.detectors.bocpd import BOCPD

QUOTES = ("USDT", "USDC", "USD")


def base_asset(symbol: str) -> str:
    """BTCUSDT / BTC-USD / BTC/USD / BTC-USDT -> BTC."""
    s = (symbol or "").upper().replace("/", "-")
    if "-" in s:
        return s.split("-", 1)[0]
    for quote in QUOTES:
        if s.endswith(quote) and len(s) > len(quote):
            return s[: -len(quote)]
    return s


def _mad(values) -> float:
    vals = list(values)
    if len(vals) < 2:
        return 0.0
    center = median(vals)
    return 1.4826 * median(abs(v - center) for v in vals)


def _severity(excess_ratio: float) -> str:
    if excess_ratio >= 20:
        return "critical"
    if excess_ratio >= 5:
        return "high"
    if excess_ratio >= 2:
        return "medium"
    return "low"


def _clamp(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, float(value)))


class CrossSourceDetector(BaseDetector):
    name = "cross_source_c1"

    def __init__(
        self,
        *,
        level_threshold_bps: float = 150.0,
        return_threshold_bps: float = 40.0,
        k_mad: float = 8.0,
        window: int = 120,
        min_samples: int = 10,
        metric: str = "close_price",
        residual_z_threshold: float = 8.0,
        bocpd_hazard: float = 1 / 120,
        bocpd_change_threshold: float = 0.6,
        bocpd_max_run_length: int = 240,
        bocpd_min_samples: int = 20,
        market_return_threshold_bps: float = 80.0,
        market_dispersion_threshold_bps: float = 20.0,
        emit_market_events: bool = False,
    ) -> None:
        if level_threshold_bps <= 0 or return_threshold_bps <= 0 or residual_z_threshold <= 0:
            raise ValueError("ngưỡng phải > 0")
        if market_return_threshold_bps <= 0 or market_dispersion_threshold_bps <= 0:
            raise ValueError("ngưỡng market event phải > 0")
        self.level_threshold_bps = level_threshold_bps
        self.return_threshold_bps = return_threshold_bps
        self.k_mad = k_mad
        self.window = window
        self.min_samples = min_samples
        self.metric = metric
        self.residual_z_threshold = residual_z_threshold
        self.bocpd_hazard = bocpd_hazard
        self.bocpd_change_threshold = bocpd_change_threshold
        self.bocpd_max_run_length = bocpd_max_run_length
        self.bocpd_min_samples = bocpd_min_samples
        self.market_return_threshold_bps = market_return_threshold_bps
        self.market_dispersion_threshold_bps = market_dispersion_threshold_bps
        self.emit_market_events = emit_market_events
        self.last_diagnostics: list[dict[str, Any]] = []

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _reference(values: dict[str, float], source: str) -> float | None:
        """>= 3 sàn: trung vị chung (bền với 1 sàn lệch). 2 sàn: giá trị của sàn kia."""
        if len(values) >= 3:
            return median(values.values())
        others = [v for s, v in values.items() if s != source]
        return others[0] if others else None

    @staticmethod
    def _returns_comparable(prices: dict, returns: dict) -> bool:
        """So lợi suất khi mọi sàn trong phút đều có lợi suất (>= 3 sàn), hoặc đúng 2 sàn cùng có.
        Tránh trường hợp 3 sàn nhưng chỉ 2 có lợi suất: mốc thành sàn kia, lệch đối xứng."""
        return len(returns) >= 3 or (len(prices) == 2 and len(returns) == 2)

    def _threshold(self, hist: deque, floor: float) -> float:
        return max(floor, self.k_mad * _mad(hist)) if len(hist) >= self.min_samples else math.inf

    def _robust_z(self, hist: deque, value: float) -> float:
        if len(hist) < self.min_samples:
            return 0.0
        center = median(hist)
        scale = max(_mad(hist), 1e-9)
        return (value - center) / scale

    def _source_trust(self, robust_z: float, change_probability: float) -> float:
        agreement = 1.0 / (1.0 + abs(robust_z) / self.residual_z_threshold)
        stability = 1.0 - _clamp(change_probability)
        return round(_clamp(0.7 * agreement + 0.3 * stability), 6)

    def _diagnose_bucket(
        self,
        asset: str,
        ts: str,
        prices: dict[str, float],
        returns: dict[str, float],
        ret_hist: dict[tuple[str, str], deque],
        bocpd: dict[tuple[str, str], BOCPD],
        rows: dict[str, tuple[float, str, str]],
    ) -> dict[str, Any]:
        if len(returns) < 2:
            return {
                "detector": self.name,
                "asset_std": asset,
                "ts": ts,
                "classification": "insufficient_data",
                "confidence": 0.0,
                "active_sources": sorted(prices),
                "sources": {},
            }

        market_return = median(returns.values())
        source_details: dict[str, dict[str, Any]] = {}
        for source, value in returns.items():
            key = (asset, source)
            residual = value - market_return
            state = bocpd.setdefault(
                key,
                BOCPD(
                    hazard=self.bocpd_hazard,
                    max_run_length=self.bocpd_max_run_length,
                    min_samples=self.bocpd_min_samples,
                    change_threshold=self.bocpd_change_threshold,
                ),
            ).update(residual)
            robust_z = self._robust_z(ret_hist[key], residual)
            source_details[source] = {
                "residual_bps": round(residual, 4),
                "robust_z": round(robust_z, 4),
                "change_probability": state["change_probability"],
                "changed": state["changed"],
                "trust_score": self._source_trust(robust_z, float(state["change_probability"])),
            }

        dispersion = median(abs(v - market_return) for v in returns.values())
        candidates = [
            source for source, detail in source_details.items()
            if abs(detail["robust_z"]) >= self.residual_z_threshold
            or (
                detail["changed"]
                and abs(float(detail["residual_bps"])) >= self.return_threshold_bps
            )
        ]
        if candidates:
            attribution = max(
                candidates,
                key=lambda source: max(
                    abs(source_details[source]["robust_z"]),
                    float(source_details[source]["change_probability"]) * self.residual_z_threshold,
                ),
            )
            classification = "data_incident" if len(prices) >= 3 else "ambiguous"
            signal = max(
                abs(source_details[attribution]["robust_z"]) / self.residual_z_threshold,
                float(source_details[attribution]["change_probability"]),
            )
            confidence = _clamp(0.55 * min(signal, 1.0) + 0.45 * min(len(prices) / 3.0, 1.0))
        elif (
            abs(market_return) >= self.market_return_threshold_bps
            and dispersion <= self.market_dispersion_threshold_bps
        ):
            attribution = "market"
            classification = "market_event"
            confidence = _clamp(
                0.5 * min(abs(market_return) / self.market_return_threshold_bps, 1.0)
                + 0.3 * (1.0 - min(dispersion / self.market_dispersion_threshold_bps, 1.0))
                + 0.2 * min(len(prices) / 3.0, 1.0)
            )
        else:
            attribution = None
            classification = "normal"
            confidence = 0.0

        return {
            "detector": self.name,
            "asset_std": asset,
            "ts": ts,
            "classification": classification,
            "attribution": attribution,
            "confidence": round(confidence, 6),
            "market_return_bps": round(market_return, 4),
            "dispersion_bps": round(dispersion, 4),
            "active_sources": sorted(prices),
            "sources": source_details,
            "symbols": {source: rows[source][1] for source in rows},
        }

    # ------------------------------------------------------------------ main
    def detect(self, observations: list[dict[str, Any]]) -> list[DetectorAlert]:
        # (asset, ts) -> source -> (price, symbol_native, asset_name)
        buckets: dict[tuple[str, str], dict[str, tuple[float, str, str]]] = defaultdict(dict)
        for obs in observations:
            if obs.get("metric") != self.metric:
                continue
            try:
                val = float(obs.get("value"))
            except (TypeError, ValueError):
                continue
            if not math.isfinite(val) or val <= 0:
                continue
            source = str(obs.get("source", "unknown"))
            symbol = str(obs.get("symbol", ""))
            asset_name = str(obs.get("asset") or f"finobs:raw.{source}.trade")
            buckets[(base_asset(symbol), str(obs["ts"]))][source] = (val, symbol, asset_name)

        level_hist: dict[tuple[str, str], deque] = defaultdict(lambda: deque(maxlen=self.window))
        ret_hist: dict[tuple[str, str], deque] = defaultdict(lambda: deque(maxlen=self.window))
        own_ret_hist: dict[tuple[str, str], deque] = defaultdict(lambda: deque(maxlen=self.window))
        last_price: dict[tuple[str, str], float] = {}
        bocpd: dict[tuple[str, str], BOCPD] = {}
        alerts: list[DetectorAlert] = []
        self.last_diagnostics = []

        for (asset, ts) in sorted(buckets, key=lambda k: (k[1], k[0])):
            row = buckets[(asset, ts)]
            prices = {s: v[0] for s, v in row.items()}
            returns: dict[str, float] = {}
            for s, p in prices.items():
                prev = last_price.get((asset, s))
                if prev:
                    returns[s] = (p / prev - 1.0) * 1e4
            if len(prices) < 2:
                for s, p in prices.items():
                    last_price[(asset, s)] = p
                continue

            diagnostic = self._diagnose_bucket(asset, ts, prices, returns, ret_hist, bocpd, row)
            self.last_diagnostics.append(diagnostic)

            findings: dict[str, dict] = {}
            for s, p in prices.items():
                ref = self._reference(prices, s)
                level_dev = abs(p / ref - 1.0) * 1e4
                key = (asset, s)
                base = median(level_hist[key]) if level_hist[key] else 0.0
                thr = self._threshold(level_hist[key], self.level_threshold_bps)
                excess = level_dev - base
                if excess > thr:
                    findings.setdefault(s, {})["level"] = {
                        "level_dev_bps": round(level_dev, 2), "baseline_bps": round(base, 2),
                        "threshold_bps": round(thr, 2), "reference_price": ref, "price": p,
                        "excess_ratio": excess / thr,
                    }
                if s in returns and self._returns_comparable(prices, returns):
                    ref_r = self._reference(returns, s)
                    dev = returns[s] - ref_r
                    rthr = self._threshold(ret_hist[key], self.return_threshold_bps)
                    if abs(dev) > rthr:
                        findings.setdefault(s, {})["return"] = {
                            "return_bps": round(returns[s], 2), "others_median_return_bps": round(ref_r, 2),
                            "deviation_bps": round(dev, 2), "threshold_bps": round(rthr, 2),
                            "excess_ratio": abs(dev) / rthr,
                        }

            flagged = self._attribute(findings, prices, returns, own_ret_hist, asset)
            for s, info in flagged.items():
                price, symbol, asset_name = row[s]
                excess = max(sig.get("excess_ratio", 0.0) for k, sig in info.items() if isinstance(sig, dict))
                detail = diagnostic.get("sources", {}).get(s, {})
                evidence = {
                    "asset_std": asset,
                    "sources_compared": sorted(prices),
                    # Phân loại của CẢNH BÁO theo cách quy kết: chỉ 2 sàn thì không biết bên nào sai.
                    # diagnostic_classification là kết luận BOCPD/residual của cùng phút (có thể khác,
                    # vd. lệch mức giá kéo dài nhưng lợi suất phút bình thường).
                    "classification": ("ambiguous" if info.get("attribution") == "ambiguous_2_sources"
                                       else "data_incident"),
                    "diagnostic_classification": diagnostic.get("classification"),
                    "confidence": diagnostic.get("confidence", 0.0),
                    "source_trust_score": detail.get("trust_score"),
                    "residual_bps": detail.get("residual_bps"),
                    "robust_z": detail.get("robust_z"),
                    "change_probability": detail.get("change_probability"),
                    **info,
                }
                alerts.append(DetectorAlert(
                    detector=self.name, source=s, symbol=symbol, ts=ts, detected_at=ts,
                    asset=asset_name, score=round(min(excess, 999.0), 4), severity=_severity(excess),
                    metric=self.metric,
                    evidence=evidence,
                ))

            if self.emit_market_events and diagnostic.get("classification") == "market_event":
                _, symbol, asset_name = next(iter(row.values()))
                confidence = float(diagnostic["confidence"])
                alerts.append(DetectorAlert(
                    detector=self.name,
                    source="market",
                    symbol=asset,
                    ts=ts,
                    detected_at=ts,
                    asset=asset_name,
                    score=round(confidence, 4),
                    severity="low",
                    metric=self.metric,
                    evidence=diagnostic,
                ))

            # Cập nhật lịch sử: bỏ điểm bị cờ để lỗi không trở thành "nền" mới.
            for s, p in prices.items():
                key = (asset, s)
                if s not in flagged:
                    ref = self._reference(prices, s)
                    level_hist[key].append(abs(p / ref - 1.0) * 1e4)
                    if s in returns and self._returns_comparable(prices, returns):
                        ret_hist[key].append(returns[s] - self._reference(returns, s))
                    if s in returns:
                        own_ret_hist[key].append(returns[s])
                    last_price[key] = p
                elif "level" not in flagged[s]:
                    last_price[key] = p  # bước nhảy lợi suất: giá mới vẫn là mốc so cho phút sau
        return alerts

    def _attribute(self, findings, prices, returns, own_ret_hist, asset) -> dict[str, dict]:
        if not findings:
            return {}
        if len(prices) >= 3:
            return {s: {**info, "attribution": "cross_sectional_median"} for s, info in findings.items()}
        # Đúng 2 sàn: độ lệch đối xứng, cả hai đều "bị cờ". Chọn sàn có lợi suất lạ hơn với chính nó.
        def own_z(s):
            hist = own_ret_hist[(asset, s)]
            if s not in returns or len(hist) < self.min_samples:
                return 0.0
            scale = _mad(hist) or 1e-9
            return abs(returns[s] - median(hist)) / scale
        worst = max(prices, key=own_z)
        merged = findings.get(worst) or next(iter(findings.values()))
        return {worst: {**merged, "attribution": "ambiguous_2_sources"}}
