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
    ) -> None:
        if level_threshold_bps <= 0 or return_threshold_bps <= 0:
            raise ValueError("ngưỡng phải > 0")
        self.level_threshold_bps = level_threshold_bps
        self.return_threshold_bps = return_threshold_bps
        self.k_mad = k_mad
        self.window = window
        self.min_samples = min_samples
        self.metric = metric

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
        alerts: list[DetectorAlert] = []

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
                alerts.append(DetectorAlert(
                    detector=self.name, source=s, symbol=symbol, ts=ts, detected_at=ts,
                    asset=asset_name, score=round(min(excess, 999.0), 4), severity=_severity(excess),
                    metric=self.metric,
                    evidence={"asset_std": asset, "sources_compared": sorted(prices), **info},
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
