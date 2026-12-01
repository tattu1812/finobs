"""Bayesian Online Change Point Detection for one numeric residual stream."""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass
class _Stats:
    """Sufficient statistics for one run-length hypothesis."""

    n: int = 0
    mean: float = 0.0
    m2: float = 0.0

    def add(self, value: float) -> _Stats:
        n = self.n + 1
        delta = value - self.mean
        mean = self.mean + delta / n
        m2 = self.m2 + delta * (value - mean)
        return _Stats(n, mean, m2)

    @property
    def variance(self) -> float:
        return self.m2 / (self.n - 1) if self.n > 1 else 0.0


class BOCPD:
    """Bayesian online change-point detector for one numeric series.

    ``hazard`` is the prior probability that a new regime starts at each
    observation.  The detector exposes the posterior probability of a change
    at the current observation and the most likely run length.
    """

    def __init__(
        self,
        hazard: float = 1 / 120,
        max_run_length: int = 240,
        min_samples: int = 20,
        change_threshold: float = 0.6,
        prior_scale: float = 10.0,
        min_scale: float = 1.0,
    ) -> None:
        if not 0.0 < hazard < 1.0:
            raise ValueError("hazard phải nằm trong (0, 1)")
        if max_run_length < 2:
            raise ValueError("max_run_length phải >= 2")
        if min_samples < 1:
            raise ValueError("min_samples phải >= 1")
        if not 0.0 < change_threshold < 1.0:
            raise ValueError("change_threshold phải nằm trong (0, 1)")
        if prior_scale <= 0 or min_scale <= 0:
            raise ValueError("prior_scale và min_scale phải > 0")

        self.hazard = float(hazard)
        self.max_run_length = int(max_run_length)
        self.min_samples = int(min_samples)
        self.change_threshold = float(change_threshold)
        self.prior_scale = float(prior_scale)
        self.min_scale = float(min_scale)
        self.reset()

    def reset(self) -> None:
        self._run_probs = [1.0]
        self._stats = [_Stats()]
        self.count = 0
        self.last_result = {
            "change_probability": 0.0,
            "run_length": 0,
            "changed": False,
        }

    def _log_predictive(self, value: float, stats: _Stats) -> float:
        if stats.n == 0:
            variance = self.prior_scale * self.prior_scale
            center = 0.0
        else:
            variance = max(stats.variance, self.min_scale * self.min_scale)
            center = stats.mean
        return -0.5 * (math.log(2.0 * math.pi * variance) + (value - center) ** 2 / variance)

    @staticmethod
    def _normalise(log_values: list[float]) -> list[float]:
        if not log_values:
            return []
        peak = max(log_values)
        weights = [math.exp(v - peak) for v in log_values]
        total = sum(weights)
        if not math.isfinite(total) or total <= 0:
            return [1.0 / len(weights)] * len(weights)
        return [weight / total for weight in weights]

    def update(self, value: float) -> dict[str, float | int | bool]:
        """Consume one observation and return the current posterior summary."""
        value = float(value)
        if not math.isfinite(value):
            raise ValueError("BOCPD chỉ nhận giá trị hữu hạn")

        log_predictive = [self._log_predictive(value, stats) for stats in self._stats]
        # A change-point branch starts from the prior predictive distribution;
        # it must not reuse the statistics of the previous run.  Reusing them
        # would make the posterior stay equal to the hazard even for a large
        # regime shift.
        log_change = math.log(self.hazard) + self._log_predictive(value, _Stats())
        log_growth = [
            math.log(max(p, 1e-300)) + math.log1p(-self.hazard) + pred
            for p, pred in zip(self._run_probs, log_predictive)
        ]
        probs = self._normalise([log_change, *log_growth[: self.max_run_length]])

        new_stats = [_Stats().add(value)]
        new_stats.extend(stats.add(value) for stats in self._stats[: self.max_run_length])

        self._run_probs = probs
        self._stats = new_stats[: len(probs)]
        self.count += 1

        change_probability = probs[0]
        run_length = max(range(len(probs)), key=probs.__getitem__)
        result = {
            "change_probability": round(change_probability, 6),
            "run_length": int(run_length),
            "changed": bool(self.count >= self.min_samples and change_probability >= self.change_threshold),
        }
        self.last_result = result
        return result


__all__ = ["BOCPD"]
