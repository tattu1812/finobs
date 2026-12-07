"""Local linear conditional-independence statistic with a failure-context variable."""
from math import atanh, sqrt
from statistics import fmean, median


def residuals(values, control):
    mean = fmean(values)
    centered = [v - mean for v in values]
    norm = sum(v*v for v in control)
    slope = sum(v*c for v, c in zip(centered, control)) / norm if norm else 0
    return [v - slope*c for v, c in zip(centered, control)]


def score(points, pivot, neighbors):
    # Align by timestamp. A missing peer measurement is never imputed as zero.
    rows = []
    for ts, value in points.items():
        peers = [series[ts] for series in neighbors if ts in series]
        if peers or not neighbors:
            rows.append((value, int(ts >= pivot), median(peers) if peers else 0))
    if len(rows) < 6 or len({r[1] for r in rows}) != 2:
        return None
    values, context, controls = zip(*rows)
    mean = fmean(controls)
    controls = [v - mean for v in controls]
    def association(control):
        x, y = residuals(values, control), residuals(context, control)
        norm = sqrt(sum(a*a for a in x) * sum(b*b for b in y))
        if norm < 1e-12:
            return 0.0
        r = min(1-1e-12, abs(sum(a*b for a, b in zip(x, y)) / norm))
        return atanh(r) * sqrt(len(rows) - (4 if any(control) else 3))

    # Local discovery first screens marginal dependence, then tests the peer control.
    return min(association([0.0] * len(rows)), association(controls))
