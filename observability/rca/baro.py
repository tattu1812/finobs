"""BARO-inspired location change at the first alert, using a robust baseline."""
from statistics import median


def score(points, pivot):
    before = [v for ts, v in points.items() if ts < pivot]
    after = [v for ts, v in points.items() if ts >= pivot]
    if len(before) < 3 or not after:
        return None
    center = median(before)
    mad = median(abs(v - center) for v in before)
    scale = max(1.4826 * mad, abs(center) * 1e-6, 1e-6)
    # A brief impulse and a sustained shift both matter inside the alert window.
    return max(abs(v - center) for v in after) / scale

