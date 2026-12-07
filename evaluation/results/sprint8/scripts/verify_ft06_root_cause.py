
import json
from pathlib import Path

from observability.detectors.features import parse_ts

from observability.detectors.historical_bounds import (
    HistoricalBoundsDetector,
)

from observability.detectors.suite import load_config

ROOT = Path(
    "/content/finobs-data/results/sprint8/mttd"
)

baseline = json.loads(
    (
        ROOT / "baseline_observations/"
        "series_coinbase_BTC-USD.json"
    ).read_text()
)

fault = json.loads(
    (ROOT / "fault_observations/FT06.json")
    .read_text()
)

EVAL_START = parse_ts("2026-12-05T12:00:00Z")

METRIC = "ingest_delay_p95_ms"

history = [
    o for o in baseline["observations"]
    if o["metric"] == METRIC
    and parse_ts(o["ts"]) <= EVAL_START
]

window = [
    o for o in fault["observations"]
    if o["metric"] == METRIC
    and parse_ts(o["ts"]) > EVAL_START
]

config = load_config()["historical_bounds"]

detector = HistoricalBoundsDetector(
    lower_quantile=config["lower_quantile"],
    upper_quantile=config["upper_quantile"],
    margin_factor=config["margin_factor"],
    min_fit_samples=config["min_fit_samples"],
    kll_k=config["kll_k"],
)

detector.fit(history)

bounds = detector.get_bounds(
    "coinbase",
    "BTC-USD",
    METRIC,
)

assert bounds is not None

low, high = bounds

alerts = detector.detect(window)

print("=== ACTUAL HISTORICAL BOUNDS ===")

print("Fit samples:", len(history))
print("Margin factor:", config["margin_factor"])
print("Lower bound:", low)
print("Upper bound:", high)
print("Historical bounds alerts:", len(alerts))

checks = []

print("\n=== FT06 OBSERVATION CHECK ===")

for change in fault["changes"]:

    if change["metric"] != METRIC:
        continue

    value = change["after"]

    inside = low <= value <= high

    row = {
        "ts": change["ts"],
        "before": change["before"],
        "after": value,
        "inside_bounds": inside,
    }

    checks.append(row)

    print(json.dumps(row))

assert len(checks) == 4

assert all(
    r["inside_bounds"] for r in checks
)

assert len(alerts) == 0

result = {
    "scenario": "FT06",
    "source": "coinbase",
    "symbol": "BTC-USD",
    "metric": METRIC,
    "fit_samples": len(history),
    "config": config,
    "lower_bound": low,
    "upper_bound": high,
    "alerts": len(alerts),
    "checks": checks,
    "root_cause": (
        "Expanded historical quantile bounds "
        "contain the injected negative delays."
    ),
}

(ROOT / "ft06_root_cause.json").write_text(
    json.dumps(result, indent=2)
)

print("\nFT06 ROOT CAUSE VERIFICATION: PASS")
