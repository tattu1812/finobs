
import gc
import json
import time

from pathlib import Path
from datetime import timedelta

from mttd_series import (
    load_series,
    load_plan,
    materialize_series,
)

from observability.detectors.features import (
    records_to_observations,
    ContractChecker,
    parse_ts,
)

from observability.detectors.suite import (
    load_config,
    run_suite,
)

from evaluation.injector.injector_v2 import (
    inject_fault_window,
)

START = parse_ts("2026-12-05T11:15:00Z")
EVAL_START = parse_ts("2026-12-05T12:00:00Z")
END = parse_ts("2026-12-05T12:15:00Z")

FEATURE_END = END - timedelta(minutes=1)

groups = load_series()
checker = ContractChecker()
config = load_config()

plan = load_plan(100)

# Hai series BTC that va hai series synthetic.
selected = [
    p for p in plan
    if not p["is_synthetic"]
    and p["symbol_native"] in ["BTCUSDT", "BTC-USD"]
]

selected += [
    p for p in plan if p["is_synthetic"]
][:2]

assert len(selected) == 4

print("Selected series:")

for entry in selected:
    print(
        entry["source"],
        entry["symbol_native"],
        entry["records"],
        "synthetic:", entry["is_synthetic"]
    )

scenarios = [
    {
        "id": "control",
    },
    {
        "id": "FT02",
        "fault_type": "FT02_volume_loss",
        "source": "binance",
        "symbol": "BTCUSDT",
        "intensity": 0.30,
        "end": "2026-12-05T12:10:00.000Z",
    },
    {
        "id": "FT03",
        "fault_type": "FT03_duplicate_events",
        "source": "binance",
        "symbol": "BTCUSDT",
        "intensity": 0.40,
        "end": "2026-12-05T12:08:00.000Z",
    },
    {
        "id": "FT06",
        "fault_type": "FT06_clock_skew",
        "source": "coinbase",
        "symbol": "BTC-USD",
        "intensity": 0.50,
        "end": "2026-12-05T12:08:00.000Z",
    },
]


def extract(records):

    return records_to_observations(
        records,
        start=START,
        end=FEATURE_END,
        checker=checker,
        check_from=EVAL_START,
    )


def sort_observations(obs):

    return sorted(
        obs,
        key=lambda o: (
            o["ts"],
            o["source"],
            o["symbol"],
            o["metric"],
        ),
    )


def detect(obs):

    history = [
        o for o in obs
        if parse_ts(o["ts"]) <= EVAL_START
    ]

    window = [
        o for o in obs
        if parse_ts(o["ts"]) > EVAL_START
    ]

    return run_suite(
        window,
        config,
        history=history,
    )


results = []

for scenario in scenarios:

    print(f"\n=== {scenario['id']} ===")

    series_list = []

    for entry in selected:

        records = materialize_series(entry, groups)

        if (
            scenario["id"] != "control"
            and entry["source"] == scenario["source"]
            and entry["symbol_native"] == scenario["symbol"]
        ):

            output = inject_fault_window(
                records,
                fault_type=scenario["fault_type"],
                source=scenario["source"],
                symbol=scenario["symbol"],
                start_ts="2026-12-05T12:05:00.000Z",
                end_ts=scenario["end"],
                intensity=scenario["intensity"],
                seed=42,
            )

            records = output.records
            del output

        series_list.append(records)

    total_events = sum(map(len, series_list))

    # Method A: batch feature extraction.
    # Giu nguyen thu tu noi bo cua tung series.

    gc.collect()
    t0 = time.perf_counter()

    batch_records = [
        rec
        for series in series_list
        for rec in series
    ]

    obs_batch = sort_observations(
        extract(batch_records)
    )

    batch_s = time.perf_counter() - t0

    del batch_records

    # Method B: per-series feature extraction.

    gc.collect()
    t0 = time.perf_counter()

    obs_series = []

    for records in series_list:

        obs_series.extend(extract(records))

    obs_series = sort_observations(obs_series)

    series_s = time.perf_counter() - t0

    assert len(obs_batch) == len(obs_series)

    assert obs_batch == obs_series, (
        f"Observation mismatch: {scenario['id']}"
    )

    alerts_batch = detect(obs_batch)
    alerts_series = detect(obs_series)

    assert alerts_batch == alerts_series, (
        f"Alert mismatch: {scenario['id']}"
    )

    result = {
        "scenario": scenario["id"],
        "symbols": len(selected),
        "events": total_events,
        "batch_observations": len(obs_batch),
        "series_observations": len(obs_series),
        "batch_alerts": len(alerts_batch),
        "series_alerts": len(alerts_series),
        "batch_features_s": round(batch_s, 3),
        "series_features_s": round(series_s, 3),
        "observations_equal": True,
        "alerts_equal": True,
    }

    results.append(result)

    print(json.dumps(result, indent=2))
    print("EQUIVALENCE: PASS")

    del series_list, records
    del obs_batch, obs_series
    del alerts_batch, alerts_series

    gc.collect()

    path = Path(
        "/content/finobs-data/results/sprint8/"
        "mttd/equivalence_validation.json"
    )

    path.write_text(json.dumps(results, indent=2))

print("\nALL EQUIVALENCE TESTS: PASS")
