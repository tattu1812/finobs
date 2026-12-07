
import copy
import time
import json

from pathlib import Path
from collections import Counter
from datetime import datetime

from mttd_series import load_series

from evaluation.injector.injector_v2 import (
    inject_fault_window,
)

groups = load_series()

START = "2026-12-05T12:05:00.000Z"
END_SHORT = "2026-12-05T12:08:00.000Z"
END_LONG = "2026-12-05T12:10:00.000Z"

scenarios = [
    {
        "id": "FT02",
        "source": "binance",
        "symbol": "BTCUSDT",
        "start": START,
        "end": END_LONG,
        "intensity": 0.30,
    },
    {
        "id": "FT03",
        "source": "binance",
        "symbol": "BTCUSDT",
        "start": START,
        "end": END_SHORT,
        "intensity": 0.40,
    },
    {
        "id": "FT06",
        "source": "coinbase",
        "symbol": "BTC-USD",
        "start": START,
        "end": END_SHORT,
        "intensity": 0.50,
    },
]

def parse_ts(value):
    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

results = []

for cfg in scenarios:

    t0 = time.perf_counter()

    key = f"{cfg['source']}:{cfg['symbol']}"

    originals = groups[key]

    records = copy.deepcopy(originals)

    start = parse_ts(cfg["start"])
    end = parse_ts(cfg["end"])

    eligible = sum(
        start <= parse_ts(r["ingest_time"]) < end
        for r in records
    )

    assert eligible > 0

    output = inject_fault_window(
        records,
        fault_type={
            "FT02": "FT02_volume_loss",
            "FT03": "FT03_duplicate_events",
            "FT06": "FT06_clock_skew",
        }[cfg["id"]],
        source=cfg["source"],
        symbol=cfg["symbol"],
        start_ts=cfg["start"],
        end_ts=cfg["end"],
        intensity=cfg["intensity"],
        seed=42,
    )

    injected = output.records

    before_ids = Counter(
        r["event_id"] for r in originals
    )

    after_ids = Counter(
        r["event_id"] for r in injected
    )

    removed = sum(
        (before_ids - after_ids).values()
    )

    added = sum(
        (after_ids - before_ids).values()
    )

    result = {
        "scenario": cfg["id"],
        "source": cfg["source"],
        "symbol": cfg["symbol"],
        "eligible_events": eligible,
        "before_events": len(originals),
        "after_events": len(injected),
        "removed_events": removed,
        "added_events": added,
    }

    if cfg["id"] == "FT02":

        assert removed > 0
        assert added == 0

        result["actual_drop_pct"] = (
            removed / eligible * 100
        )

    elif cfg["id"] == "FT03":

        assert added > 0
        assert removed == 0

        result["actual_duplicate_pct"] = (
            added / eligible * 100
        )

    elif cfg["id"] == "FT06":

        assert len(originals) == len(injected)
        assert removed == 0
        assert added == 0

        shifts = Counter()

        for before, after in zip(
            originals, injected
        ):

            assert before["event_id"] == after["event_id"]

            delta_ms = round(
                (
                    parse_ts(after["ingest_time"])
                    - parse_ts(before["ingest_time"])
                ).total_seconds() * 1000
            )

            if delta_ms != 0:
                shifts[delta_ms] += 1

        assert shifts
        assert set(shifts) == {-3000}

        result["shifted_events"] = sum(
            shifts.values()
        )

        result["shift_distribution_ms"] = dict(
            shifts
        )

    result["elapsed_s"] = round(
        time.perf_counter() - t0, 3
    )

    print(f"\n=== {cfg['id']} ===")

    print(json.dumps(result, indent=2))

    print("Ground truth:", output.ground_truth)

    print("INJECTION: PASS")

    results.append(result)

    del records, injected, output
    del before_ids, after_ids

path = Path(
    "/content/finobs-data/results/sprint8/"
    "mttd/injection_validation.json"
)

path.write_text(
    json.dumps(results, indent=2)
)

print("\nSaved:", path)
print("ALL INJECTION TESTS: PASS")
