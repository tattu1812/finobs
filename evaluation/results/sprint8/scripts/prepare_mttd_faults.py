
import gc
import json
import time
import copy

from pathlib import Path
from datetime import timedelta

from mttd_series import load_series

from observability.detectors.features import (
    records_to_observations,
    ContractChecker,
    parse_ts,
)

from evaluation.injector.injector_v2 import (
    inject_fault_window,
)

OUT = Path(
    "/content/finobs-data/results/sprint8/mttd"
)

CACHE = OUT / "baseline_observations"
FAULTS = OUT / "fault_observations"

FAULTS.mkdir(parents=True, exist_ok=True)

START = parse_ts("2026-12-05T11:15:00Z")
EVAL_START = parse_ts("2026-12-05T12:00:00Z")
END = parse_ts("2026-12-05T12:15:00Z")

FEATURE_END = END - timedelta(minutes=1)

FAULT_START = "2026-12-05T12:05:00.000Z"

scenarios = [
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

groups = load_series()
checker = ContractChecker()

results = []

for cfg in scenarios:

    t0 = time.perf_counter()

    print(f"\n=== {cfg['id']} ===")

    source = cfg["source"]
    symbol = cfg["symbol"]

    key = f"{source}:{symbol}"

    originals = groups[key]

    records = copy.deepcopy(originals)

    output = inject_fault_window(
        records,
        fault_type=cfg["fault_type"],
        source=source,
        symbol=symbol,
        start_ts=FAULT_START,
        end_ts=cfg["end"],
        intensity=cfg["intensity"],
        seed=42,
    )

    injected = output.records

    observations = records_to_observations(
        injected,
        start=START,
        end=FEATURE_END,
        checker=checker,
        check_from=EVAL_START,
    )

    assert observations

    assert all(
        o["source"] == source
        and o["symbol"] == symbol
        for o in observations
    )

    baseline = json.loads(
        (
            CACHE /
            f"series_{source}_{symbol}.json"
        ).read_text()
    )

    baseline_obs = baseline["observations"]

    # So sanh metric truoc va sau injection
    def obs_map(items):
        return {
            (o["ts"], o["metric"]): o["value"]
            for o in items
        }

    before = obs_map(baseline_obs)
    after = obs_map(observations)

    changed = []

    for k in sorted(before.keys() | after.keys()):

        if before.get(k) != after.get(k):

            changed.append({
                "ts": k[0],
                "metric": k[1],
                "before": before.get(k),
                "after": after.get(k),
            })

    assert changed

    changed_metrics = sorted({
        r["metric"] for r in changed
    })

    expected_metric = {
        "FT02": "trade_count_1m",
        "FT03": "trade_id_duplicate_count_1m",
        "FT06": "ingest_delay_p95_ms",
    }[cfg["id"]]

    assert expected_metric in changed_metrics

    ground_truth = output.ground_truth

    # Ho tro ground truth dang dict hoac dataclass
    if not isinstance(ground_truth, dict):
        from dataclasses import asdict
        ground_truth = asdict(ground_truth)

    result = {
        "scenario": cfg["id"],
        "fault_type": cfg["fault_type"],
        "source": source,
        "symbol": symbol,
        "events_before": len(originals),
        "events_after": len(injected),
        "baseline_observations": len(baseline_obs),
        "fault_observations": len(observations),
        "changed_observations": len(changed),
        "changed_metrics": changed_metrics,
        "expected_metric": expected_metric,
        "ground_truth": ground_truth,
        "elapsed_s": round(
            time.perf_counter() - t0, 3
        ),
    }

    path = FAULTS / f"{cfg['id']}.json"

    path.write_text(json.dumps({
        **result,
        "observations": observations,
        "changes": changed,
    }, indent=2))

    results.append(result)

    print(json.dumps(result, indent=2))
    print("FAULT OBSERVATIONS: PASS")

    del records, injected, output
    del observations, baseline, baseline_obs
    del before, after, changed

    gc.collect()

summary_path = OUT / "fault_observations_summary.json"

summary_path.write_text(
    json.dumps(results, indent=2)
)

print("\nALL FAULT OBSERVATIONS: PASS")
