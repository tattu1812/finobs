
import gc
import json
import time
import hashlib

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

ROOT = Path("/content/finobs")

OUT = Path(
    "/content/finobs-data/results/sprint8/mttd"
)

CACHE = OUT / "baseline_observations"
CACHE.mkdir(parents=True, exist_ok=True)

START = parse_ts("2026-12-05T11:15:00Z")
EVAL_START = parse_ts("2026-12-05T12:00:00Z")
END = parse_ts("2026-12-05T12:15:00Z")

FEATURE_END = END - timedelta(minutes=1)

# Nhan dien cau hinh cache de tranh dung nham
# observations tu lan chay khac.

signature = {
    "dataset_sha256":
        "4a4c46f19356b4f55b853562359b361a2a80539ae41d222d4e342368eb956e47",
    "start": START.isoformat(),
    "eval_start": EVAL_START.isoformat(),
    "end": END.isoformat(),
    "contract_check": True,
}

for path in [
    ROOT / "observability/detectors/features.py",
    ROOT / "platform/contracts/validate.py",
    Path("/content/mttd_series.py"),
    OUT / "workload_plan.json",
    *sorted((ROOT / "platform/contracts").rglob("*.json")),
]:
    signature[str(path)] = hashlib.sha256(
        path.read_bytes()
    ).hexdigest()

manifest = CACHE / "manifest.json"

if manifest.exists():

    assert json.loads(manifest.read_text()) == signature, (
        "Cache configuration mismatch"
    )

else:

    assert not list(CACHE.glob("series_*.json"))

    manifest.write_text(
        json.dumps(signature, indent=2)
    )

print("Cache manifest: PASS")

groups = load_series()
plan = load_plan(500)
checker = ContractChecker()

print("Real groups:", len(groups))
print("Planned series:", len(plan))

results = []

t_all = time.perf_counter()

for i, entry in enumerate(plan, start=1):

    source = entry["source"]
    symbol = entry["symbol_native"]

    path = CACHE / f"series_{source}_{symbol}.json"

    if path.exists():

        result = json.loads(path.read_text())

        assert result["entry"] == entry

        assert len(result["observations"]) == (
            result["observation_count"]
        )

        status = "CACHED"

    else:

        t0 = time.perf_counter()

        records = materialize_series(entry, groups)

        assert len(records) == entry["records"]

        observations = records_to_observations(
            records,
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

        contract_violations = sum(
            o["value"]
            for o in observations
            if o["metric"] == "contract_violation_count_1m"
        )

        result = {
            "entry": entry,
            "event_count": len(records),
            "observation_count": len(observations),
            "contract_violations": contract_violations,
            "feature_elapsed_s": round(
                time.perf_counter() - t0, 3
            ),
            "observations": observations,
        }

        # Ghi file tam truoc khi rename
        # tranh cache bi hong neu runtime ngat.

        tmp = path.with_suffix(".tmp")

        tmp.write_text(
            json.dumps(result)
        )

        tmp.replace(path)

        del records, observations

        status = "DONE"

    results.append({
        k: v for k, v in result.items()
        if k != "observations"
    })

    print(
        f"[{i:03d}/500] {status} "
        f"{source}:{symbol} | "
        f"events={result['event_count']:,} | "
        f"obs={result['observation_count']} | "
        f"violations={result['contract_violations']} | "
        f"time={result['feature_elapsed_s']}s",
        flush=True
    )

    del result

    if i % 10 == 0:
        gc.collect()

assert len(results) == 500

assert sum(
    r["event_count"] for r in results
) == 18963375

summary = {
    "symbols": len(results),
    "events": sum(
        r["event_count"] for r in results
    ),
    "observations": sum(
        r["observation_count"] for r in results
    ),
    "contract_violations": sum(
        r["contract_violations"] for r in results
    ),
    "total_series_feature_s": sum(
        r["feature_elapsed_s"] for r in results
    ),
    "current_run_elapsed_s": round(
        time.perf_counter() - t_all, 3
    ),
    "series": results,
}

path = OUT / "baseline_summary.json"

path.write_text(
    json.dumps(summary, indent=2)
)

print("\n=== BASELINE SUMMARY ===")

print(json.dumps({
    k: v for k, v in summary.items()
    if k != "series"
}, indent=2))

print("Saved:", path)
print("BASELINE PREPARATION: PASS")
