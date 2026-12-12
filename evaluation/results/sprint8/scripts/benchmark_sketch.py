
import gc
import json
import math
import time
import tracemalloc
import statistics

from pathlib import Path
from collections import defaultdict

from infra.replay.replayer import (
    load_raw_records,
    _expand_symbols,
)

from observability.collectors.sketch_profiler import (
    KLLSketch,
    HyperLogLog,
)

BASE = Path("/content/finobs-data")
OUT = BASE / "results/sprint8"

QUANTILES = (0.50, 0.95, 0.99)
REPEATS = 3

records = load_raw_records(
    BASE / "benchmark/real_trades.jsonl.gz"
)


def prepare_groups(records):

    groups = defaultdict(list)

    for r in records:

        if r.get("transport", {}).get("is_snapshot"):
            continue

        src = r["source"]
        payload = r["payload"]

        if src == "binance":
            price = float(payload["p"])
            size = float(payload["q"])
        else:
            price = float(payload["price"])
            size = float(payload["size"])

        key = (
            src,
            r["symbol_canonical"],
            r["ingest_time"][:16]
        )

        groups[key].append(
            (price, size, r["sequence"])
        )

    return groups


def exact_quantiles(groups):

    output = {}

    for key, rows in groups.items():

        prices = sorted(r[0] for r in rows)
        sizes = sorted(r[1] for r in rows)

        result = {}

        for name, values in [
            ("price", prices),
            ("size", sizes)
        ]:
            for q in QUANTILES:

                idx = max(
                    0,
                    math.ceil(q * len(values)) - 1
                )

                result[(name, q)] = values[idx]

        output[key] = result

    return output


def sketch_quantiles(groups):

    output = {}

    for key, rows in groups.items():

        price_sketch = KLLSketch(k=200)
        size_sketch = KLLSketch(k=200)

        for price, size, _ in rows:
            price_sketch.update(price)
            size_sketch.update(size)

        result = {}

        for name, sketch in [
            ("price", price_sketch),
            ("size", size_sketch)
        ]:
            for q in QUANTILES:
                result[(name, q)] = sketch.quantile(q)

        output[key] = result

    return output


def exact_cardinality(groups):

    return {
        key: len({r[2] for r in rows})
        for key, rows in groups.items()
    }


def sketch_cardinality(groups):

    output = {}

    for key, rows in groups.items():

        hll = HyperLogLog(p=10)

        for _, _, sequence in rows:
            hll.update(sequence)

        output[key] = hll.estimate()

    return output


def measure(fn, groups):

    times = []

    for _ in range(REPEATS):

        gc.collect()

        start = time.perf_counter()

        result = fn(groups)

        times.append(
            time.perf_counter() - start
        )

        del result

    gc.collect()

    tracemalloc.start()

    try:
        result = fn(groups)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    return result, {
        "mean_seconds": statistics.mean(times),
        "std_seconds": statistics.stdev(times),
        "runs_seconds": times,
        "peak_memory_kib": peak / 1024
    }


def compare_performance(exact, sketch):

    return {
        "speedup": (
            exact["mean_seconds"]
            / sketch["mean_seconds"]
        ),
        "memory_saving_percent": (
            1 - sketch["peak_memory_kib"]
            / exact["peak_memory_kib"]
        ) * 100
    }


def error_summary(errors):

    return {
        "comparisons": len(errors),
        "mean_error_percent": statistics.mean(errors),
        "median_error_percent": statistics.median(errors),
        "max_error_percent": max(errors)
    }


results = []

for n in [10, 100, 500]:

    print(
        f"\n===== {n} SYMBOLS =====",
        flush=True
    )

    expanded, synth_count = _expand_symbols(
        records, n, seed=6
    )

    groups = prepare_groups(expanded)
    events = sum(map(len, groups.values()))

    del expanded
    gc.collect()

    print(
        f"Events: {events}, Windows: {len(groups)}",
        flush=True
    )

    exact_q, exact_q_stats = measure(
        exact_quantiles, groups
    )

    sketch_q, sketch_q_stats = measure(
        sketch_quantiles, groups
    )

    exact_h, exact_h_stats = measure(
        exact_cardinality, groups
    )

    sketch_h, sketch_h_stats = measure(
        sketch_cardinality, groups
    )

    quantile_errors = {}

    for metric in ["price", "size"]:

        for q in QUANTILES:

            errors = []

            for key in groups:

                exact = exact_q[key][(metric, q)]
                sketch = sketch_q[key][(metric, q)]

                errors.append(
                    abs(sketch - exact)
                    / abs(exact) * 100
                )

            quantile_errors[
                f"{metric}_p{int(q * 100)}"
            ] = error_summary(errors)

    cardinality_errors = [
        abs(sketch_h[key] - exact_h[key])
        / exact_h[key] * 100
        for key in groups
    ]

    result = {
        "symbols": n,
        "synthetic_symbols": synth_count,
        "events": events,
        "windows": len(groups),
        "kll": {
            "exact": exact_q_stats,
            "sketch": sketch_q_stats,
            "performance": compare_performance(
                exact_q_stats, sketch_q_stats
            ),
            "accuracy": quantile_errors
        },
        "hll": {
            "exact": exact_h_stats,
            "sketch": sketch_h_stats,
            "performance": compare_performance(
                exact_h_stats, sketch_h_stats
            ),
            "accuracy": error_summary(
                cardinality_errors
            )
        }
    }

    results.append(result)

    print(json.dumps(result, indent=2), flush=True)

    (OUT / "sketch_vs_exact.json").write_text(
        json.dumps(results, indent=2)
    )

    del groups, exact_q, sketch_q, exact_h, sketch_h
    gc.collect()

print("\nSKETCH VS EXACT: COMPLETED")
