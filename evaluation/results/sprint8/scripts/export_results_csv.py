"""Export Sprint 8 benchmark JSON results to reproducible CSV tables."""

import csv
import json
import math
from pathlib import Path
from statistics import mean, median

ROOT = Path(__file__).resolve().parents[1]

METHODS = {
    "legacy": "legacy_within_sla",
    "symbol_level": "symbol_within_sla",
    "fault_specific": "fault_within_sla",
    "control_adjusted": "control_adjusted_within_sla",
}


def load_json(name):
    return json.loads((ROOT / name).read_text(encoding="utf-8"))


def write_csv(name, rows):
    fields = list(dict.fromkeys(
        key for row in rows for key in row
    ))

    with (ROOT / name).open(
        "w", encoding="utf-8", newline=""
    ) as f:
        writer = csv.DictWriter(f, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)

    print(f"{name}: {len(rows)} rows")


def flatten(data, prefix=""):
    result = {}

    for key, value in data.items():
        name = f"{prefix}_{key}" if prefix else key

        if isinstance(value, dict):
            result.update(flatten(value, name))
        elif isinstance(value, list):
            result[name] = json.dumps(value)
        else:
            result[name] = value

    return result


def percentile(values, q):
    if not values:
        return None

    ordered = sorted(values)
    index = max(0, math.ceil(q * len(ordered)) - 1)
    return ordered[index]


def export_scalability():
    data = load_json("scalability.json")

    assert len(data) == 3
    assert {r["symbols"] for r in data} == {10, 100, 500}

    rows = []

    for item in data:
        row = flatten(item)

        row["processing_budget_percent"] = (
            item["processing_s_per_data_minute"]["mean"]
            / 60 * 100
        )

        rows.append(row)

    write_csv("scalability.csv", rows)


def export_sketch():
    data = load_json("sketch_vs_exact.json")

    assert len(data) == 3

    rows = []

    for item in data:
        for algorithm in ("kll", "hll"):
            result = item[algorithm]

            row = {
                "symbols": item["symbols"],
                "synthetic_symbols": item["synthetic_symbols"],
                "events": item["events"],
                "windows": item["windows"],
                "algorithm": algorithm.upper(),
            }

            row.update(flatten(result))

            exact = result["exact"]["mean_seconds"]
            sketch = result["sketch"]["mean_seconds"]

            row["runtime_ratio_sketch_to_exact"] = (
                sketch / exact
            )

            row["runtime_overhead_percent"] = (
                (sketch / exact - 1) * 100
            )

            rows.append(row)

    assert len(rows) == 6

    write_csv("sketch_vs_exact.csv", rows)


def export_mttd():
    data = load_json("mttd_results.json")

    assert len(data) == 12

    expected = {
        (n, scenario)
        for n in (10, 100, 500)
        for scenario in ("control", "FT02", "FT03", "FT06")
    }

    assert {
        (r["symbols"], r["scenario"]) for r in data
    } == expected

    write_csv(
        "mttd_results.csv",
        [flatten(row) for row in data],
    )

    rows = []

    for fault in ("FT02", "FT03", "FT06"):
        cases = [
            row for row in data
            if row["scenario"] == fault
        ]

        assert len(cases) == 3

        summary = {
            "fault": fault,
            "fault_type": cases[0]["ground_truth"]["fault_type"],
            "scenarios": len(cases),
            "symbol_levels": "10,100,500",
        }

        for method, sla_key in METHODS.items():
            detected = [
                row[method]["mttd_seconds"]
                for row in cases
                if row[method]["detected"]
            ]

            assert all(
                value is not None and value >= 0
                for value in detected
            )

            stats = {
                "detected": len(detected),
                "missed": len(cases) - len(detected),
                "recall_percent": (
                    len(detected) / len(cases) * 100
                ),
                "within_sla": sum(
                    bool(row[sla_key]) for row in cases
                ),
                "mean_s": mean(detected) if detected else None,
                "median_s": median(detected) if detected else None,
                "p90_s": percentile(detected, 0.90),
                "p95_s": percentile(detected, 0.95),
            }

            summary.update(flatten(stats, method))

        rows.append(summary)

    write_csv("mttd_by_fault.csv", rows)


def main():
    export_scalability()
    export_sketch()
    export_mttd()

    print("\nCSV EXPORT: PASS")


if __name__ == "__main__":
    main()
