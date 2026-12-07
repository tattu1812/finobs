"""Aggregate three scalability benchmark runs."""

import argparse
import json
import statistics
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

METRICS = (
    "replay_eps",
    "replay_peak_ram_mb",
    "features_s",
    "detectors_s",
    "processing_s_per_data_minute",
    "detector_peak_ram_mb",
)


def summarize(values):
    mean = statistics.mean(values)
    std = statistics.stdev(values)

    return {
        "mean": round(mean, 4),
        "std": round(std, 4),
        "cv_percent": round(
            100 * std / mean if mean else 0, 4
        ),
        "min": min(values),
        "max": max(values),
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--runs",
        nargs=3,
        type=Path,
        default=[
            ROOT / f"evidence/scalability_run{i}.json"
            for i in (1, 2, 3)
        ],
    )

    parser.add_argument(
        "--out",
        type=Path,
        default=ROOT / "scalability.json",
    )

    args = parser.parse_args()

    runs = [
        json.loads(path.read_text())
        for path in args.runs
    ]

    result = []

    for run in runs:
        assert sorted(
            row["symbols"] for row in run
        ) == [10, 100, 500]

    for scale in (10, 100, 500):
        rows = [
            next(
                row for row in run
                if row["symbols"] == scale
            )
            for run in runs
        ]

        summary = {
            "symbols": scale,
            "runs": len(rows),
        }

        for key in ("events", "observations", "alerts"):
            assert len({row[key] for row in rows}) == 1
            summary[key] = rows[0][key]

        for metric in METRICS:
            summary[metric] = summarize(
                [row[metric] for row in rows]
            )

        result.append(summary)

    args.out.parent.mkdir(
        parents=True, exist_ok=True
    )

    args.out.write_text(
        json.dumps(result, indent=2),
        encoding="utf-8",
    )

    print("SUMMARY GENERATION: PASS")
    print("Output:", args.out)


if __name__ == "__main__":
    main()
