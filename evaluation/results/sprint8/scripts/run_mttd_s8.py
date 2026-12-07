
import gc
import json
import time

from pathlib import Path

from mttd_series import load_plan

from observability.detectors.features import parse_ts
from observability.detectors.suite import (
    run_suite,
    load_config,
)

from evaluation.bench.mttd_harness import (
    evaluate_mttd,
)

ROOT = Path(
    "/content/finobs-data/results/sprint8/mttd"
)

CACHE = ROOT / "baseline_observations"
FAULTS = ROOT / "fault_observations"

OUT = ROOT / "evaluation"
OUT.mkdir(parents=True, exist_ok=True)

EVAL_START = parse_ts("2026-12-05T12:00:00Z")
EVAL_END = parse_ts("2026-12-05T12:15:00Z")

SLA_SECONDS = 120
GRACE_SECONDS = 120

METRICS = {
    "FT02": {
        "trade_count_1m",
        "trade_id_gap_missing_1m",
    },
    "FT03": {
        "trade_id_duplicate_count_1m",
    },
    "FT06": {
        "ingest_delay_p95_ms",
    },
}

config = load_config()

results = []


def save_json(path, data):
    tmp = path.with_suffix(".tmp")

    tmp.write_text(
        json.dumps(data, indent=2, default=str)
    )

    tmp.replace(path)


def alert_key(alert):
    return (
        alert.get("detector"),
        alert.get("source"),
        alert.get("symbol"),
        alert.get("metric"),
        alert.get("detected_at"),
    )


def matches_target(alert, gt):
    return (
        alert.get("source") == gt["source"]
        and alert.get("symbol") == gt["symbol"]
    )


def evaluate(scenario_id, gt, alerts):
    return evaluate_mttd(
        scenario_id=scenario_id,
        ground_truths=[gt],
        alerts=alerts,
        detect_grace_s=GRACE_SECONDS,
        early_tolerance_s=0,
        strict_after_start=True,
    ).as_dict()


def within_sla(result):
    value = result.get("mttd_seconds")

    return (
        result.get("detected", False)
        and value is not None
        and 0 < value <= SLA_SECONDS
    )


for n in (10, 100, 500):

    print(f"\n{'=' * 60}")
    print(f"WORKLOAD: {n} SYMBOLS")
    print("=" * 60)

    plan = load_plan(n)

    assert len(plan) == n

    baseline = {}
    total_events = 0

    for entry in plan:

        source = entry["source"]
        symbol = entry["symbol_native"]

        key = (source, symbol)

        path = CACHE / (
            f"series_{source}_{symbol}.json"
        )

        data = json.loads(path.read_text())

        assert data["entry"] == entry

        baseline[key] = data["observations"]

        total_events += data["event_count"]

    assert len(baseline) == n

    control_keys = set()

    for scenario in (
        "control",
        "FT02",
        "FT03",
        "FT06",
    ):

        print(f"\nRunning {n} symbols / {scenario}")

        started = time.perf_counter()

        series = dict(baseline)

        gt = None
        scenario_events = total_events

        if scenario != "control":

            fault = json.loads(
                (FAULTS / f"{scenario}.json")
                .read_text()
            )

            gt = fault["ground_truth"]

            target = (
                fault["source"],
                fault["symbol"],
            )

            assert target in series

            series[target] = fault["observations"]

            scenario_events += (
                fault["events_after"]
                - fault["events_before"]
            )

        observations = [
            obs
            for items in series.values()
            for obs in items
        ]

        observations.sort(
            key=lambda o: (
                o["ts"],
                o["source"],
                o["symbol"],
                o["metric"],
            )
        )

        history = []
        window = []

        for obs in observations:

            ts = parse_ts(obs["ts"])

            if ts <= EVAL_START:
                history.append(obs)

            elif ts <= EVAL_END:
                window.append(obs)

        assert history
        assert window

        detector_start = time.perf_counter()

        alerts = run_suite(
            window,
            config=config,
            history=history,
        )

        detector_s = (
            time.perf_counter() - detector_start
        )

        row = {
            "symbols": n,
            "scenario": scenario,
            "events": scenario_events,
            "observations": len(observations),
            "history_observations": len(history),
            "evaluation_observations": len(window),
            "total_alerts": len(alerts),
            "detector_elapsed_s": detector_s,
        }

        if scenario == "control":

            control_keys = {
                alert_key(a) for a in alerts
            }

            row["control_alerts"] = len(alerts)

        else:

            target_alerts = [
                a for a in alerts
                if matches_target(a, gt)
            ]

            metric_alerts = [
                a for a in target_alerts
                if a.get("metric") in METRICS[scenario]
            ]

            new_alerts = [
                a for a in alerts
                if alert_key(a) not in control_keys
            ]

            new_metric_alerts = [
                a for a in metric_alerts
                if alert_key(a) not in control_keys
            ]

            scenario_id = f"S8-{n}-{scenario}"

            legacy = evaluate(
                scenario_id,
                gt,
                alerts,
            )

            symbol_level = evaluate(
                scenario_id,
                gt,
                target_alerts,
            )

            fault_specific = evaluate(
                scenario_id,
                gt,
                metric_alerts,
            )

            control_adjusted = evaluate(
                scenario_id,
                gt,
                new_metric_alerts,
            )

            row.update({
                "ground_truth": gt,

                "legacy": legacy,
                "symbol_level": symbol_level,
                "fault_specific": fault_specific,
                "control_adjusted": control_adjusted,

                "legacy_within_sla":
                    within_sla(legacy),

                "symbol_within_sla":
                    within_sla(symbol_level),

                "fault_within_sla":
                    within_sla(fault_specific),

                "control_adjusted_within_sla":
                    within_sla(control_adjusted),

                "target_alerts": len(target_alerts),
                "fault_metric_alerts": len(metric_alerts),

                "alerts_also_in_control": sum(
                    alert_key(a) in control_keys
                    for a in alerts
                ),

                "new_alerts_vs_control":
                    len(new_alerts),

                "new_fault_metric_alerts":
                    len(new_metric_alerts),

                "non_target_alerts":
                    len(alerts) - len(target_alerts),
            })

        row["total_elapsed_s"] = (
            time.perf_counter() - started
        )

        save_json(
            OUT / f"{n}_{scenario}.json",
            {
                "summary": row,
                "alerts": alerts,
            },
        )

        results.append(row)

        save_json(
            OUT / "mttd_results.json",
            results,
        )

        print(json.dumps(row, indent=2, default=str))

        print(
            f"COMPLETED: {len(results)}/12",
            flush=True,
        )

        del series, observations
        del history, window, alerts

        gc.collect()

    del baseline
    gc.collect()

assert len(results) == 12

assert len({
    (r["symbols"], r["scenario"])
    for r in results
}) == 12

print("\nMTTD BENCHMARK: PASS")
