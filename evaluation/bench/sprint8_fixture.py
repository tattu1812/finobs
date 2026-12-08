"""Paired FinObs-Bench injections on the deterministic three-exchange BTC test capture."""
from __future__ import annotations

from collections import defaultdict
from datetime import timedelta
from decimal import Decimal
from tempfile import TemporaryDirectory
from pathlib import Path
from time import perf_counter, process_time

from evaluation.bench import run_sprint6_eval as ev
from evaluation.bench.run_rca_eval import JOBS, build_world, diagnose_heuristic
from evaluation.injector.injector_v2 import inject_fault_window
from agent.tools.readonly_tools import ReadOnlyToolkit
from observability.detectors.features import ContractChecker, iso_ms, parse_ts, records_to_observations
from observability.detectors.suite import load_config, run_suite
from observability.reconcile.reconcile import reconcile_symbol
from tests.test_sprint6_eval import DAY, NATIVE, T0, make_day_pack


def fixture_scale():
    from infra.replay.scalability import measure, load_minutes
    config = load_config()
    with TemporaryDirectory() as tmp:
        day = make_day_pack(Path(tmp), minutes=3) / DAY
        records = load_minutes(day, 3, iso_ms(T0))
    rows = []
    for size in (10, 100, 500):
        wall, cpu = perf_counter(), process_time()
        sample = measure(records, size, 3, config)
        wall, cpu = perf_counter() - wall, process_time() - cpu
        rows.append({**sample, "scope": "synthetic BTC fixture, 3 minutes",
                     "process_cpu_s": round(cpu, 3), "wall_s": round(wall, 3),
                     "one_core_cpu_pct": round(100*cpu/wall, 1)})
    return rows


def batch_view(records, official=False):
    time_field = "trade_ts_ms" if official else "event_ts_ms"
    return [{"trade_id": r["sequence"], "price": Decimal(r["payload"]["p"]),
             "qty": Decimal(r["payload"]["q"]), time_field: int(parse_ts(r["event_time"]).timestamp()*1000)}
            for r in records]


def distribution_observations(history, window):
    """Per-source minute returns, with causal carry-forward across the split."""
    last = {}
    output = []
    for segment in (history, window):
        enriched = list(segment)
        for o in sorted(segment, key=lambda r: r["ts"]):
            if o["metric"] != "close_price":
                continue
            key = (o["source"], o["symbol"])
            if key in last and last[key] > 0:
                enriched.append({**o, "metric": "return_bps", "value": 10000*(o["value"]/last[key]-1)})
            last[key] = o["value"]
        output.append(sorted(enriched, key=lambda r: r["ts"]))
    return output


def fixture_trials():
    """Replay the published eval recipes. Preserve source, seed and severity for RCA.

    For paired D+1 comparisons only, map the source to Binance, the exchange
    supported by the reconciler. Preserve each seed/recipe as a separate trial.
    """
    from observability.rca.methods import diagnose, hit_at

    cfg = load_config()
    pillar_cfg = {**cfg, "cross_source_c1": {"enabled": False},
                  "rules": [r for r in cfg["rules"] if "trade_id_" not in r["metric"]]}
    pillar_cfg["zscore_single"] = {**cfg["zscore_single"],
                                   "metrics": [*cfg["zscore_single"]["metrics"], "return_bps"]}
    checker = ContractChecker()
    w_start = T0 + timedelta(minutes=50)
    w_end = w_start + timedelta(minutes=30)
    rq2, rq3 = [], []
    edges = {("finobs:" + x, "finobs:" + y) for parents, children in JOBS.values()
             for x in parents for y in children}
    with TemporaryDirectory() as tmp:
        root = make_day_pack(Path(tmp))
        index = ev.index_day(root / DAY)
        raw = ev.load_series(index, "binance", NATIVE["binance"], w_start, w_end)
        official = batch_view(raw, official=True)
        # The S6 runner validates contracts only on the injected source. Compute
        # healthy-peer schema observations too, so metric availability cannot
        # disclose the target to a ranker.
        peer_schema = {}
        for source, symbol in NATIVE.items():
            healthy = ev.load_series(index, source, symbol, w_start, w_end)
            observations = records_to_observations(healthy, start=w_start,
                                                   end=w_end-timedelta(minutes=1), checker=checker)
            peer_schema[source] = [o for o in observations if o["metric"] == "contract_violation_count_1m"]
        for _, doc in ev.load_scenarios("eval"):
            inj = doc["injection"]
            if not inj:
                continue
            src = doc["input"]["sources"][0]
            inp = doc["input"]
            inp.update(dataset=DAY, symbols=[NATIVE[src]], window={"start": iso_ms(w_start), "end": iso_ms(w_end)})
            prep = ev.prepare(doc, root, checker)
            for peer, observations in peer_schema.items():
                if peer != src:
                    prep["window"].extend(observations)
            prep["window"].sort(key=lambda o: (o["ts"], o["source"], o["metric"]))
            full = ev.evaluate(prep, cfg)
            truth = doc["ground_truth"]["root_cause"]["asset"]
            row = {"scenario_id": doc["id"], "methods": {}}
            rq3.append(row)
            # Incident selection follows the historical oracle-matched-alert protocol.
            start = w_start + timedelta(seconds=inj["start_offset_s"])
            end = start + timedelta(seconds=inj["duration_s"])
            matches = [a for a in full["alerts"] if a["source"] == src
                       and start < parse_ts(a["detected_at"]) <= end + timedelta(seconds=prep["detect_within_s"])]
            if matches:
                pivot = min(a["detected_at"] for a in matches)
                lo = iso_ms(parse_ts(pivot) - timedelta(minutes=15))
                hi = iso_ms(parse_ts(pivot) + timedelta(minutes=5))
                obs = [o for o in prep["history"] + prep["window"] if lo <= o["ts"] <= hi]
                anomalies = {}
                for a in sorted(full["alerts"], key=lambda a: a["detected_at"]):
                    if lo <= a["detected_at"] <= hi:
                        anomalies.setdefault(a["asset"], a["detected_at"])
                world, violations = build_world(prep, full["alerts"])
                toolkit = ReadOnlyToolkit.from_world(world, jobs=JOBS, violation_store=violations)
                ordering = diagnose_heuristic(toolkit, lo, hi)["candidates"]
                row["methods"]["heuristic"] = [float(truth in ordering[:k]) for k in range(1, 6)]
                for method, ranked in diagnose(obs, pivot, edges, anomalies).items():
                    row["methods"][method] = [hit_at(ranked, truth, k) for k in range(1, 6)]
            if doc["fault_type"].split("_")[0] not in {"FT02", "FT03", "FT05", "FT06", "FT10"}:
                continue
            altered = inject_fault_window(raw, fault_type=doc["fault_type"], source="binance",
                                          symbol=NATIVE["binance"], start_ts=iso_ms(start), end_ts=iso_ms(end),
                                          intensity=inj["params"]["intensity"], seed=inp["seed"]).records
            # Correct reference is the pre-injection fixture. A fixed 05:00 UTC D+1 release
            # gives a modelled schedule delay; no wall-clock M3 inference is possible.
            result = reconcile_symbol(batch_view(altered), official, NATIVE["binance"])
            batch_alert = result.status != "OK"
            scheduled = (start + timedelta(days=1)).replace(hour=5, minute=0, second=0)
            src_prep = prep
            if src != "binance":
                inp.update(sources=["binance"], symbols=[NATIVE["binance"]])
                src_prep = ev.prepare(doc, root, checker)
            baseline_hist, baseline_window = distribution_observations(src_prep["history"], src_prep["window"])
            alerts = run_suite(baseline_window, pillar_cfg, history=baseline_hist)
            alert_times = [parse_ts(a["detected_at"]) for a in alerts if a["source"] == "binance"
                           and start < parse_ts(a["detected_at"]) <= end + timedelta(seconds=prep["detect_within_s"])]
            for arm, delay in (("pillar_baseline", (min(alert_times)-start).total_seconds() if alert_times else None),
                               ("batch_D+1", (scheduled-start).total_seconds() if batch_alert else None)):
                rq2.append({"scenario_id": doc["id"], "fault": doc["fault_type"], "arm": arm,
                            "mttd_s": delay, "batch_status": result.status, "scope": "synthetic BTC fixture"})
    return rq2, rq3


def by_fault(trials):
    from statistics import median
    from math import ceil

    groups = defaultdict(list)
    for row in trials:
        groups[row["fault"], row["arm"]].append(row["mttd_s"])
    out = []
    for (fault, arm), delays in sorted(groups.items()):
        detected = sorted(x for x in delays if x is not None)
        out.append({"fault": fault, "method": arm, "n": len(delays), "detected": len(detected),
                    "recall": len(detected)/len(delays), "median_s": median(detected) if detected else None,
                    "p95_s": detected[ceil(.95*len(detected))-1] if detected else None})
    return out
