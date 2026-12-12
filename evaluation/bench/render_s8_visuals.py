from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parents[2]
SOURCES = ROOT / "evaluation/results/sprint8/trung_s8_visuals"
BRONZE = ROOT / "evaluation/results/sprint8/bronze_two_sources"
OUT = None
plt.rcParams.update(
    {
        "figure.dpi": 140,
        "savefig.dpi": 180,
        "font.size": 9,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.titleweight": "bold",
        "figure.facecolor": "white",
    }
)


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def annotate(fig, text):
    fig.text(
        0.01,
        0.012,
        text,
        ha="left",
        va="bottom",
        color="#555555",
        fontsize=8,
        wrap=True,
    )


def finish(fig, filename):
    fig.savefig(OUT / filename, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def main():
    global OUT
    parser = argparse.ArgumentParser(
        description="Re-render S8 charts from committed CSV/JSON; never overwrite outputs"
    )
    parser.add_argument(
        "--out", type=Path, required=True, help="new output directory; must not exist"
    )
    OUT = parser.parse_args().out
    if OUT.exists():
        raise FileExistsError(f"Refusing to overwrite {OUT}")
    bronze = json.loads((BRONZE / "metrics.json").read_text(encoding="utf-8"))
    assert (
        bronze["status"] == "preliminary"
        and bronze["benchmark_scope"]["scenarios"] == 122
    )
    rq1 = read_csv(SOURCES / "rq1_legacy_controls.csv")
    rq2 = read_csv(SOURCES / "rq2_synthetic_fixture.csv")
    rq3 = read_csv(SOURCES / "rq3_legacy_and_synthetic.csv")
    routing = read_csv(SOURCES / "routing_suppression_legacy.csv")
    scale = read_csv(SOURCES / "scalability_pr35.csv")
    assert len(rq1) == 2 and len(rq2) == 10 and len(rq3) == 20 and len(scale) == 3
    OUT.mkdir(parents=True, exist_ok=False)

    # MTTD, real Bronze 122, only detected incidents. p95 marks are not confidence intervals.
    rows = bronze["mttd_by_fault"]
    faults = [
        r["fault_type"]
        for r in rows
        if r["scope"] == "tuning" and r["fault_type"] != "ALL"
    ]
    fig, axs = plt.subplots(1, 2, figsize=(13, 5.8), sharey=True)
    for ax, scope, color in zip(axs, ["tuning", "eval"], ["#326ba8", "#d77828"]):
        data = [
            next(r for r in rows if r["scope"] == scope and r["fault_type"] == f)
            for f in faults
        ]
        y = np.arange(len(data))
        med = [r["mttd_median_seconds"] for r in data]
        p95 = [r["mttd_p95_seconds"] for r in data]
        ax.barh(y, med, color=color, alpha=0.75, label="median")
        ax.scatter(
            p95,
            y,
            color="#242424",
            marker="|",
            s=100,
            label="p95 nearest-rank",
            zorder=3,
        )
        for i, d in enumerate(data):
            ax.text(
                max(d["mttd_p95_seconds"], d["mttd_median_seconds"]) + 8,
                i,
                f"{d['detected_count']}/{d['incident_count']}",
                va="center",
                fontsize=8,
            )
        ax.set_yticks(y, [f.split("_", 1)[0] for f in faults])
        ax.invert_yaxis()
        ax.set_title(scope.capitalize())
        ax.set_xlabel("Seconds")
        ax.grid(axis="x", alpha=0.2)
        ax.set_xlim(0, max(max(p95) * 1.25, 100))
    axs[1].legend(loc="lower right", fontsize=8)
    fig.suptitle("MTTD by fault — Bronze reconstructed, two sources, 122 (preliminary)")
    annotate(
        fig,
        "Bars: median; black marks: p95, detected incidents only; labels: detected / incidents. FT02 excluded.",
    )
    finish(fig, "01_mttd_bronze_122.png")

    summaries = {r["scope"]: r for r in bronze["detection_by_split"]}
    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(11, 4.6))
    xx = np.arange(3)
    width = 0.34
    for offset, scope, color in [
        (-width / 2, "tuning", "#326ba8"),
        (width / 2, "eval", "#d77828"),
    ]:
        ax.bar(
            xx + offset,
            [summaries[scope][f"scenario_{k}"] for k in ("precision", "recall", "f1")],
            width,
            label=scope,
            color=color,
        )
    ax.set_xticks(xx, ["Precision", "Recall", "F1"])
    ax.set_ylim(0, 1.12)
    ax.legend()
    ax.grid(axis="y", alpha=0.2)
    ax.set_title("Scenario-level metrics")
    ax2.bar(
        ["Tuning", "Eval"],
        [summaries[s]["false_alerts"] for s in ("tuning", "eval")],
        color=["#326ba8", "#d77828"],
    )
    ax2.set_title("Unmatched individual alerts")
    ax2.set_ylabel("Alerts across incident + control scenarios")
    for i, s in enumerate(("tuning", "eval")):
        d = summaries[s]
        ax2.text(
            i,
            d["false_alerts"] + 5,
            f"{d['false_alerts']}\ncontrols: {d['fp_controls']}/{d['control_count']}",
            ha="center",
            va="bottom",
        )
    ax2.set_ylim(0, max(1, summaries["tuning"]["false_alerts"] * 1.25))
    fig.suptitle("Detection — Bronze reconstructed, two sources, 122 (preliminary)")
    annotate(
        fig,
        "FP for scenario precision = control with an unmatched alert; incident unmatched alerts are counted on right.",
    )
    finish(fig, "02_detection_bronze_122.png")

    fig, ax = plt.subplots(figsize=(7.5, 4.5))
    names = [r["detector"] for r in rq1]
    vals = [float(r["alerts_per_24_scenario_hours"]) for r in rq1]
    ax.bar(names, vals, color=["#326ba8", "#d77828"])
    ax.set_ylim(0, 1)
    ax.set_ylabel("Alerts / 24 scenario-hours")
    for i, v in enumerate(vals):
        ax.text(i, v + 0.035, f"{v:g}", ha="center")
    ax.set_title("RQ1: legacy-132 capture eval controls (preliminary)")
    annotate(
        fig,
        "14 overlapping controls; 7 scenario-hours. Both zero: relative reduction is undefined; different detector signals.",
    )
    finish(fig, "03_rq1_legacy_controls.png")

    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(12, 5))
    names = list(dict.fromkeys(r["fault"].split("_", 1)[0] for r in rq2))
    x = np.arange(len(names))
    width = 0.34
    for j, (method, color) in enumerate(
        [("batch_D+1", "#777777"), ("pillar_baseline", "#326ba8")]
    ):
        vals = [
            next(
                r
                for r in rq2
                if r["fault"].startswith(f + "_") and r["method"] == method
            )
            for f in names
        ]
        off = (j - 0.5) * width
        ax.bar(
            x + off,
            [float(r["recall"]) * 100 for r in vals],
            width,
            label=method,
            color=color,
        )
        for i, r in enumerate(vals):
            if r["median_s"]:
                ax2.bar(
                    i + off,
                    float(r["median_s"]),
                    width,
                    color=color,
                    label=method if i == 0 else None,
                )
            else:
                ax2.text(
                    i + off,
                    22,
                    "N/A",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                    rotation=90,
                )
    ax.set_xticks(x, names)
    ax.set_ylim(0, 110)
    ax.set_ylabel("Recall (%)")
    ax.set_title("Detection")
    ax.legend(fontsize=8)
    ax2.set_xticks(x, names)
    ax2.set_yscale("log")
    ax2.set_ylim(15, 150000)
    ax2.set_ylabel("Median seconds (log scale)")
    ax2.set_title("MTTD on detected cases")
    fig.suptitle("RQ2: stream vs batch — synthetic BTC fixture")
    annotate(
        fig,
        "n=4 per fault/method; batch D+1 latency is simulated. N/A = no detected case, not zero latency.",
    )
    finish(fig, "04_rq2_synthetic.png")

    fig, axs = plt.subplots(1, 2, figsize=(11.8, 4.8), sharey=True)
    for ax, scope, title in zip(
        axs,
        ["capture_preliminary", "synthetic_BTC_fixture"],
        ["Legacy-132 capture (preliminary)", "Synthetic BTC fixture"],
    ):
        subset = [
            r
            for r in rq3
            if r["scope"] == scope
            and r["subset"] == "all_incidents"
            and r["status"] == "measured"
        ]
        xx = np.arange(len(subset))
        width = 0.24
        for j, (key, color) in enumerate(
            [("ac1", "#326ba8"), ("ac3", "#d77828"), ("avg5", "#3b9472")]
        ):
            ax.bar(
                xx + (j - 1) * width,
                [float(r[key]) for r in subset],
                width,
                label=key.upper(),
                color=color,
            )
        ax.set_xticks(xx, [r["method"] for r in subset])
        ax.set_ylim(0, 1.1)
        ax.set_title(title)
        ax.grid(axis="y", alpha=0.2)
    axs[0].set_ylabel("Score")
    axs[1].legend(fontsize=8)
    fig.suptitle("RQ3: RCA ranking — separate datasets, n=44 each")
    annotate(
        fig,
        "Legacy capture is oracle-anchored; missing methods and LLM are not run. Synthetic fixture is not real-capture evidence.",
    )
    finish(fig, "05_rq3_ranking.png")

    fig, axs = plt.subplots(1, 2, figsize=(12, 5), sharey=True)
    policies = ["none", "historical_bounds", "rule_threshold", "zscore_single"]
    y = np.arange(len(policies))
    h = 0.34
    for ax, key, title in [
        (axs[0], "recall", "Incident recall"),
        (axs[1], "pages_per_24_scenario_hours", "Control alerts / 24 scenario-hours"),
    ]:
        for off, scope, color in [
            (-h / 2, "tuning", "#326ba8"),
            (h / 2, "eval", "#d77828"),
        ]:
            for i, policy in enumerate(policies):
                item = next(
                    (
                        r
                        for r in routing
                        if r["split"] == scope and r["suppressed"] == policy
                    ),
                    None,
                )
                if item is not None:
                    ax.barh(
                        i + off,
                        float(item[key]),
                        h,
                        color=color,
                        label=scope if i == 0 else None,
                    )
                else:
                    ax.text(
                        0.02,
                        i + off,
                        "N/A",
                        transform=ax.get_yaxis_transform(),
                        va="center",
                        fontsize=8,
                        color="#777777",
                    )
        ax.set_yticks(y, policies)
        ax.invert_yaxis()
        ax.set_title(title)
        ax.grid(axis="x", alpha=0.2)
    axs[0].set_xlim(0, 1.05)
    axs[0].legend(fontsize=8)
    fig.suptitle("Routing suppression — legacy-132 capture (preliminary)")
    annotate(
        fig,
        "Post-processing suppression of detector alerts; not retrained detector ablation. Eval has only the available policies.",
    )
    finish(fig, "06_routing_suppression_legacy.png")

    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.6))
    x = np.array([int(r["symbols"]) for r in scale])
    ax.errorbar(
        x,
        [float(r["replay_eps_mean"]) for r in scale],
        yerr=[float(r["replay_eps_std"]) for r in scale],
        fmt="o-",
        capsize=4,
        color="#326ba8",
    )
    ax.set_xscale("log")
    ax.set_xticks(x, [str(v) for v in x])
    ax.set_xlabel("Symbols (log scale)")
    ax.set_ylabel("Replay events / second")
    ax.set_title("Replay throughput (mean ± SD)")
    ax.grid(alpha=0.2)
    ax2.errorbar(
        x,
        [float(r["processing_s_per_data_minute_mean"]) for r in scale],
        yerr=[float(r["processing_s_per_data_minute_std"]) for r in scale],
        fmt="o-",
        capsize=4,
        color="#d77828",
    )
    ax2.set_xscale("log")
    ax2.set_xticks(x, [str(v) for v in x])
    ax2.set_xlabel("Symbols (log scale)")
    ax2.set_ylabel("Seconds / data minute")
    ax2.set_title("Processing time (mean ± SD)")
    ax2.grid(alpha=0.2)
    fig.suptitle("Scalability — PR #35 Bronze-derived replay (preliminary)")
    fig.subplots_adjust(bottom=0.23)
    annotate(
        fig,
        "Three runs per point; 100 and 500 symbols include synthetic symbol expansion. SD is not a confidence interval.",
    )
    finish(fig, "07_scalability_pr35.png")
    print("Output:", OUT)
    for p in sorted(OUT.iterdir()):
        print(p.name, p.stat().st_size)


if __name__ == "__main__":
    main()
