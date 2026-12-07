
import json
import statistics
from pathlib import Path

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np

ROOT = Path("/content/finobs-data/results/sprint8")
OUT = ROOT / "charts"
OUT.mkdir(parents=True, exist_ok=True)


def load(name):
    return json.loads((ROOT / name).read_text())


scalability = load("scalability_summary.json")
sketch = load("sketch_vs_exact.json")
mttd = load("mttd/evaluation/mttd_results.json")
root_cause = load("mttd/ft06_root_cause.json")

symbols = [10, 100, 500]
x = np.arange(len(symbols))

plt.rcParams.update({
    "figure.figsize": (9, 5),
    "font.size": 11,
    "axes.grid": True,
    "axes.axisbelow": True,
    "grid.alpha": 0.2,
})


def save(name):
    plt.tight_layout()
    plt.savefig(
        OUT / name,
        dpi=200,
        bbox_inches="tight",
        facecolor="white",
    )
    plt.close()
    print("SAVED:", name)


def setup(title, ylabel):
    plt.title(title, fontweight="bold")
    plt.ylabel(ylabel)
    plt.xlabel("Number of symbols")
    plt.xticks(x, symbols)


def bars(values, title, ylabel, filename,
         errors=None, budget=None):

    plt.figure()

    rects = plt.bar(
        x, values,
        yerr=errors,
        capsize=5 if errors is not None else 0,
    )

    plt.bar_label(rects, fmt="%.2f", padding=4)

    if budget is not None:
        plt.axhline(
            budget,
            linestyle="--",
            label=f"Budget: {budget}",
        )
        plt.legend()

    setup(title, ylabel)
    plt.margins(y=0.15)
    save(filename)


def grouped(a, b, labels, title, ylabel,
            filename, log=False):

    plt.figure()

    width = 0.34

    plt.bar(
        x - width / 2,
        a,
        width,
        label=labels[0],
    )

    plt.bar(
        x + width / 2,
        b,
        width,
        label=labels[1],
    )

    if log:
        plt.yscale("log")

    setup(title, ylabel)
    plt.legend()
    save(filename)


# 01. Replay throughput
bars(
    [r["replay_eps"]["mean"] for r in scalability],
    "Replay throughput (mean +/- SD, n=3)",
    "Events per second",
    "01_replay_throughput.png",
    errors=[
        r["replay_eps"]["std"] for r in scalability
    ],
)


# 02. Processing time
bars(
    [
        r["processing_s_per_data_minute"]["mean"]
        for r in scalability
    ],
    "Processing time per data minute (n=3)",
    "Seconds per data minute",
    "02_processing_time.png",
    errors=[
        r["processing_s_per_data_minute"]["std"]
        for r in scalability
    ],
    budget=60,
)


# 03. Peak memory
grouped(
    [
        r["replay_peak_ram_mb"]["mean"]
        for r in scalability
    ],
    [
        r["detector_peak_ram_mb"]["mean"]
        for r in scalability
    ],
    ["Replay", "Features + detectors"],
    "Traced peak memory by workload",
    "Reported peak memory (MB)",
    "03_peak_memory.png",
)


# 04. KLL runtime
grouped(
    [r["kll"]["exact"]["mean_seconds"] for r in sketch],
    [r["kll"]["sketch"]["mean_seconds"] for r in sketch],
    ["Exact", "KLL"],
    "KLL vs Exact: mean runtime (n=3)",
    "Seconds (log scale)",
    "04_kll_runtime.png",
    log=True,
)


# 05. KLL memory
grouped(
    [r["kll"]["exact"]["peak_memory_kib"] for r in sketch],
    [r["kll"]["sketch"]["peak_memory_kib"] for r in sketch],
    ["Exact", "KLL"],
    "KLL vs Exact: traced peak memory",
    "Memory (KiB)",
    "05_kll_memory.png",
)


# 06. KLL quantile error
fig, axes = plt.subplots(1, 2, figsize=(12, 5))

for ax, field in zip(axes, ["price", "size"]):

    for q in ["p50", "p95", "p99"]:

        values = [
            r["kll"]["accuracy"][f"{field}_{q}"]
            ["mean_error_percent"]
            for r in sketch
        ]

        ax.plot(x, values, marker="o", label=q.upper())

    ax.set_title(f"{field.title()} quantiles")
    ax.set_xticks(x, symbols)
    ax.set_xlabel("Number of symbols")
    ax.set_ylabel("Mean absolute relative error (%)")
    ax.legend()

fig.suptitle("KLL quantile accuracy", fontweight="bold")

save("06_kll_quantile_error.png")


# 07. HLL runtime
grouped(
    [r["hll"]["exact"]["mean_seconds"] for r in sketch],
    [r["hll"]["sketch"]["mean_seconds"] for r in sketch],
    ["Exact", "HLL"],
    "HLL vs Exact: mean runtime (n=3)",
    "Seconds (log scale)",
    "07_hll_runtime.png",
    log=True,
)


# 08. HLL memory
grouped(
    [r["hll"]["exact"]["peak_memory_kib"] for r in sketch],
    [r["hll"]["sketch"]["peak_memory_kib"] for r in sketch],
    ["Exact", "HLL"],
    "HLL vs Exact: traced peak memory",
    "Memory (KiB)",
    "08_hll_memory.png",
)


# 09. HLL accuracy
grouped(
    [
        r["hll"]["accuracy"]["mean_error_percent"]
        for r in sketch
    ],
    [
        r["hll"]["accuracy"]["max_error_percent"]
        for r in sketch
    ],
    ["Mean error", "Maximum error"],
    "HLL cardinality relative error",
    "Absolute relative error (%)",
    "09_hll_cardinality_error.png",
)


# 10. MTTD
plt.figure()

for i, scenario in enumerate(["FT02", "FT03", "FT06"]):

    offset = (i - 1) * 0.22

    rows = [
        next(
            r for r in mttd
            if r["symbols"] == n
            and r["scenario"] == scenario
        )
        for n in symbols
    ]

    values = [
        r["control_adjusted"]["mttd_seconds"]
        for r in rows
    ]

    detected = [
        j for j, v in enumerate(values)
        if v is not None
    ]

    if detected:
        plt.bar(
            x[detected] + offset,
            [values[j] for j in detected],
            width=0.20,
            label=scenario,
        )

    for j, v in enumerate(values):
        if v is None:
            plt.text(
                x[j] + offset,
                5,
                "MISS",
                ha="center",
                rotation=90,
                fontsize=9,
            )

plt.axhline(120, linestyle="--", label="SLA: 120s")
plt.ylim(0, 145)

setup(
    "Control-adjusted MTTD (FT06 missed)",
    "Detection delay (seconds)",
)

plt.legend()
save("10_mttd_by_fault.png")


# 11. Recall comparison
legacy = []
adjusted = []

for n in symbols:

    rows = [
        r for r in mttd
        if r["symbols"] == n
        and r["scenario"] != "control"
    ]

    legacy.append(
        100 * sum(r["legacy"]["detected"] for r in rows)
        / len(rows)
    )

    adjusted.append(
        100 * sum(
            r["control_adjusted"]["detected"]
            for r in rows
        ) / len(rows)
    )

grouped(
    legacy,
    adjusted,
    ["Legacy", "Control-adjusted"],
    "Detection recall by matching method",
    "Recall (%)",
    "11_recall_comparison.png",
)


# 12. Detector runtime
bars(
    [
        statistics.mean(
            r["detector_elapsed_s"]
            for r in mttd
            if r["symbols"] == n
        )
        for n in symbols
    ],
    "Mean detector runtime across four scenarios",
    "Seconds (cached observations)",
    "12_detector_runtime.png",
)


# 13. Background alerts
bars(
    [
        next(
            r["total_alerts"]
            for r in mttd
            if r["symbols"] == n
            and r["scenario"] == "control"
        )
        for n in symbols
    ],
    "Background alerts in control scenarios",
    "Alert count",
    "13_control_alerts.png",
)


# 14. FT06 root cause
plt.figure(figsize=(10, 5))

checks = root_cause["checks"]

times = [r["ts"][11:16] for r in checks]

plt.axhspan(
    root_cause["lower_bound"],
    root_cause["upper_bound"],
    alpha=0.12,
    label="Accepted historical range",
)

plt.axhline(
    root_cause["lower_bound"],
    linestyle="--",
    label="Lower bound",
)

plt.axhline(
    root_cause["upper_bound"],
    linestyle="--",
    label="Upper bound",
)

plt.plot(
    times,
    [r["before"] for r in checks],
    marker="o",
    label="Baseline",
)

plt.plot(
    times,
    [r["after"] for r in checks],
    marker="s",
    label="Injected FT06",
)

plt.axhline(0, linestyle=":")

plt.title(
    "FT06: injected delays remain inside historical bounds",
    fontweight="bold",
)

plt.xlabel("Observation time (UTC)")
plt.ylabel("Ingest delay p95 (ms)")
plt.legend(loc="upper right")

save("14_ft06_root_cause.png")


assert len(list(OUT.glob("*.png"))) == 14

print("\nCHART GENERATION: PASS")
