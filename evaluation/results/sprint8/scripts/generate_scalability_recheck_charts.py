
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt

ROOT = Path(
    "/content/finobs-data/results/sprint8_recheck"
)

OUT = ROOT / "charts"
OUT.mkdir(parents=True, exist_ok=True)

data = json.loads(
    (ROOT / "scalability_summary.json").read_text()
)

labels = [str(r["symbols"]) for r in data]
x = list(range(len(labels)))

def save(fig, name):
    fig.tight_layout()
    fig.savefig(
        OUT / name,
        dpi=200,
        bbox_inches="tight"
    )
    plt.close(fig)
    print("SAVED:", name)

# 01 - Replay throughput

fig, ax = plt.subplots(figsize=(8, 5))

ax.bar(
    labels,
    [r["replay_eps"]["mean"] for r in data],
    yerr=[r["replay_eps"]["std"] for r in data],
    capsize=5,
    color="#2563eb"
)

ax.set_title("Replay throughput (mean ± SD, n=3)")
ax.set_xlabel("Number of symbols")
ax.set_ylabel("Events/s")
ax.set_ylim(bottom=0)
ax.grid(axis="y", alpha=0.25)

save(fig, "01_replay_throughput.png")

# 02 - Processing time

fig, ax = plt.subplots(figsize=(8, 5))

metric = "processing_s_per_data_minute"

ax.bar(
    labels,
    [r[metric]["mean"] for r in data],
    yerr=[r[metric]["std"] for r in data],
    capsize=5,
    color="#2563eb"
)

ax.axhline(
    60,
    linestyle="--",
    color="#dc2626",
    label="60-second processing budget"
)

ax.set_title("Feature and detector processing time")
ax.set_xlabel("Number of symbols")
ax.set_ylabel("Seconds per data minute")
ax.set_ylim(0, 66)
ax.legend()
ax.grid(axis="y", alpha=0.25)

save(fig, "02_processing_time.png")

# 03 - Peak traced memory

fig, ax = plt.subplots(figsize=(8, 5))

width = 0.35

ax.bar(
    [i - width / 2 for i in x],
    [r["replay_peak_ram_mb"]["mean"] for r in data],
    width,
    label="Replay",
    color="#2563eb"
)

ax.bar(
    [i + width / 2 for i in x],
    [r["detector_peak_ram_mb"]["mean"] for r in data],
    width,
    label="Feature + detector",
    color="#f59e0b"
)

ax.set_xticks(x, labels)
ax.set_title("Peak traced memory (mean, n=3)")
ax.set_xlabel("Number of symbols")
ax.set_ylabel("Traced memory (MB)")
ax.legend()
ax.grid(axis="y", alpha=0.25)

save(fig, "03_peak_memory.png")

assert len(list(OUT.glob("*.png"))) == 3

print("\nCHART GENERATION: PASS")
