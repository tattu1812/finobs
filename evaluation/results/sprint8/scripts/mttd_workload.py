
import gzip
import json
import random
from collections import Counter
from pathlib import Path

DATA = Path(
    "/content/finobs-data/mttd/real_trades_60min.jsonl.gz"
)

OUT = Path(
    "/content/finobs-data/results/sprint8/mttd"
)

OUT.mkdir(parents=True, exist_ok=True)

SEED = 6

CORE_SYMBOLS = {
    "binance:BTCUSDT",
    "binance:ETHUSDT",
    "binance:SOLUSDT",
    "binance:XRPUSDT",
    "binance:DOGEUSDT",
    "coinbase:BTC-USD",
    "coinbase:ETH-USD",
    "coinbase:SOL-USD",
    "coinbase:XRP-USD",
    "coinbase:DOGE-USD",
}

counts = Counter()

with gzip.open(DATA, "rt") as f:
    for line in f:
        rec = json.loads(line)

        key = (
            f"{rec['source']}:"
            f"{rec['symbol_native']}"
        )

        counts[key] += 1

assert len(counts) == 20
assert sum(counts.values()) == 758535
assert CORE_SYMBOLS <= set(counts)

base_symbols = sorted(counts)

rng = random.Random(SEED)
rng.shuffle(base_symbols)

plans = {}

for n in [10, 100, 500]:

    selected = (
        sorted(CORE_SYMBOLS)
        if n == 10
        else sorted(counts)
    )

    plan = []

    for key in selected:
        source, native = key.split(":", 1)

        plan.append({
            "source": source,
            "symbol_native": native,
            "template": key,
            "is_synthetic": False,
            "records": counts[key],
        })

    synth_count = n - len(selected)

    for i in range(1, synth_count + 1):

        template = base_symbols[
            (i - 1) % len(base_symbols)
        ]

        source, _ = template.split(":", 1)

        native = (
            f"SYNTH{i:03d}USDT"
            if source == "binance"
            else f"SYNTH{i:03d}-USD"
        )

        canonical = (
            f"SYNTH{i:03d}-USDT"
            if source == "binance"
            else f"SYNTH{i:03d}-USD"
        )

        plan.append({
            "source": source,
            "symbol_native": native,
            "symbol_canonical": canonical,
            "template": template,
            "is_synthetic": True,
            "records": counts[template],
        })

    identities = {
        (p["source"], p["symbol_native"])
        for p in plan
    }

    assert len(plan) == n
    assert len(identities) == n

    total = sum(p["records"] for p in plan)

    synthetic_events = sum(
        p["records"] for p in plan
        if p["is_synthetic"]
    )

    print(f"\n=== {n} SYMBOLS ===")
    print("Real symbols:", len(selected))
    print("Synthetic symbols:", synth_count)
    print("Total events:", f"{total:,}")
    print("Synthetic events:", f"{synthetic_events:,}")
    print("Unique identities:", len(identities))
    print("Workload plan: PASS")

    plans[str(n)] = {
        "symbols": n,
        "real_symbols": len(selected),
        "synthetic_symbols": synth_count,
        "total_events": total,
        "synthetic_events": synthetic_events,
        "plan": plan,
    }

# Kiem tra workload long nhau
identities_by_scale = {
    n: {
        (p["source"], p["symbol_native"])
        for p in plans[str(n)]["plan"]
    }
    for n in [10, 100, 500]
}

assert (
    identities_by_scale[10]
    <= identities_by_scale[100]
    <= identities_by_scale[500]
)

print("\nNested workloads: PASS")

path = OUT / "workload_plan.json"

path.write_text(
    json.dumps(
        {"seed": SEED, "workloads": plans},
        indent=2
    )
)

print("Saved:", path)
print("WORKLOAD PLANNING: PASS")
