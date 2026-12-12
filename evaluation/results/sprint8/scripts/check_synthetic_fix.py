
import copy
import gzip
import json
from pathlib import Path
from collections import Counter

from infra.replay.replayer import _expand_symbols
from observability.detectors.features import ContractChecker

PATH = Path(
    "/content/finobs-data/mttd/real_trades_60min.jsonl.gz"
)

samples = {}

with gzip.open(PATH, "rt") as f:
    for line in f:
        rec = json.loads(line)
        samples.setdefault(rec["symbol_native"], rec)

        if len(samples) == 20:
            break

assert len(samples) == 20

records = list(samples.values())

expanded, synth_count = _expand_symbols(
    records, 100, seed=6
)

checker = ContractChecker()

payload_keys = {
    "binance": "s",
    "coinbase": "product_id",
    "kraken": "symbol",
    "vnstock": "symbol"
}

counts = Counter()
failures = []

for rec in expanded:

    if not rec["transport"].get("is_synthetic"):
        continue

    original = copy.deepcopy(rec)

    # A: Chi sua payload
    a = copy.deepcopy(rec)
    key = payload_keys[a["source"]]
    a["payload"][key] = a["symbol_native"]

    counts["payload_only_valid"] += checker.is_valid(a)

    # B: Chi bo synthetic marker
    b = copy.deepcopy(rec)
    b["transport"].pop("is_synthetic", None)

    counts["marker_only_valid"] += checker.is_valid(b)

    # C: Sua ca hai
    c = copy.deepcopy(rec)
    c["payload"][key] = c["symbol_native"]
    c["transport"].pop("is_synthetic", None)

    valid = checker.is_valid(c)

    counts["both_fixed_valid"] += valid
    counts["both_fixed_invalid"] += not valid

    if not valid:
        failures.append(c["event_id"])

    assert rec == original

    assert c["sequence"] == rec["sequence"]
    assert c["event_time"] == rec["event_time"]
    assert c["ingest_time"] == rec["ingest_time"]

    for field in ["p", "q", "price", "size"]:
        if field in rec["payload"]:
            assert c["payload"][field] == rec["payload"][field]

print("Synthetic events:", synth_count)

for key, value in counts.items():
    print(f"{key}: {value}")

print("Failures:", failures[:5])

assert counts["both_fixed_valid"] == synth_count
assert counts["both_fixed_invalid"] == 0

print("SYNTHETIC CONTRACT FIX: PASS")
