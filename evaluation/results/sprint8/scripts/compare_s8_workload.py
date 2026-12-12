
import sys
import json
import hashlib

from pathlib import Path
from collections import Counter, defaultdict

sys.path.insert(0, "/content/finobs")

from infra.replay.replayer import (
    load_raw_records,
    _expand_symbols,
)

DATA = Path(
    "/content/finobs-data/benchmark/real_trades.jsonl.gz"
)

records = load_raw_records(DATA)
summary = []

for scale in (10, 100, 500):

    expanded, synth_count = _expand_symbols(
        records, scale, 6
    )

    groups = defaultdict(list)
    mismatches = 0

    for r in expanded:

        src = r["source"]
        payload = r["payload"]

        symbol_key = {
            "binance": "s",
            "coinbase": "product_id",
            "kraken": "symbol",
            "vnstock": "symbol",
        }[src]

        if payload.get(symbol_key) != r["symbol_native"]:
            mismatches += 1

        if r.get("transport", {}).get("is_snapshot"):
            continue

        if src == "binance":
            price = float(payload["p"])
            size = float(payload["q"])
        else:
            price = float(payload["price"])
            size = float(payload["size"])

        key = (
            src,
            r["symbol_canonical"],
            r["ingest_time"][:16],
        )

        groups[key].append(
            (price, size, r["sequence"])
        )

    digest = hashlib.sha256()

    for key in sorted(groups):
        digest.update(
            json.dumps(
                [key, groups[key]],
                separators=(",", ":"),
            ).encode()
        )

    result = {
        "scale": scale,
        "events": len(expanded),
        "distinct_native_symbols": len({
            r["symbol_native"] for r in expanded
        }),
        "synthetic_symbols": synth_count,
        "events_by_source": dict(
            Counter(r["source"] for r in expanded)
        ),
        "payload_symbol_mismatches": mismatches,
        "sketch_groups": len(groups),
        "sketch_input_sha256": digest.hexdigest(),
    }

    summary.append(result)

    print(json.dumps(result, indent=2), flush=True)

    del expanded, groups

out = Path(sys.argv[1])

out.write_text(
    json.dumps(summary, indent=2),
    encoding="utf-8",
)

print("\nSaved:", out)
