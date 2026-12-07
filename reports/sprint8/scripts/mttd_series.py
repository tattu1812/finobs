
import gzip
import json

from pathlib import Path
from collections import defaultdict

DATA = Path(
    "/content/finobs-data/mttd/real_trades_60min.jsonl.gz"
)

PLAN = Path(
    "/content/finobs-data/results/sprint8/mttd/workload_plan.json"
)

PAYLOAD_KEYS = {
    "binance": "s",
    "coinbase": "product_id",
    "kraken": "symbol",
    "vnstock": "symbol",
}


def load_series():
    groups = defaultdict(list)

    with gzip.open(DATA, "rt") as f:
        for line in f:
            rec = json.loads(line)

            key = (
                f"{rec['source']}:"
                f"{rec['symbol_native']}"
            )

            groups[key].append(rec)

    assert len(groups) == 20
    assert sum(map(len, groups.values())) == 758535

    return dict(groups)


def load_plan(n):
    data = json.loads(PLAN.read_text())
    return data["workloads"][str(n)]["plan"]


def materialize_series(entry, groups):

    originals = groups[entry["template"]]

    if not entry["is_synthetic"]:
        return originals

    result = []

    source = entry["source"]
    native = entry["symbol_native"]
    canonical = entry["symbol_canonical"]

    payload_key = PAYLOAD_KEYS[source]

    for orig in originals:

        assert orig["source"] == source

        # Copy cac truong se thay doi
        rec = dict(orig)

        rec["payload"] = dict(orig["payload"])
        rec["transport"] = dict(orig["transport"])

        rec["symbol_native"] = native
        rec["symbol_canonical"] = canonical

        rec["event_id"] = (
            f"{source}:{native}:{rec['sequence']}"
        )

        # Dong bo payload voi envelope
        rec["payload"][payload_key] = native

        # Khong dua marker ngoai schema vao detector
        rec["transport"].pop("is_synthetic", None)

        result.append(rec)

    assert len(result) == entry["records"]

    return result
