
import gc
import time
import copy

from mttd_series import (
    load_series,
    load_plan,
    materialize_series,
    PAYLOAD_KEYS,
)

from observability.detectors.features import ContractChecker

t0 = time.perf_counter()

groups = load_series()

print("Loaded groups:", len(groups))
print("Loaded events:", sum(map(len, groups.values())))

checker = ContractChecker()

for n in [10, 100, 500]:

    plan = load_plan(n)

    checked = 0
    valid = 0
    invalid = 0

    print(f"\n=== {n} SYMBOLS ===")

    for entry in plan:

        originals = groups[entry["template"]]

        original_first = copy.deepcopy(originals[0])

        records = materialize_series(entry, groups)

        assert len(records) == entry["records"]

        # Kiem tra dau, giua va cuoi moi series
        indices = {
            0,
            len(records) // 2,
            len(records) - 1
        }

        for i in indices:

            rec = records[i]
            orig = originals[i]

            assert rec["source"] == entry["source"]

            assert (
                rec["symbol_native"]
                == entry["symbol_native"]
            )

            assert rec["sequence"] == orig["sequence"]
            assert rec["event_time"] == orig["event_time"]
            assert rec["ingest_time"] == orig["ingest_time"]

            if entry["is_synthetic"]:

                key = PAYLOAD_KEYS[rec["source"]]

                assert rec["payload"][key] == rec["symbol_native"]

                assert "is_synthetic" not in rec["transport"]

                assert rec["event_id"] == (
                    f"{rec['source']}:"
                    f"{rec['symbol_native']}:"
                    f"{rec['sequence']}"
                )

            for field in ["p", "q", "price", "size"]:

                if field in orig["payload"]:

                    assert (
                        rec["payload"][field]
                        == orig["payload"][field]
                    )

            checked += 1

            if checker.is_valid(rec):
                valid += 1
            else:
                invalid += 1

        assert originals[0] == original_first

        del records

    gc.collect()

    print("Sampled events:", checked)
    print("Valid:", valid)
    print("Invalid:", invalid)

    assert invalid == 0

    print("SERIES VALIDATION: PASS")

print("\nElapsed seconds:", round(time.perf_counter() - t0, 2))

print("ALL SERIES TESTS: PASS")
