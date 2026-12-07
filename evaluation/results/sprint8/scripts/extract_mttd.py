
import json
import tarfile
import shutil
import time
from pathlib import Path

ARCHIVE = Path(
    "/content/drive/MyDrive/"
    "bronze_snapshot_20261207.tgz"
)

ROOT = Path("/content/finobs-data/mttd")
OUT = ROOT / "parquet"

selection = json.loads(
    (ROOT / "selection.json").read_text()
)

wanted = {
    r["path"]: r["size_bytes"]
    for r in selection["candidate_files"]
}

assert ARCHIVE.is_file()
assert len(wanted) == 94

found = set()
total_bytes = 0
t0 = time.perf_counter()

with tarfile.open(ARCHIVE, "r|gz") as tar:

    for member in tar:

        name = member.name.removeprefix("./")

        if name not in wanted:
            continue

        assert member.isfile()
        assert member.size == wanted[name]

        dest = OUT / name
        dest.parent.mkdir(
            parents=True, exist_ok=True
        )

        with tar.extractfile(member) as src:
            with dest.open("wb") as dst:
                shutil.copyfileobj(src, dst)

        assert dest.stat().st_size == wanted[name]

        found.add(name)
        total_bytes += member.size

        if len(found) % 10 == 0:
            print(
                f"Extracted: {len(found)}/{len(wanted)}",
                flush=True
            )

        if len(found) == len(wanted):
            break

missing = set(wanted) - found

print("Extracted files:", len(found))
print("Missing files:", len(missing))
print("Total bytes:", total_bytes)
print("Elapsed seconds:", round(
    time.perf_counter() - t0, 2
))

assert not missing
assert total_bytes == sum(wanted.values())

print("MTTD EXTRACTION: PASS")
