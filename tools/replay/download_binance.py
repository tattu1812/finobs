"""Download verified Binance historical trades for replay."""

import argparse
import json
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0, str(ROOT / "platform" / "batch")
)

from binance_official import (  # noqa: E402
    fetch_verified,
    file_name,
    file_url,
    verify,
)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--dates", required=True)
    parser.add_argument("--symbols", default="BTCUSDT")
    parser.add_argument(
        "--out",
        default="data/historical/binance",
    )

    args = parser.parse_args()

    days = [
        date.fromisoformat(value.strip())
        for value in args.dates.split(",")
    ]

    symbols = [
        value.strip().upper()
        for value in args.symbols.split(",")
    ]

    manifest = []

    for day in days:
        for symbol in symbols:
            workdir = Path(args.out) / day.isoformat()
            workdir.mkdir(parents=True, exist_ok=True)

            name = file_name(symbol, day)
            zip_path = workdir / name
            checksum_path = workdir / f"{name}.CHECKSUM"

            print(f"[DOWNLOAD] {symbol} {day}", flush=True)

            if zip_path.exists() and checksum_path.exists():
                checksum = verify(zip_path, checksum_path)
                print("[CACHE] Checksum verified", flush=True)
            else:
                zip_path, checksum = fetch_verified(
                    symbol, day, workdir
                )

            manifest.append({
                "source": "binance",
                "symbol": symbol,
                "date": day.isoformat(),
                "path": str(zip_path),
                "source_url": file_url(symbol, day),
                "sha256": checksum,
                "size_bytes": zip_path.stat().st_size,
                "checksum_verified": True,
            })

            print(
                f"[OK] {zip_path.name}: "
                f"{zip_path.stat().st_size / 1024**2:.2f} MB",
                flush=True,
            )

    output = Path(args.out) / "download_manifest.json"

    output.write_text(
        json.dumps(manifest, indent=2),
        encoding="utf-8",
    )

    print(f"[MANIFEST] {output}")


if __name__ == "__main__":
    main()
