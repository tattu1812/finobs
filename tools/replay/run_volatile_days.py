"""Multi-day historical replay orchestrator."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path
from contextlib import ExitStack

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from infra.replay.historical import (  # noqa: E402
    iter_raw_file,
    merge_sources,
    reorder,
    replay_stream,
)
from infra.replay.replayer import (  # noqa: E402
    iter_official_csv_records,
    JsonlSink,
    _parse_speed,
    validate_namespace,
)


def verify_archive(path):
    """Verify Binance archive against its published checksum."""
    import hashlib

    checksum_path = path.with_name(
        path.name + ".CHECKSUM"
    )

    if not checksum_path.is_file():
        raise FileNotFoundError(checksum_path)

    expected = None

    for line in checksum_path.read_text(
        encoding="utf-8"
    ).splitlines():
        parts = line.split()

        if len(parts) == 1 and len(parts[0]) == 64:
            expected = parts[0].lower()
            break

        if len(parts) >= 2:
            if parts[1].lstrip("*") == path.name:
                expected = parts[0].lower()
                break

    if expected is None:
        raise ValueError(f"Missing checksum for {path}")

    digest = hashlib.sha256()

    with path.open("rb") as fh:
        while chunk := fh.read(1 << 20):
            digest.update(chunk)

    actual = digest.hexdigest()

    if actual != expected:
        raise ValueError(f"Checksum mismatch: {path}")

    return actual


def filter_day(records, day, source):
    for record in records:
        if record["source"] != source:
            raise ValueError(
                f"Unexpected source: {record['source']}"
            )

        if record["event_time"][:10] == day:
            yield record


def run_day(args, day):
    binance_dir = Path(args.binance_dir) / day
    coinbase_dir = Path(args.coinbase_dir) / day

    binance_files = [
        (
            symbol,
            binance_dir / f"{symbol}-trades-{day}.zip",
        )
        for symbol in args.symbols.split(",")
    ]

    for _, path in binance_files:
        if not path.is_file():
            raise FileNotFoundError(path)

    coinbase_files = sorted(
        coinbase_dir.rglob("*.jsonl")
    ) + sorted(
        coinbase_dir.rglob("*.jsonl.gz")
    )

    coinbase_files = [
        p for p in coinbase_files
        if "_ops" not in p.parts
    ]

    if not coinbase_files and not args.binance_only:
        raise FileNotFoundError(
            f"Missing Coinbase historical data: {day}"
        )

    archive_checksums = {
        str(path): verify_archive(path)
        for _, path in binance_files
    }

    streams = []

    for symbol, path in binance_files:
        streams.append(
            filter_day(
                iter_official_csv_records(path, symbol),
                day,
                "binance",
            )
        )

    # File raw của producer theo THỨ TỰ ĐẾN, không theo event_time: sắp lại bằng bộ đệm có giới
    # hạn; bản trễ hơn bộ đệm (Coinbase gửi lại trade cũ khi kết nối lại) bị bỏ và được đếm.
    max_delay_s = float(getattr(args, "max_delay_s", 60.0))
    reorder_stats: dict[str, dict] = {}
    kraken_dir = getattr(args, "kraken_dir", None)
    kraken_files = []
    if kraken_dir and (Path(kraken_dir) / day).is_dir():
        kraken_files = [p for p in sorted((Path(kraken_dir) / day).rglob("*.jsonl*")) if "_ops" not in p.parts]

    for source, paths in (("coinbase", coinbase_files), ("kraken", kraken_files)):
        for path in paths:
            stats = reorder_stats.setdefault(str(path), {})
            streams.append(
                reorder(
                    filter_day(iter_raw_file(path), day, source),
                    max_delay_s=max_delay_s,
                    stats=stats,
                )
            )

    out_dir = Path(args.out) / day
    out_dir.mkdir(parents=True, exist_ok=True)

    with ExitStack() as stack:
        sink = None

        if args.write_events:
            output = out_dir / "events.jsonl"

            if output.exists():
                raise FileExistsError(output)

            sink = JsonlSink(output)
            stack.callback(sink.close)

        result = replay_stream(
            merge_sources(*streams),
            namespace=args.namespace,
            speed=_parse_speed(args.speed),
            sink=sink,
        )

    if not result["source_counts"].get("binance"):
        raise ValueError(f"No Binance events: {day}")

    if not args.binance_only:
        if not result["source_counts"].get("coinbase"):
            raise ValueError(f"No Coinbase events: {day}")

    result["binance_checksums"] = archive_checksums
    result["checksum_verified"] = True
    result["date"] = day
    result["dry_run"] = not args.write_events
    result["binance_only_mode"] = args.binance_only
    result["binance_files"] = [
        str(path) for _, path in binance_files
    ]
    result["coinbase_files"] = [
        str(path) for path in coinbase_files
    ]
    result["kraken_files"] = [str(path) for path in kraken_files]
    result["reorder_max_delay_s"] = max_delay_s
    result["reorder"] = reorder_stats
    result["late_dropped_total"] = sum(st.get("late_dropped", 0) for st in reorder_stats.values())
    result["volatile_day_verified"] = False
    result["binance_metadata_reconstructed"] = True

    (out_dir / "metrics.json").write_text(
        json.dumps(result, indent=2),
        encoding="utf-8",
    )

    return result


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--dates", required=True)
    parser.add_argument("--symbols", default="BTCUSDT")
    parser.add_argument("--speed", default="max")
    parser.add_argument("--namespace", default="replay_s6")

    parser.add_argument(
        "--binance-dir",
        default="data/historical/binance",
    )
    parser.add_argument(
        "--coinbase-dir",
        default="data/historical/coinbase",
    )
    parser.add_argument(
        "--kraken-dir",
        default="data/historical/kraken",
        help="tuỳ chọn: file raw Kraken theo ngày (bỏ qua nếu không có)",
    )
    parser.add_argument(
        "--max-delay-s",
        type=float,
        default=60.0,
        help="bộ đệm sắp lại file raw theo event_time; bản trễ hơn bị bỏ và đếm",
    )
    parser.add_argument(
        "--out",
        default="bench/historical_replay/runs",
    )

    parser.add_argument(
        "--binance-only",
        action="store_true",
    )
    parser.add_argument(
        "--write-events",
        action="store_true",
    )

    args = parser.parse_args()
    validate_namespace(args.namespace)

    days = sorted({
        date.fromisoformat(d.strip()).isoformat()
        for d in args.dates.split(",")
    })

    results = []

    for day in days:
        print(f"[REPLAY] {day}", flush=True)

        result = run_day(args, day)
        results.append(result)

        print(json.dumps(result, indent=2))

    summary = {
        "dates": days,
        "days_completed": len(results),
        "total_events": sum(
            r["emitted_events"] for r in results
        ),
        "acceptance_verified": False,
        "results": results,
    }

    output = Path(args.out) / "summary.json"

    output.write_text(
        json.dumps(summary, indent=2),
        encoding="utf-8",
    )

    print(f"[SUMMARY] {output}")


if __name__ == "__main__":
    main()
