"""Memory-efficient historical replay for Sprint 6."""

from __future__ import annotations

import gzip
import heapq
import json
import math
import time
from collections import Counter
from pathlib import Path
from typing import Iterable

from infra.replay.replayer import (
    DryRunSink,
    ReplaySink,
    _parse_iso,
    topic_for_replay,
    validate_namespace,
)


def event_key(record: dict) -> tuple:
    return (
        record["event_time"],
        int(record["sequence"]),
        record["source"],
        record["event_id"],
    )


def iter_raw_file(path: Path) -> Iterable[dict]:
    """Read one raw JSONL or JSONL.GZ file."""
    path = Path(path)
    opener = gzip.open if path.suffix == ".gz" else open

    with opener(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                record = json.loads(line)

                if not isinstance(record, dict):
                    raise ValueError(f"Invalid record in {path}")

                yield record


def checked_order(
    records: Iterable[dict],
) -> Iterable[dict]:
    """Reject unsorted inputs rather than silently misorder."""
    previous = None

    for record in records:
        key = event_key(record)

        if previous is not None and key < previous:
            raise ValueError(
                f"Input is not sorted: {record['event_id']}"
            )

        previous = key
        yield record


def merge_sources(
    *sources: Iterable[dict],
) -> Iterable[dict]:
    """Merge chronologically sorted input streams."""
    return heapq.merge(
        *(checked_order(source) for source in sources),
        key=event_key,
    )


def replay_stream(
    records: Iterable[dict],
    namespace: str = "replay_s6",
    speed: float = 0.0,
    sink: ReplaySink | None = None,
    sleep_fn=time.sleep,
) -> dict:
    """Replay ordered records with bounded memory."""
    namespace = validate_namespace(namespace)

    if not math.isfinite(speed) or speed < 0:
        raise ValueError("Invalid replay speed")

    active_sink = sink if sink is not None else DryRunSink()

    counts = Counter()
    topics = set()

    first_event = None
    last_event = None
    previous_time = None

    started = time.perf_counter()
    cpu_started = time.process_time()

    for record in checked_order(records):
        source = record["source"]

        if source not in {"binance", "coinbase"}:
            raise ValueError(f"Unsupported source: {source}")

        current_time = _parse_iso(record["event_time"])

        if previous_time is not None and speed > 0:
            delta = (
                current_time - previous_time
            ).total_seconds()

            if delta > 0:
                sleep_fn(delta / speed)

        topic = topic_for_replay(namespace, source)

        active_sink.write(record, topic)

        counts[source] += 1
        topics.add(topic)

        if first_event is None:
            first_event = record["event_time"]

        last_event = record["event_time"]
        previous_time = current_time

    elapsed = max(time.perf_counter() - started, 1e-9)
    emitted = sum(counts.values())

    if emitted == 0:
        raise ValueError("No historical events found")

    return {
        "namespace": namespace,
        "target_topics": sorted(topics),
        "speed": "max" if speed == 0 else speed,
        "emitted_events": emitted,
        "source_counts": dict(counts),
        "first_event": first_event,
        "last_event": last_event,
        "elapsed_seconds": round(elapsed, 4),
        "throughput_eps": round(emitted / elapsed, 2),
        "cpu_seconds": round(
            time.process_time() - cpu_started, 4
        ),
    }
