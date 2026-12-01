"""Memory-efficient historical replay for Sprint 6.

Hai loại input:
  - CSV chính thức Binance: đã sắp theo (event_time, trade id) -> ``checked_order`` kiểm chặt.
  - File raw của producer: theo THỨ TỰ ĐẾN, không theo event_time. Đo trên dữ liệu thật 25/11:
    Coinbase gửi lại trade cũ khi kết nối lại (trễ tới ~2,5 ngày, >9 500 bản trễ > 5 phút), Binance
    có ~8 300 bản lệch tới ~50 phút khi hai tiến trình producer chạy chồng. Dùng ``reorder`` (bộ đệm
    sắp lại có giới hạn) trước khi trộn; bản trễ hơn giới hạn bị bỏ và ĐẾM trong ``stats``.
"""

from __future__ import annotations

import gzip
import heapq
import json
import math
import time
from collections import Counter
from datetime import timedelta
from pathlib import Path
from typing import Iterable

from infra.replay.replayer import (
    DryRunSink,
    ReplaySink,
    _parse_iso,
    topic_for_replay,
    validate_namespace,
)


SUPPORTED_SOURCES = frozenset({"binance", "coinbase", "kraken", "vnstock"})


def event_key(record: dict) -> tuple:
    # vnstock có thể không có sequence: coi như 0 thay vì ném lỗi
    return (
        record["event_time"],
        int(record.get("sequence") or 0),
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


def reorder(
    records: Iterable[dict],
    max_delay_s: float = 60.0,
    stats: dict | None = None,
) -> Iterable[dict]:
    """Sắp lại luồng theo event_time với bộ đệm ``max_delay_s`` giây (bộ nhớ có giới hạn).

    Bản ghi được phát khi event_time của nó cũ hơn event_time mới nhất đã thấy quá ``max_delay_s``.
    Bản ghi đến sau khi mốc của nó đã được phát (trễ hơn bộ đệm) KHÔNG thể phát đúng thứ tự: bị bỏ
    và đếm vào ``stats["late_dropped"]`` (``stats["max_late_s"]`` = độ trễ lớn nhất gặp)."""
    if max_delay_s < 0 or not math.isfinite(max_delay_s):
        raise ValueError("max_delay_s phải là số >= 0")
    stats = stats if stats is not None else {}
    stats.setdefault("late_dropped", 0)
    stats.setdefault("max_late_s", 0.0)
    stats.setdefault("reordered_in", 0)
    window = timedelta(seconds=max_delay_s)
    heap: list[tuple] = []
    newest = None
    emitted_key = None
    counter = 0
    for record in records:
        stats["reordered_in"] += 1
        key = event_key(record)
        current = _parse_iso(record["event_time"])
        if emitted_key is not None and key < emitted_key:
            late = (_parse_iso(emitted_key[0]) - current).total_seconds()
            stats["late_dropped"] += 1
            stats["max_late_s"] = max(stats["max_late_s"], round(late, 3))
            continue
        counter += 1
        heapq.heappush(heap, (key, counter, record))
        if newest is None or current > newest:
            newest = current
        while heap and _parse_iso(heap[0][0][0]) <= newest - window:
            emitted_key, _, rec = heapq.heappop(heap)
            yield rec
    while heap:
        emitted_key, _, rec = heapq.heappop(heap)
        yield rec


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

        if source not in SUPPORTED_SOURCES:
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
