"""Dựng metric theo phút từ bản ghi raw_event (OB, Sprint 6).

Cùng định nghĩa với collector chạy thật (``observability/collectors``): gom theo phút ĐẾN
(``ingest_time``), mỗi (nguồn, mã) một chuỗi, ``ts`` = CUỐI phút (thời điểm metric có thể được
tính), để MTTD không bao giờ "phát hiện trước khi lỗi xảy ra".

Metric sinh ra (đầu vào cho detector trong ``observability/detectors/suite.py``):

    trade_count_1m                   số trade (không tính bản ghi trùng) đến trong phút; 0 nếu feed im
    ingest_delay_p95_ms              p95 của ingest_time - event_time
    contract_violation_count_1m      số bản ghi vi phạm data contract (platform/contracts)
    null_price_count_1m              số bản ghi không có giá
    trade_id_duplicate_count_1m      event_id đã thấy trước đó
    trade_id_out_of_order_count_1m   trade ID đến muộn > 2 s so với lần đầu có ID lớn hơn (xem _trade_id_flags)
    trade_id_gap_missing_1m          số trade ID bị thiếu (trên tập ID đã sắp; đến muộn lấp được)
    last_live_trade_age_seconds      cuối phút trừ lần nhận gần nhất
    close_price                      giá của trade có event_time muộn nhất trong phút (đầu vào C1)

Dùng cho bench offline và cho người dùng muốn chạy detector trên một gói ngày đã export.
"""

from __future__ import annotations

import importlib.util
import math
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[2]
PRICE_KEYS = ("p", "price")
ID_KEYS = ("t", "trade_id", "id")
BUCKET = timedelta(minutes=1)


def parse_ts(text: str) -> datetime:
    return datetime.fromisoformat(str(text).replace("Z", "+00:00")).astimezone(timezone.utc)


def iso_ms(dt: datetime) -> str:
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def _floor_minute(dt: datetime) -> datetime:
    return dt.replace(second=0, microsecond=0)


class ContractChecker:
    """Kiểm contract bằng chính platform/contracts/validate.py (nạp theo đường dẫn để không đụng
    module ``validate`` khác trong repo)."""

    def __init__(self) -> None:
        path = ROOT / "platform" / "contracts" / "validate.py"
        spec = importlib.util.spec_from_file_location("finobs_contracts_validate", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        self._validators = mod.load_validators()
        self._by_source = mod.SCHEMA_BY_SOURCE
        self._fallback = mod.FALLBACK
        self._cross = mod.cross_checks

    def is_valid(self, record: dict) -> bool:
        validator = self._validators[self._by_source.get(record.get("source"), self._fallback)]
        return validator.is_valid(record) and not self._cross(record)


def record_price(rec: dict) -> float | None:
    payload = rec.get("payload") or {}
    for key in PRICE_KEYS:
        if key in payload:
            try:
                val = float(payload[key])
            except (TypeError, ValueError):
                return None
            return val if math.isfinite(val) and val > 0 else None
    return None


def record_trade_id(rec: dict) -> int | None:
    payload = rec.get("payload") or {}
    for key in ID_KEYS:
        if key in payload:
            try:
                return int(payload[key])
            except (TypeError, ValueError):
                break
    try:
        return int(rec.get("sequence"))
    except (TypeError, ValueError):
        return None


def _p95(values: list[float]) -> float | None:
    if not values:
        return None
    vals = sorted(values)
    return vals[min(len(vals) - 1, math.ceil(0.95 * len(vals)) - 1)]


LATE_TOLERANCE = timedelta(seconds=2)


def _trade_id_flags(items: list[tuple[datetime, dict]]) -> tuple[set[int], set[int], dict[int, int]]:
    """Cờ trade ID cho một chuỗi (theo thứ tự đến). Trả (bản trùng, bản đến muộn, {chỉ số: số ID hở}).

    - Trùng: event_id đã thấy.
    - Đến muộn: ID tới sau hơn LATE_TOLERANCE so với lần ĐẦU có ID lớn hơn nó. Không so từng bản
      ghi với bản ngay trước: Coinbase (market_trades) gửi trade theo LÔ, mới nhất đứng trước, nên
      trong một lô ID giảm dần nhưng đến cùng lúc — không phải đảo thứ tự (bản đầu đếm nhầm hàng
      nghìn mỗi phút trên dữ liệu thật 25/11).
    - Hở: trên tập ID đã sắp, mỗi khoảng nhảy được gán cho bản ghi ĐẦU TIÊN mang ID chặn trên của
      khoảng đó (ID đến muộn lấp khoảng thì không còn hở)."""
    import bisect

    seen: set[str] = set()
    dup_idx, late_idx = set(), set()
    first_idx: dict[int, int] = {}
    highs_id: list[int] = []      # các mốc ID kỷ lục, tăng dần
    highs_time: list[datetime] = []  # lần đầu đạt mốc đó
    for i, (arrived, rec) in enumerate(items):
        eid = str(rec.get("event_id"))
        if eid in seen:
            dup_idx.add(i)
            continue
        seen.add(eid)
        tid = record_trade_id(rec)
        if tid is None:
            continue
        first_idx.setdefault(tid, i)
        if highs_id and tid < highs_id[-1]:
            k = bisect.bisect_right(highs_id, tid)  # mốc kỷ lục đầu tiên > tid = lần đầu có ID lớn hơn
            if arrived - highs_time[k] > LATE_TOLERANCE:
                late_idx.add(i)
        elif not highs_id or tid > highs_id[-1]:
            highs_id.append(tid)
            highs_time.append(arrived)
    gap_at: dict[int, int] = {}
    ids = sorted(first_idx)
    for a, b in zip(ids, ids[1:]):
        if b - a > 1:
            gap_at[first_idx[b]] = gap_at.get(first_idx[b], 0) + (b - a - 1)
    return dup_idx, late_idx, gap_at


def records_to_observations(
    records: Iterable[dict],
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    checker: ContractChecker | None = None,
    check_from: datetime | None = None,
    bucket_clock: str = "ingest_time",
) -> list[dict[str, Any]]:
    """Chuyển bản ghi thành observation theo phút cho mọi (nguồn, mã).

    ``records`` phải theo THỨ TỰ ĐẾN (thứ tự dòng của producer, như gói export_day giữ nguyên).

    start/end: phạm vi phút cần sinh (kể cả phút không có bản ghi nào -> trade_count_1m = 0).
    Bỏ trống thì lấy theo dữ liệu. check_from: chỉ kiểm contract từ phút này (kiểm jsonschema
    tốn ~50 µs/bản ghi; lịch sử khởi động không cần).

    Riêng bench hồi cứu có thể chọn event_time để chia phút và đo tuổi giao dịch
    theo đồng hồ sàn. Thứ tự đến, độ trễ và cờ đảo ID vẫn dùng ingest_time gốc."""
    if bucket_clock not in {"ingest_time", "event_time"}:
        raise ValueError("bucket_clock must be ingest_time or event_time")
    series: dict[tuple[str, str], list[tuple[datetime, dict]]] = defaultdict(list)
    for rec in records:
        try:
            arrived = parse_ts(rec["ingest_time"])
        except (KeyError, ValueError, TypeError):
            continue
        series[(str(rec.get("source")), str(rec.get("symbol_native")))].append((arrived, rec))
    if not series:
        return []

    def clock(item: tuple[datetime, dict]) -> datetime:
        return item[0] if bucket_clock == "ingest_time" else parse_ts(item[1]["event_time"])

    first = _floor_minute(start or min(clock(item) for items in series.values() for item in items))
    last = _floor_minute(end or max(clock(item) for items in series.values() for item in items))
    observations: list[dict[str, Any]] = []

    for (source, symbol), items in series.items():
        # Giữ nguyên thứ tự trong danh sách = thứ tự ĐẾN thật (thứ tự dòng trong file raw). KHÔNG sắp
        # theo ingest_time: khi đồng hồ máy thu nhảy lùi (FT06), ingest_time không còn đơn điệu, sắp
        # lại sẽ tạo "đảo thứ tự trade ID" giả. Bản ghi đến muộn (FT05) thì nằm sau trong danh sách.
        asset = f"finobs:raw.{source}.trade"
        dup_idx, late_idx, gap_at = _trade_id_flags(items)
        buckets: dict[datetime, list[int]] = defaultdict(list)
        for i, item in enumerate(items):
            buckets[_floor_minute(clock(item))].append(i)

        last_arrival: datetime | None = None
        earliest = min(buckets) if buckets else first
        minute = min(first, earliest)
        check_minute = _floor_minute(check_from) if check_from else None
        while minute <= last:
            idxs = buckets.get(minute, [])
            dup = late = gap = nulls = invalid = 0
            delays: list[float] = []
            close: tuple[datetime, int, float] | None = None
            do_check = checker is not None and (check_minute is None or minute >= check_minute)
            for i in idxs:
                rec = items[i][1]
                if i in dup_idx:
                    dup += 1
                    continue
                late += i in late_idx
                gap += gap_at.get(i, 0)
                price = record_price(rec)
                if price is None:
                    nulls += 1
                if do_check and not checker.is_valid(rec):
                    invalid += 1
                try:
                    et = parse_ts(rec["event_time"])
                    delays.append((items[i][0] - et).total_seconds() * 1000)
                except (KeyError, ValueError, TypeError):
                    et = None
                if price is not None and et is not None:
                    # Hồi cứu theo event_time khớp Gold, kể cả lô Coinbase có ID giảm dần.
                    # Mặc định giữ cách cũ là chọn bản đến sau cùng khi thời gian trùng.
                    tie = (record_trade_id(rec) or 0) if bucket_clock == "event_time" else i
                    if close is None or (et, tie) >= close[:2]:
                        close = (et, tie, price)
            if idxs:
                last_arrival = max(clock(items[i]) for i in idxs)

            bucket_end = minute + BUCKET
            if minute >= first:
                ts = iso_ms(bucket_end)
                base = {"ts": ts, "source": source, "symbol": symbol, "asset": asset}
                values = {
                    "trade_count_1m": float(len(idxs) - dup),  # bản ghi lặp không cộng vào khối lượng
                    "ingest_delay_p95_ms": _p95(delays),
                    "null_price_count_1m": float(nulls),
                    "trade_id_duplicate_count_1m": float(dup),
                    "trade_id_out_of_order_count_1m": float(late),
                    "trade_id_gap_missing_1m": float(gap),
                    "last_live_trade_age_seconds": (
                        (bucket_end - last_arrival).total_seconds() if last_arrival else None
                    ),
                    "close_price": close[2] if close else None,
                }
                if do_check:
                    values["contract_violation_count_1m"] = float(invalid)
                for metric, value in values.items():
                    if value is not None:
                        observations.append({**base, "metric": metric, "value": value})
            minute += BUCKET

    observations.sort(key=lambda o: (o["ts"], o["source"], o["symbol"], o["metric"]))
    return observations
