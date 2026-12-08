"""Fault Injector v2 (EV-A, Sprint 4; Sprint 6 thêm FT04, FT08, FT10): 11 loại lỗi, tất định theo
seed, mặc định dry-run. ``inject_fault_window`` tiêm theo KHOẢNG THỜI GIAN (dùng cho bench trên dữ
liệu thật đã replay, ``evaluation/bench/run_sprint6_eval.py``).

Quy tắc an toàn:
  - KHÔNG BAO GIỜ ghi vào topic Kafka thật (raw.binance.trade, raw.coinbase.trade)
    hay bảng Iceberg đang nuôi việc thu 14 ngày.
  - Mặc định chạy ở chế độ ``dry_run=True`` trên dữ liệu phát lại cục bộ.
  - Nếu bật công tắc ``live_inject=True``, chỉ cho phép ghi vào topic có tiền tố ``test.``.
"""

from __future__ import annotations

import copy
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

SUPPORTED_FAULTS = (
    "FT01_stale_feed",
    "FT02_volume_loss",
    "FT03_duplicate_events",
    "FT04_history_replay",
    "FT05_late_out_of_order",
    "FT06_clock_skew",
    "FT07_schema_drift",
    "FT08_type_precision",
    "FT09_value_anomaly",
    "FT10_cross_source_mismatch",
    "FT12_null_spike",
)

# FT08: định dạng giá sai kiểu/độ chính xác theo từng sàn (đều bị data contract từ chối, khớp
# tests/fixtures/invalid: binance_price_2_decimals, coinbase_price_exponent, kraken_price_as_number).
def _bad_precision(source: str, payload: dict) -> None:
    for key in ("p", "price"):
        if key in payload and payload[key] is not None:
            val = float(payload[key])
            if source == "binance":
                payload[key] = f"{val:.2f}"
            elif source == "coinbase":
                payload[key] = f"{val:.6e}"
            else:
                payload[key] = val


@dataclass
class InjectionOutput:
    records: list[dict]
    ground_truth: dict
    target_topic: str
    dry_run: bool


def _shift_iso(ts_str: str, delta_ms: int) -> str:
    dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00")).astimezone(timezone.utc)
    shifted = dt + timedelta(milliseconds=delta_ms)
    return shifted.strftime("%Y-%m-%dT%H:%M:%S.") + f"{shifted.microsecond // 1000:03d}Z"


def inject_fault(
    records: list[dict],
    *,
    fault_type: str,
    source: str,
    symbol: str | None = None,
    start_idx: int = 0,
    duration_count: int = 5,
    intensity: float = 0.5,
    seed: int = 42,
    live_inject: bool = False,
    measure_actual: bool = False,
) -> InjectionOutput:
    """Tiêm một loại lỗi có kiểm soát vào bản sao của ``records`` và sinh ground truth."""
    if fault_type not in SUPPORTED_FAULTS:
        raise ValueError(f"Loại lỗi chưa hỗ trợ: {fault_type}. Hỗ trợ: {SUPPORTED_FAULTS}")

    rng = random.Random(seed)
    cloned = copy.deepcopy(records)
    out: list[dict] = []
    actual_affected = 0

    matching_indices = [
        idx for idx, r in enumerate(cloned)
        if r.get("source") == source and (symbol is None or r.get("symbol_native") == symbol)
    ]
    window_list = matching_indices[start_idx : start_idx + duration_count]
    window_indices = set(window_list)
    # FT04: bản ghi CŨ (ngay trước cửa sổ) bị gửi lại trong cửa sổ, giữ event_id và event_time cũ.
    replay_from = {
        idx: matching_indices[max(0, start_idx - duration_count) + j]
        for j, idx in enumerate(window_list)
        if max(0, start_idx - duration_count) + j < start_idx
    }

    start_ts = cloned[min(window_indices)]["ingest_time"] if window_indices else ""
    end_ts = cloned[max(window_indices)]["ingest_time"] if window_indices else ""

    for idx, rec in enumerate(cloned):
        if idx not in window_indices:
            out.append(rec)
            continue

        before = copy.deepcopy(rec) if measure_actual else None
        out_count = len(out)
        if fault_type == "FT01_stale_feed":
            # Ngừng phát toàn bộ event trong cửa sổ
            actual_affected += int(measure_actual)
            continue

        elif fault_type == "FT02_volume_loss":
            # Bỏ ngẫu nhiên theo intensity -> tạo khoảng hở trade_id
            if rng.random() < intensity:
                actual_affected += int(measure_actual)
                continue
            out.append(rec)

        elif fault_type == "FT03_duplicate_events":
            out.append(rec)
            if rng.random() < intensity:
                out.append(copy.deepcopy(rec))

        elif fault_type == "FT04_history_replay":
            out.append(rec)
            if idx in replay_from and rng.random() < max(intensity, 0.2):
                old = copy.deepcopy(cloned[replay_from[idx]])
                old["ingest_time"] = rec["ingest_time"]
                out.append(old)

        elif fault_type == "FT05_late_out_of_order":
            # Trì hoãn ingest_time và đẩy về sau (hoặc đảo thứ tự)
            rec["ingest_time"] = _shift_iso(rec["ingest_time"], int(5000 * max(intensity, 0.2)))
            out.append(rec)

        elif fault_type == "FT06_clock_skew":
            # Lệch đồng hồ: trừ 3000ms khỏi ingest_time
            rec["ingest_time"] = _shift_iso(rec["ingest_time"], -3000)
            out.append(rec)

        elif fault_type == "FT07_schema_drift":
            payload = rec.get("payload", {})
            if "p" in payload:
                payload["price"] = payload.pop("p")
            elif "price" in payload:
                payload["last_price"] = payload.pop("price")
            out.append(rec)

        elif fault_type == "FT08_type_precision":
            _bad_precision(source, rec.get("payload", {}))
            out.append(rec)

        elif fault_type == "FT10_cross_source_mismatch":
            # Giá một sàn trượt đều +intensity*5 % (vd. 0,4 -> +2 %): parse sai tỷ giá/quote,
            # feed lệch. Giá vẫn hợp lệ về kiểu nên contract không bắt được; cần C1.
            payload = rec.get("payload", {})
            factor = 1.0 + 0.05 * max(intensity, 0.05)
            for key in ("p", "price"):
                if key in payload and payload[key] is not None:
                    val = float(payload[key]) * factor
                    payload[key] = f"{val:.8f}" if key == "p" else f"{val:.2f}"
            out.append(rec)

        elif fault_type == "FT09_value_anomaly":
            # Nhân giá x1000 chỉ ở một sàn
            payload = rec.get("payload", {})
            for key in ("p", "price"):
                if key in payload and payload[key] is not None:
                    payload[key] = f"{float(payload[key]) * 1000:.8f}" if key == "p" else str(float(payload[key]) * 1000)
            out.append(rec)

        elif fault_type == "FT12_null_spike":
            payload = rec.get("payload", {})
            for key in ("p", "price"):
                if key in payload:
                    payload[key] = None
            out.append(rec)

        if measure_actual:
            additions = len(out) - out_count
            actual_affected += max(0, additions - 1) if additions > 1 else int(rec != before)

    if fault_type == "FT05_late_out_of_order":
        out.sort(key=lambda r: r.get("ingest_time", ""))

    # Quy tắc an toàn: chỉ dùng tiền tố test. nếu live_inject=True
    target_topic = f"test.raw.{source}.trade"
    ground_truth = {
        "fault_type": fault_type,
        "source": source,
        "symbol": symbol or "all",
        "affected_asset": f"finobs:raw.{source}.trade",
        "start_ts": start_ts,
        "end_ts": end_ts,
        "seed": seed,
    }
    if measure_actual:
        ground_truth["actual_affected_records"] = actual_affected
    return InjectionOutput(
        records=out,
        ground_truth=ground_truth,
        target_topic=target_topic,
        dry_run=not live_inject,
    )


def _parse(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)


def inject_fault_window(
    records: list[dict],
    *,
    fault_type: str,
    source: str,
    symbol: str | None,
    start_ts: str,
    end_ts: str,
    intensity: float = 0.5,
    seed: int = 42,
    measure_actual: bool = False,
) -> InjectionOutput:
    """Tiêm lỗi vào mọi bản ghi của (source, symbol) có ingest_time trong [start_ts, end_ts).

    ``records`` phải theo thứ tự đến (ingest_time). Ground truth dùng đúng khoảng khai báo,
    không phụ thuộc bản ghi đầu tiên bị ảnh hưởng (feed thưa vẫn có mốc rõ ràng)."""
    start, end = _parse(start_ts), _parse(end_ts)
    matching = [
        i for i, r in enumerate(records)
        if r.get("source") == source and (symbol is None or r.get("symbol_native") == symbol)
    ]
    inside = [k for k, i in enumerate(matching) if start <= _parse(records[i]["ingest_time"]) < end]
    actual_affected = 0
    if not inside:
        out = InjectionOutput(records=list(records), ground_truth={}, target_topic="", dry_run=True)
    else:
        # Chỉ sao chép ĐOẠN quanh khoảng tiêm (deepcopy cả chuỗi BTC ~200k bản ghi tốn ~1/5 thời gian
        # bench). Đoạn: từ `len(inside)` bản ghi trước khoảng (nguồn phát lại của FT04) tới 60 s sau
        # khoảng (bản ghi FT05 trễ <= 5 s xen vào đây). Bản ghi ngoài đoạn giữ nguyên, không bị sửa.
        m0 = max(0, inside[0] - len(inside))
        lo = matching[m0]
        hi_limit = end + timedelta(seconds=60)
        hi = matching[inside[-1]] + 1
        while hi < len(records) and _parse(records[hi]["ingest_time"]) <= hi_limit:
            hi += 1
        part = inject_fault(records[lo:hi], fault_type=fault_type, source=source, symbol=symbol,
                            start_idx=inside[0] - m0, duration_count=len(inside), intensity=intensity, seed=seed,
                            measure_actual=measure_actual)
        actual_affected = part.ground_truth.get("actual_affected_records", 0)
        out = InjectionOutput(records=records[:lo] + part.records + records[hi:], ground_truth=part.ground_truth,
                              target_topic=part.target_topic, dry_run=part.dry_run)
    out.ground_truth = {
        "fault_type": fault_type, "source": source, "symbol": symbol or "all",
        "affected_asset": f"finobs:raw.{source}.trade", "start_ts": start_ts, "end_ts": end_ts,
        "seed": seed, "affected_records": len(inside),
    }
    if measure_actual:
        out.ground_truth.update({"eligible_records": len(inside), "actual_affected_records": actual_affected})
    return out
