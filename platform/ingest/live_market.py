"""Producer cho bảng giá trực tiếp. Dùng adapter và ContractGate của producer Kafka.

Đầu ra riêng, giới hạn ở 60 nến mỗi mã và một tệp JSON thay thế nguyên tử.
Không ghi dữ liệu thô, Kafka, cơ sở dữ liệu lịch sử hay thông tin xác thực.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import signal

from common import canonical_binance, canonical_coinbase, canonical_kraken, utc_now_iso
from produce import RUNNERS
from sinks import ContractGate
import vnstock_poll

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DIR = Path("D:/ki1/Big Data/finobs-experiments/live")
CANONICAL = {"binance": canonical_binance, "coinbase": canonical_coinbase, "kraken": canonical_kraken,
             "vnstock": vnstock_poll.canonical_vn}
FIELDS = {"binance": ("p", "q"), "coinbase": ("price", "size"), "kraken": ("price", "qty"),
          "vnstock": ("matchPrice", "matchVol")}
MAX_BARS = 60
MAX_IDS = 4096
FRESH_SECONDS = 90


def stamp(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def price_or_qty(value):
    number = Decimal(str(value))
    if not number.is_finite() or number <= 0 or not -18 <= number.adjusted() <= 18:
        raise ValueError("Invalid decimal")
    return number


class Series:
    """OHLCV theo thời gian sự kiện, dùng ID số khi nhiều giao dịch cùng mili giây."""

    def __init__(self, source, symbol):
        self.source, self.symbol = source, symbol
        self.canonical = CANONICAL[source](symbol)
        self.seen = OrderedDict()
        self.bars = {}
        self.live = self.snapshots = 0
        self.last_event = self.last_received = self.last_live = None

    def add(self, record):
        seq = record["sequence"]
        if seq in self.seen:
            return False
        if record["symbol_canonical"] != self.canonical:
            raise ValueError("Unexpected instrument")
        price_key, qty_key = FIELDS[self.source]
        price = price_or_qty(record["payload"][price_key])
        qty = price_or_qty(record["payload"][qty_key])
        event = datetime.fromisoformat(record["event_time"])
        received = datetime.fromisoformat(record["ingest_time"])
        if event > received + timedelta(seconds=30):
            raise ValueError("Future trade")
        snapshot = record["transport"].get("is_snapshot", False)
        self.seen[seq] = None
        if len(self.seen) > MAX_IDS:
            self.seen.popitem(last=False)
        minute = stamp(event.replace(second=0, microsecond=0))
        order = (event, seq)
        if minute not in self.bars:
            self.bars[minute] = dict(minute=minute, open=price, high=price, low=price, close=price,
                                     volume=Decimal(0), first=order, last=order, trade_count=0, snapshot_count=0)
        bar = self.bars[minute]
        if order < bar["first"]:
            bar.update(first=order, open=price)
        if order > bar["last"]:
            bar.update(last=order, close=price)
        bar["low"] = min(bar["low"], price)
        bar["high"] = max(bar["high"], price)
        bar["volume"] += qty
        bar["trade_count"] += 1
        bar["snapshot_count"] += int(snapshot)
        if len(self.bars) > MAX_BARS:
            del self.bars[min(self.bars)]
        self.last_event = max(self.last_event or event, event)
        self.last_received = max(self.last_received or received, received)
        if snapshot:
            self.snapshots += 1
        else:
            self.live += 1
            self.last_live = max(self.last_live or event, event)
        return True

    def data(self, now, transport):
        status = transport
        if transport == "connected":
            if self.last_live:
                status = "live" if (now - self.last_live).total_seconds() <= FRESH_SECONDS else "stale"
            else:
                status = "snapshot" if self.snapshots else "connecting"
        candles = [{k: format(v, "f") if isinstance(v, Decimal) else v
                    for k, v in self.bars[key].items() if k not in ("first", "last")}
                   for key in sorted(self.bars)]
        return dict(source=self.source, symbol=self.symbol, symbol_canonical=self.canonical,
                    quote=self.canonical.split("-")[-1], status=status,
                    last_event_at=stamp(self.last_event) if self.last_event else None,
                    last_received_at=stamp(self.last_received) if self.last_received else None,
                    close=candles[-1]["close"] if candles else None, candles=candles,
                    trade_count=self.snapshots + self.live, snapshot_count=self.snapshots, live_count=self.live)


class Feed:
    """Một sink và bộ đếm riêng cho mỗi kết nối, không chuyển lỗi thô vào API."""

    def __init__(self, source, symbols, gate):
        self.source, self.gate = source, gate
        self.series = {symbol: Series(source, symbol) for symbol in symbols}
        self.transport = "connecting"
        self.invalid = self.duplicates = self.reconnects = 0

    def event(self, kind, **_):
        if kind in ("connected", "started"):
            self.transport = "connected"
        elif kind in ("disconnected", "idle_timeout", "request_error"):
            self.reconnects += 1
            self.transport = "disconnected"
        elif kind in ("market_closed", "sleep_until_session"):
            self.transport = "closed"

    def write(self, record):
        try:
            if record["source"] != self.source or self.gate.errors(record):
                self.invalid += 1
                return
            self.transport = "connected"
            if not self.series[record["symbol_native"]].add(record):
                self.duplicates += 1
        except (TypeError, KeyError, ValueError, InvalidOperation, OverflowError):
            self.invalid += 1

    def data(self, now, running):
        transport = self.transport
        if self.source == "vnstock" and not vnstock_poll.in_session(now):
            transport = "closed"
        if not running:
            transport = "stopped"
        items = [series.data(now, transport) for series in self.series.values()]
        status = transport
        if status == "connected":
            states = {row["status"] for row in items}
            status = next(k for k in ("live", "stale", "snapshot", "connecting") if k in states)
        meta = dict(status=status, invalid_count=self.invalid, duplicate_count=self.duplicates,
                    reconnects=self.reconnects)
        for field in ("live_count", "snapshot_count"):
            meta[field] = sum(row[field] for row in items)
        for field in ("last_event_at", "last_received_at"):
            meta[field] = max((row[field] for row in items if row[field]), default=None)
        return meta, items


async def collect(source, feed, stop):
    symbols = list(feed.series)
    # Ngoài giờ chỉ lấy một lượt chốt gần nhất. Mọi giao dịch được đánh dấu snapshot.
    if source == "vnstock" and not vnstock_poll.in_session():
        dedup = vnstock_poll._Dedup()
        for seq, symbol in enumerate(symbols, 1):
            if stop.is_set() or vnstock_poll.in_session():
                break
            try:
                raw = await asyncio.to_thread(vnstock_poll._fetch, symbol, vnstock_poll.PAGE_SIZE)
                vnstock_poll._handle(raw, utc_now_iso(), symbol, dedup, feed, feed, poll_interval_s=10,
                                     limit=vnstock_poll.PAGE_SIZE, req_seq=seq)
            except (OSError, TypeError, KeyError, ValueError):
                feed.event("request_error")
            await asyncio.sleep(1)
    kwargs = {"snapshot": True} if source == "kraken" else {}
    while not stop.is_set():
        try:
            await RUNNERS[source](symbols, feed, feed, stop, **kwargs)
        except Exception:
            feed.event("disconnected")
        if not stop.is_set():
            await asyncio.sleep(5)


def publish(path, feeds, start, expiry, running):
    now = datetime.now(timezone.utc)
    data = dict(version=1, started_at=stamp(start), updated_at=stamp(now), expires_at=stamp(expiry),
                running=running, sources={}, items=[])
    for name, feed in feeds.items():
        meta, items = feed.data(now, running)
        data["sources"][name] = meta
        data["items"].extend(items)
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(json.dumps(data, separators=(",", ":"), allow_nan=False).encode())
    try:
        tmp.replace(path)
    except PermissionError:
        # Windows có thể từ chối đổi tên khi FastAPI đọc tệp. Vòng sau sẽ thử lại.
        if not path.exists():
            raise


def lock_session(handle):
    """Hệ điều hành tự giải phóng khóa khi tiến trình thoát, kể cả khi bị tắt đột ngột."""
    if os.name == "nt":
        import msvcrt
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        import fcntl
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)


def metrics_endpoint(feeds, port):
    from prometheus_client import CollectorRegistry, Gauge, start_http_server

    registry = CollectorRegistry()
    for key, desc in (("live", "Live trades"), ("snapshots", "Initial snapshots")):
        metric = Gauge("finobs_demo_" + key, desc + " in this session", ["source"], registry=registry)
        for name, feed in feeds.items():
            metric.labels(name).set_function(lambda f=feed, k=key: sum(getattr(s, k) for s in f.series.values()))
    start_http_server(port, addr="127.0.0.1", registry=registry)


async def run(folder, minutes, port):
    config = json.loads((ROOT / "config/symbols.json").read_bytes())
    gate = ContractGate()
    feeds = {name: Feed(name, config[name], gate) for name in RUNNERS}
    if port:
        metrics_endpoint(feeds, port)
    stop = asyncio.Event()
    start = datetime.now(timezone.utc)
    expiry = start + timedelta(minutes=minutes)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    tasks = [asyncio.create_task(collect(name, feed, stop)) for name, feed in feeds.items()]
    output = folder / "market.json"
    try:
        while datetime.now(timezone.utc) < expiry and not (folder / "stop").exists() and not stop.is_set():
            publish(output, feeds, start, expiry, True)
            try:
                await asyncio.wait_for(stop.wait(), timeout=2)
            except asyncio.TimeoutError:
                pass
    finally:
        stop.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        publish(output, feeds, start, expiry, False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--minutes", type=int, default=480)
    parser.add_argument("--metrics-port", type=int, default=18094)
    parser.add_argument("--stop", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.minutes <= 480:
        parser.error("Giới hạn phiên từ 1 tới 480 phút.")
    folder = Path(os.environ.get("FINOBS_LIVE_DIR") or DEFAULT_DIR)
    folder.mkdir(parents=True, exist_ok=True)
    marker = folder / "stop"
    with (folder / "producer.lock").open("a+b") as handle:
        try:
            lock_session(handle)
        except (PermissionError, BlockingIOError):
            if args.stop:
                marker.touch()
                print("Đã gửi yêu cầu dừng.")
            else:
                print("Phiên hiện tại vẫn đang chạy.")
            return
        if args.stop:
            print("Producer đã dừng.")
            return
        marker.unlink(missing_ok=True)
        asyncio.run(run(folder, args.minutes, args.metrics_port))


if __name__ == "__main__":
    main()
