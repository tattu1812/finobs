"""Bộ sinh dữ liệu synthetic cho kiểm thử tích hợp FinObs (tất định theo seed).

Sinh trade đúng data contract thật (``platform/contracts``) của 4 nguồn:
  binance (BTCUSDT...), coinbase (BTC-USD...), kraken (BTC/USD...), vnstock (FPT... chỉ trong phiên HOSE).
Giá các sàn crypto đi theo CÙNG một đường giá (GBM) của từng tài sản + chênh lệch nhỏ theo sàn,
nên C1 thấy biến động có tương quan; tần suất trade khác nhau theo sàn (Binance > Coinbase > Kraken).

Hai kiểu dữ liệu:
  golden   bộ nhỏ có đáp án độc lập (``expected_layers``): trùng, trễ, đảo thứ tự, vi phạm contract,
           vnstock; mốc thời gian CỐ ĐỊNH nên byte-identical giữa các lần chạy.
  profile  smoke | normal | faults | load: dòng thời gian neo theo đồng hồ thật. Phần lịch sử
           (trước ``t0``) gửi dồn ngay; phần "live" gửi đúng nhịp ingest_time (``--pace live``).

Tiêm lỗi dùng chính ``evaluation/injector/injector_v2.inject_fault_window`` (cùng định nghĩa với
FinObs-Bench). Ground truth ghi rõ loại lỗi, nguồn, mã, khoảng thời gian, số bản ghi bị tác động.

    python tools/e2e/synthetic.py --profile golden --dry-run
    python tools/e2e/synthetic.py --profile faults --seed 7 --kafka kafka:29092 --namespace synth \\
        --raw-out /data/raw --pace live --summary-out /reports/run/synthetic.json

KHÔNG có đường nào ghi vào topic ``raw.*`` thật: ``KafkaSink`` chặn bằng ``validate_namespace``.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import random
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[2]
for extra in (ROOT, ROOT / "platform" / "ingest"):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

from evaluation.injector.injector_v2 import SUPPORTED_FAULTS, inject_fault_window  # noqa: E402

SCHEMA_VERSION = "1.1.0"
CRYPTO = ("binance", "coinbase", "kraken")
SOURCES = CRYPTO + ("vnstock",)
VN_TZ = timezone(timedelta(hours=7))
HOSE_SESSIONS = (((9, 0), (11, 30)), ((13, 0), (14, 45)))

# Giá khởi điểm (USD) và số chữ số thập phân sàn USD hiển thị.
ASSETS = {"BTC": (60000.0, 2), "ETH": (3000.0, 2), "SOL": (150.0, 3), "XRP": (0.6, 4)}
# Giá VN (VND) khởi điểm; bước giá 50 VND, khối lượng lô 100 cổ phiếu.
VN_PRICES = {"FPT": 120000, "HPG": 27000, "VCB": 90000, "VNM": 65000, "SSI": 30000,
             "MWG": 60000, "TCB": 25000, "VIC": 45000, "MBB": 24000, "STB": 35000}
SOURCE_RATE = {"binance": 1.0, "coinbase": 0.6, "kraken": 0.3, "vnstock": 0.2}
ASSET_RATE = {"BTC": 1.0, "ETH": 0.8, "SOL": 0.6, "XRP": 0.5}
BASIS_BPS = {"binance": 2.0, "coinbase": 0.0, "kraken": -1.0}  # USDT nhỉnh hơn USD chút ít
DELAY_MS = {"binance": (15, 60), "coinbase": (80, 400), "kraken": (40, 250), "vnstock": (500, 5000)}
SIGMA_PER_SECOND = 0.00015  # ~1,2 bps/s -> ~9 bps/phút

GOLDEN_ANCHOR = datetime(2026, 1, 6, 2, 30, tzinfo=timezone.utc)  # thứ Ba 09:30 giờ VN (trong phiên)


# ---------------------------------------------------------------------- tiện ích thời gian
def iso_ms(dt: datetime) -> str:
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def iso_us(dt: datetime) -> str:
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


def floor_ms(dt: datetime) -> datetime:
    return dt.replace(microsecond=dt.microsecond // 1000 * 1000)


def in_hose_session(ts: datetime) -> bool:
    local = ts.astimezone(VN_TZ)
    if local.weekday() >= 5:
        return False
    hm = (local.hour, local.minute)
    return any(start <= hm < end for start, end in HOSE_SESSIONS)


def _rng(seed: int, *parts: Any) -> random.Random:
    """RNG riêng cho từng chuỗi, seed dạng chuỗi (ổn định giữa các lần chạy, khác hash())."""
    return random.Random(":".join(str(p) for p in (seed, *parts)))


# ---------------------------------------------------------------------- mã theo nguồn
def symbol_map(symbols_file: Path, assets: Iterable[str], vn_count: int) -> dict[str, dict[str, str]]:
    """{nguồn: {mã sàn: tài sản}} lấy từ config/symbols.json, chỉ giữ tài sản được chọn."""
    config = json.loads(Path(symbols_file).read_text(encoding="utf-8"))
    wanted = list(assets)
    out: dict[str, dict[str, str]] = {}
    for source in CRYPTO:
        found = {}
        for native in config.get(source, []):
            base = native.upper().replace("/", "-").split("-")[0]
            if source == "binance":
                base = native.upper().removesuffix("USDT")
            if base in wanted:
                found[native] = base
        out[source] = found
    out["vnstock"] = {sym: sym for sym in config.get("vnstock", [])[:vn_count] if sym in VN_PRICES}
    return out


def canonical(source: str, native: str) -> str:
    if source == "binance":
        return f"{native.removesuffix('USDT')}-USDT"
    if source == "kraken":
        return native.replace("/", "-")
    if source == "vnstock":
        return f"{native}-VND"
    return native


# ---------------------------------------------------------------------- đường giá
@dataclass
class PricePath:
    """Đường giá theo giây, dùng chung cho mọi sàn của một tài sản (biến động tương quan)."""

    start: datetime
    seconds: int
    initial: float
    seed: int
    asset: str
    shocks: dict[int, float] = field(default_factory=dict)  # giây -> nhảy log-return (sự kiện thị trường)

    def __post_init__(self) -> None:
        rng = _rng(self.seed, "path", self.asset)
        values, log_price = [], math.log(self.initial)
        for second in range(self.seconds + 1):
            values.append(math.exp(log_price))
            log_price += rng.gauss(0.0, SIGMA_PER_SECOND) + self.shocks.get(second + 1, 0.0)
        self._values = values

    def at(self, ts: datetime) -> float:
        offset = (ts - self.start).total_seconds()
        i = max(0, min(int(offset), self.seconds - 1))
        frac = min(max(offset - i, 0.0), 1.0)
        return self._values[i] * (1 - frac) + self._values[i + 1] * frac


def _fmt_dec(value: float, places: int) -> str:
    q = Decimal(1).scaleb(-places)
    return str(Decimal(repr(value)).quantize(q, rounding=ROUND_HALF_EVEN))


# ---------------------------------------------------------------------- dựng bản ghi đúng contract
def make_trade(source: str, native: str, asset: str, seq: int, event: datetime, ingest: datetime,
               price: float, qty: float, taker_buy: bool, msg_seq: int) -> dict:
    event = floor_ms(event)
    ingest = floor_ms(ingest)
    ms = int(event.timestamp() * 1000)
    decimals = ASSETS[asset][1] if asset in ASSETS else 0
    if source == "binance":
        payload = {"e": "trade", "E": ms, "s": native, "t": seq, "p": _fmt_dec(price, 8),
                   "q": _fmt_dec(qty, 8), "T": ms, "m": not taker_buy, "M": True}
        transport = {"batch_size": 1, "raw_bytes": 170, "msg_seq": None}
    elif source == "coinbase":
        payload = {"product_id": native, "trade_id": str(seq), "price": _fmt_dec(price, decimals),
                   "size": _fmt_dec(qty, 8), "time": iso_us(event), "side": "BUY" if taker_buy else "SELL"}
        transport = {"batch_size": 1, "raw_bytes": 268, "msg_seq": msg_seq, "is_snapshot": False}
    elif source == "kraken":
        payload = {"symbol": native, "side": "buy" if taker_buy else "sell", "price": _fmt_dec(price, decimals),
                   "qty": _fmt_dec(qty, 8), "ord_type": "market" if taker_buy else "limit",
                   "trade_id": seq, "timestamp": iso_us(event)}
        transport = {"batch_size": 1, "raw_bytes": 193, "msg_seq": None, "is_snapshot": False}
    else:  # vnstock (VCI): truncTime theo giây, giá/khối lượng nguyên VND / cổ phiếu
        event = event.replace(microsecond=0)
        payload = {"id": seq, "symbol": native, "truncTime": int(event.timestamp()),
                   "matchPrice": str(int(round(price / 50.0)) * 50), "matchVol": str(max(1, int(qty)) * 100),
                   "matchType": "b" if taker_buy else "s"}
        transport = {"batch_size": 1, "raw_bytes": 220, "msg_seq": msg_seq, "is_snapshot": False,
                     "poll_interval_s": 5.0, "rows_returned": 1}
    return {
        "schema_version": SCHEMA_VERSION,
        "event_id": f"{source}:{native}:{seq}",
        "source": source,
        "symbol_native": native,
        "symbol_canonical": canonical(source, native),
        "event_type": "trade",
        "event_time": iso_ms(event),
        "ingest_time": iso_ms(ingest),
        "sequence": seq,
        "transport": transport,
        "payload": payload,
    }


def arrival_key(rec: dict) -> tuple:
    return (rec["ingest_time"], rec["source"], rec["symbol_native"], int(rec["sequence"]))


def generate(*, start: datetime, end: datetime, seed: int, symbols: dict[str, dict[str, str]],
             eps: float, shocks: dict[str, dict[int, float]] | None = None, time_ids: bool = False) -> list[dict]:
    """Sinh trade cho [start, end) theo thứ tự đến (ingest_time). Tất định theo seed + mốc.

    ``time_ids``: ID cơ sở mỗi mã = ``epoch_giây(start) * 1000`` rồi +1 mỗi trade (liên tiếp như sàn thật,
    ngân sách 1 000 ID/giây/mã), nên lần chạy sau luôn có ID lớn hơn lần chạy trước trên cùng mã. Với ID cơ sở
    ngẫu nhiên theo seed, hai lần chạy liên tiếp làm collector (giữ 15 phút arrivals) thấy ID tụt và báo
    out-of-order hàng loạt — lỗi của bộ sinh, không phải của detector. Mặc định False giữ bộ golden từng bit."""
    seconds = max(1, int(math.ceil((end - start).total_seconds())))
    paths = {asset: PricePath(start, seconds, ASSETS[asset][0], seed, asset, (shocks or {}).get(asset, {}))
             for asset in ASSETS}
    vn_paths = {sym: PricePath(start, seconds, float(VN_PRICES[sym]), seed, f"vn:{sym}")
                for sym in symbols.get("vnstock", {})}
    out: list[dict] = []
    for source in SOURCES:
        for native, asset in sorted(symbols.get(source, {}).items()):
            rng = _rng(seed, "trades", source, native)
            seq = rng.randint(10**8, 9 * 10**8)
            if time_ids:
                seq = int(start.timestamp()) * 1000
            rate = eps * SOURCE_RATE[source] * ASSET_RATE.get(asset, 0.3)
            if rate <= 0:
                continue
            t = start + timedelta(seconds=rng.expovariate(rate))
            msg_seq = 0
            while t < end:
                if source == "vnstock" and not in_hose_session(t):
                    t += timedelta(seconds=rng.expovariate(rate))
                    continue
                lo, hi = DELAY_MS[source]
                ingest = t + timedelta(milliseconds=rng.uniform(lo, hi))
                if source == "vnstock":
                    price = vn_paths[native].at(t) * (1 + rng.gauss(0, 0.0005))
                    qty = rng.randint(1, 50)
                else:
                    price = paths[asset].at(t) * (1 + BASIS_BPS[source] / 1e4) * (1 + rng.gauss(0, 0.00005))
                    notional = math.exp(rng.gauss(math.log(250.0), 1.0))
                    qty = max(notional / price, 1e-6)
                seq += 1
                msg_seq += 1
                out.append(make_trade(source, native, asset, seq, t, ingest, price, qty,
                                      rng.random() < 0.5, msg_seq))
                t += timedelta(seconds=rng.expovariate(rate))
    out.sort(key=arrival_key)
    return out


# ---------------------------------------------------------------------- profile và lỗi
@dataclass
class Fault:
    fault_type: str
    source: str
    symbol: str          # symbol_native
    start_min: float     # phút so với t0 (âm = phần lịch sử gửi dồn)
    end_min: float
    intensity: float = 0.5
    expected_detectors: tuple[str, ...] = ()

    def window(self, t0: datetime) -> tuple[str, str]:
        return (iso_ms(t0 + timedelta(minutes=self.start_min)), iso_ms(t0 + timedelta(minutes=self.end_min)))


@dataclass
class Profile:
    name: str
    history_minutes: float
    live_minutes: float
    eps: float
    assets: tuple[str, ...]
    vn_count: int
    faults: tuple[Fault, ...] = ()
    market_shocks: tuple[tuple[str, float, float], ...] = ()  # (tài sản, phút, log-return)
    description: str = ""


PROFILES: dict[str, Profile] = {
    "smoke": Profile(
        "smoke", history_minutes=4, live_minutes=2, eps=2.0, assets=("BTC", "ETH"), vn_count=2,
        faults=(Fault("FT07_schema_drift", "binance", "ETHUSDT", -2, -1, 1.0, ("rule_threshold",)),),
        description="Kiểm tra nhanh đường dữ liệu + 1 lỗi schema (luật contract_violation_count_1m)."),
    "normal": Profile(
        "normal", history_minutes=12, live_minutes=3, eps=4.0, assets=("BTC", "ETH", "SOL", "XRP"), vn_count=4,
        description="Dữ liệu sạch, không tiêm lỗi: đo báo giả (baseline)."),
    "faults": Profile(
        "faults", history_minutes=15, live_minutes=9, eps=4.0, assets=("BTC", "ETH", "SOL", "XRP"), vn_count=4,
        faults=(
            Fault("FT07_schema_drift", "binance", "ETHUSDT", -6, -5, 1.0, ("rule_threshold",)),
            Fault("FT12_null_spike", "kraken", "XRP/USD", -4, -3, 1.0, ("rule_threshold",)),
            Fault("FT08_type_precision", "coinbase", "SOL-USD", -2, -1, 1.0, ("rule_threshold",)),
            Fault("FT02_volume_loss", "binance", "XRPUSDT", 0, 3, 0.95, ("zscore", "rule_threshold")),
            Fault("FT03_duplicate_events", "coinbase", "ETH-USD", 1, 3, 0.6, ("rule_threshold",)),
            Fault("FT05_late_out_of_order", "kraken", "ETH/USD", 1, 4, 1.0,
                  ("historical_bounds", "rule_threshold")),
            Fault("FT06_clock_skew", "binance", "SOLUSDT", 2, 5, 1.0, ("historical_bounds",)),
            Fault("FT10_cross_source_mismatch", "coinbase", "BTC-USD", 3, 8, 0.6, ("cross_source_c1",)),
            Fault("FT01_stale_feed", "kraken", "SOL/USD", 3, 9, 1.0, ("rule_threshold",)),
            Fault("FT04_history_replay", "coinbase", "XRP-USD", 4, 6, 1.0, ("rule_threshold",)),
            Fault("FT09_value_anomaly", "binance", "ETHUSDT", 5, 7, 1.0, ("cross_source_c1",)),
        ),
        market_shocks=(("SOL", 6.0, -0.04),),
        description="Mỗi lỗi một cặp (nguồn, mã) riêng; một cú sốc thị trường SOL -4% ở mọi sàn "
                    "(đối chứng: C1 phải coi là market event, không phải sự cố dữ liệu)."),
    "load": Profile(
        "load", history_minutes=10, live_minutes=0, eps=60.0, assets=("BTC", "ETH", "SOL", "XRP"), vn_count=0,
        description="Tải có giới hạn: ~10 phút dữ liệu gửi dồn ở tốc độ tối đa để đo thông lượng Kafka/Spark."),
}


def build_profile(profile: Profile, *, seed: int, t0: datetime, symbols_file: Path,
                  eps: float | None = None, minutes: float | None = None,
                  num_assets: int | None = None) -> tuple[list[dict], list[dict], dict]:
    """Trả (bản ghi theo thứ tự đến, ground truth, metadata)."""
    assets = profile.assets[:num_assets] if num_assets else profile.assets
    symbols = symbol_map(symbols_file, assets, profile.vn_count)
    history = profile.history_minutes
    live = profile.live_minutes if minutes is None else minutes
    start = t0 - timedelta(minutes=history)
    end = t0 + timedelta(minutes=live)
    shocks: dict[str, dict[int, float]] = defaultdict(dict)
    for asset, minute, jump in profile.market_shocks:
        shocks[asset][int((minute + history) * 60)] = jump
    records = generate(start=start, end=end, seed=seed, symbols=symbols, eps=eps or profile.eps, shocks=shocks,
                       time_ids=True)

    truth: list[dict] = []
    for i, fault in enumerate(profile.faults):
        if fault.fault_type not in SUPPORTED_FAULTS:
            raise ValueError(f"Lỗi không có trong taxonomy: {fault.fault_type}")
        lo, hi = fault.window(t0)
        out = inject_fault_window(records, fault_type=fault.fault_type, source=fault.source, symbol=fault.symbol,
                                  start_ts=lo, end_ts=hi, intensity=fault.intensity, seed=seed + i,
                                  measure_actual=True)
        records = out.records
        gt = dict(out.ground_truth)
        gt.update({"scenario_id": f"{profile.name}-{i + 1:02d}-{fault.fault_type.split('_')[0]}",
                   "symbol_canonical": canonical(fault.source, fault.symbol), "intensity": fault.intensity,
                   "expected_detectors": list(fault.expected_detectors), "kind": "data_incident",
                   "phase": "history_burst" if fault.end_min <= 0 else "live"})
        truth.append(gt)
    for asset, minute, jump in profile.market_shocks:
        at = iso_ms(t0 + timedelta(minutes=minute))
        truth.append({"scenario_id": f"{profile.name}-MKT-{asset}", "fault_type": "MARKET_EVENT",
                      "kind": "market_event", "source": "all", "symbol": asset, "start_ts": at,
                      "end_ts": iso_ms(t0 + timedelta(minutes=minute + 1)), "log_return": jump,
                      "expected_detectors": [], "seed": seed, "phase": "live" if minute >= 0 else "history_burst"})
    # FT05 sắp lại theo ingest_time trong đoạn bị tiêm: thứ tự gửi chung = thứ tự đến.
    records.sort(key=arrival_key)
    meta = {"profile": profile.name, "seed": seed, "t0": iso_ms(t0), "start": iso_ms(start), "end": iso_ms(end),
            "eps": eps or profile.eps, "assets": list(assets),
            "symbols": {s: sorted(v) for s, v in symbols.items()}, "description": profile.description}
    return records, truth, meta


# ---------------------------------------------------------------------- bộ golden có đáp án
def golden_dataset(seed: int = 20260106, symbols_file: Path | None = None) -> tuple[list[dict], dict]:
    """Bộ nhỏ, mốc cố định, có các ca đặc biệt. Trả (bản ghi theo thứ tự gửi, mô tả ca đặc biệt)."""
    symbols = symbol_map(symbols_file or ROOT / "config" / "symbols.json", ("BTC", "ETH"), 2)
    start = GOLDEN_ANCHOR
    end = start + timedelta(minutes=5)
    base = generate(start=start, end=end, seed=seed, symbols=symbols, eps=1.0)
    rng = _rng(seed, "golden")
    crypto = [r for r in base if r["source"] in CRYPTO]
    cases: dict[str, list[str]] = {"duplicate": [], "late": [], "out_of_order": [], "invalid": [],
                                   "minute_boundary": []}

    # 1. Ba bản ghi gửi lặp (cùng event_id): bronze giữ cả 2 bản, silver giữ 1.
    dups = [copy.deepcopy(r) for r in rng.sample(crypto, 3)]
    cases["duplicate"] = [r["event_id"] for r in dups]
    # 2. Hai trade trễ > 10 phút (watermark silver): bronze có, silver loại (late).
    late = []
    for r in rng.sample(crypto, 2):
        r2 = copy.deepcopy(r)
        seq = int(r2["sequence"]) + 5_000_000
        r2 = _with_sequence(r2, seq)
        r2["ingest_time"] = iso_ms(parse_ts(r2["event_time"]) + timedelta(seconds=700))
        late.append(r2)
    cases["late"] = [r["event_id"] for r in late]
    # 3. Hai trade đảo thứ tự: event_time sớm hơn 40 s so với lúc đến, nằm giữa phút khác.
    ooo = []
    for r in rng.sample(crypto, 2):
        r2 = _with_sequence(copy.deepcopy(r), int(r["sequence"]) + 6_000_000)
        r2 = _retime(r2, parse_ts(r2["event_time"]) - timedelta(seconds=40))
        ooo.append(r2)
    cases["out_of_order"] = [r["event_id"] for r in ooo]
    # 4. Hai bản ghi đổi schema (FT07: binance p -> price): contract từ chối -> DLQ, không vào bronze.
    bad = []
    for r in [x for x in crypto if x["source"] == "binance"][:2]:
        r2 = _with_sequence(copy.deepcopy(r), int(r["sequence"]) + 7_000_000)
        r2["payload"]["price"] = r2["payload"].pop("p")
        bad.append(r2)
    cases["invalid"] = [r["event_id"] for r in bad]
    # 5. Trade đúng mốc phút (:00.000) để kiểm cắt phút của gold.
    edge = _with_sequence(copy.deepcopy(crypto[0]), int(crypto[0]["sequence"]) + 8_000_000)
    edge = _retime(edge, start + timedelta(minutes=2))
    edge["ingest_time"] = iso_ms(start + timedelta(minutes=2, milliseconds=30))
    cases["minute_boundary"] = [edge["event_id"]]

    records = base + ooo + [edge] + bad + late
    records.sort(key=arrival_key)
    records += dups  # gửi lại sau cùng
    return records, {"anchor": iso_ms(start), "end": iso_ms(end + timedelta(seconds=700)), "seed": seed,
                     "cases": cases, "symbols": {s: sorted(v) for s, v in symbols.items()}}


def _with_sequence(rec: dict, seq: int) -> dict:
    rec["sequence"] = seq
    rec["event_id"] = f"{rec['source']}:{rec['symbol_native']}:{seq}"
    payload = rec["payload"]
    if rec["source"] == "binance":
        payload["t"] = seq
    elif rec["source"] == "coinbase":
        payload["trade_id"] = str(seq)
    elif rec["source"] == "kraken":
        payload["trade_id"] = seq
    else:
        payload["id"] = seq
    return rec


def _retime(rec: dict, event: datetime) -> dict:
    """Đổi event_time (giữ ingest_time) và mọi trường thời gian trong payload cho khớp."""
    event = floor_ms(event)
    rec["event_time"] = iso_ms(event)
    ms = int(event.timestamp() * 1000)
    payload = rec["payload"]
    if rec["source"] == "binance":
        payload["E"] = payload["T"] = ms
    elif rec["source"] == "coinbase":
        payload["time"] = iso_us(event)
    elif rec["source"] == "kraken":
        payload["timestamp"] = iso_us(event)
    return rec


# ---------------------------------------------------------------------- đáp án độc lập
def _payload_price_qty(rec: dict) -> tuple[Decimal, Decimal] | None:
    p = rec["payload"]
    try:
        if rec["source"] == "binance":
            return Decimal(p["p"]), Decimal(p["q"])
        if rec["source"] == "coinbase":
            return Decimal(p["price"]), Decimal(p["size"])
        if rec["source"] == "kraken":
            return Decimal(p["price"]), Decimal(p["qty"])
    except (KeyError, TypeError, ArithmeticError):
        return None
    return None


def symbol_std(canonical_symbol: str) -> str:
    base, quote = canonical_symbol.split("-")
    return f"{base}/USD" if quote in ("USD", "USDT", "USDC") else f"{base}/{quote}"


def expected_layers(records: list[dict], gate=None) -> dict:
    """Tính ĐỘC LẬP (Python + Decimal, không dùng Spark) số dòng từng tầng và OHLCV/spread kỳ vọng.

    Quy tắc lấy từ đặc tả silver/gold: contract hợp lệ -> bronze; crypto; bỏ trễ > 600 s
    (ingest - event); khử trùng (source, symbol, trade_id) giữ bản đến sớm nhất; gold theo phút event_ts."""
    if gate is None:
        from sinks import ContractGate

        gate = ContractGate()
    bronze, dlq = [], []
    for r in records:
        (dlq if gate.errors(r) else bronze).append(r)
    late, silver, seen = [], {}, set()
    for r in bronze:
        if r["source"] not in CRYPTO:
            continue
        lateness = (parse_ts(r["ingest_time"]) - parse_ts(r["event_time"])).total_seconds()
        if lateness > 600:
            late.append(r)
            continue
        key = (r["source"], r["symbol_native"], int(r["sequence"]))
        if key in seen:
            continue
        seen.add(key)
        silver[key] = r
    ohlcv: dict[tuple, dict] = {}
    groups: dict[tuple, list] = defaultdict(list)
    for r in silver.values():
        pq = _payload_price_qty(r)
        event = parse_ts(r["event_time"])
        minute = event.replace(second=0, microsecond=0)
        groups[(r["source"], symbol_std(r["symbol_canonical"]), minute)].append((event, int(r["sequence"]), *pq))
    for key, trades in groups.items():
        trades.sort(key=lambda t: (t[0], t[1]))
        volume = sum((t[3] for t in trades), Decimal(0))
        quote = sum((t[2] * t[3] for t in trades), Decimal(0))
        ohlcv[key] = {"open": trades[0][2], "high": max(t[2] for t in trades), "low": min(t[2] for t in trades),
                      "close": trades[-1][2], "volume": volume, "trade_count": len(trades),
                      "vwap": quote / volume if volume else None,
                      "first_trade_id": min(t[1] for t in trades), "last_trade_id": max(t[1] for t in trades)}
    spread: dict[tuple, dict] = {}
    by_minute: dict[tuple, dict[str, Decimal]] = defaultdict(dict)
    for (source, std, minute), row in ohlcv.items():
        by_minute[(std, minute)][source] = row["close"]
    for key, closes in by_minute.items():
        if len(closes) < 2:
            continue
        prices = sorted(closes.values())
        median = prices[1] if len(prices) == 3 else (prices[0] + prices[1]) / 2
        spread[key] = {"n_sources": len(closes), "median": median,
                       "spread_bps": float((prices[-1] - prices[0]) / median * 10000)}
    by_source: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for layer, rows in (("generated", records), ("bronze", bronze), ("dlq", dlq), ("late", late),
                        ("silver", list(silver.values()))):
        for r in rows:
            by_source[r.get("source", "?")][layer] += 1
    return {"generated": len(records), "dlq": len(dlq), "bronze": len(bronze),
            "vnstock_bronze": sum(r["source"] == "vnstock" for r in bronze),
            "silver_late_dropped": len(late),
            "silver_duplicates_dropped": sum(r["source"] in CRYPTO for r in bronze) - len(late) - len(silver),
            "silver": len(silver), "gold_ohlcv_rows": len(ohlcv), "gold_spread_rows": len(spread),
            "by_source": {k: dict(v) for k, v in sorted(by_source.items())},
            "ohlcv": ohlcv, "spread": spread}


def records_digest(records: list[dict]) -> str:
    h = hashlib.sha256()
    for r in records:
        h.update(json.dumps(r, sort_keys=True, separators=(",", ":")).encode())
    return h.hexdigest()


# ---------------------------------------------------------------------- gửi
class RawFileSink:
    """Ghi thêm file raw .jsonl.gz như producer thật (collector metric đọc thư mục này)."""

    def __init__(self, root: str):
        from common import RawWriter

        self._writers = {s: RawWriter(root, s, flush_seconds=2, file_per_process=True) for s in SOURCES}
        self.count = 0

    def write(self, record: dict) -> None:
        self._writers[record["source"]].write(record)
        self.count += 1

    def close(self) -> None:
        for w in self._writers.values():
            w.close()


def send(records: list[dict], *, kafka_sink=None, raw_sink=None, pace: str = "burst",
         max_lag_s: float = 0.0) -> dict:
    """Gửi theo thứ tự đến. pace=live: chờ tới đúng ingest_time (bản ghi quá khứ gửi ngay)."""
    started = time.perf_counter()
    first_live = None
    for rec in records:
        if pace == "live":
            due = parse_ts(rec["ingest_time"]).timestamp()
            wait = due - time.time()
            if wait > 0:
                first_live = first_live or rec["ingest_time"]
                if kafka_sink is not None:
                    kafka_sink.producer.poll(0)
                time.sleep(wait)
        if kafka_sink is not None:
            kafka_sink.write(rec)
        if raw_sink is not None:
            raw_sink.write(rec)
    elapsed = time.perf_counter() - started
    return {"sent": len(records), "elapsed_s": round(elapsed, 3),
            "send_rate_eps": round(len(records) / elapsed, 1) if elapsed > 0 else None,
            "first_paced_record": first_live, "max_lag_s": max_lag_s}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--profile", default="smoke", choices=["golden", *PROFILES])
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--symbols", default=str(ROOT / "config" / "symbols.json"))
    ap.add_argument("--eps", type=float, default=None, help="ghi đè số trade/giây cơ sở của profile")
    ap.add_argument("--minutes", type=float, default=None, help="ghi đè số phút phần live")
    ap.add_argument("--num-assets", type=int, default=None, help="số tài sản crypto (1-4)")
    ap.add_argument("--t0", default=None, help="mốc t0 ISO UTC (mặc định: bây giờ, làm tròn giây)")
    ap.add_argument("--kafka", default=None, help="bootstrap Kafka THỬ NGHIỆM")
    ap.add_argument("--namespace", default="synth", help="tiền tố topic (không được là raw/bronze/...)")
    ap.add_argument("--raw-out", default=None, help="thư mục file raw cho metrics-collector")
    ap.add_argument("--pace", choices=["burst", "live"], default="burst")
    ap.add_argument("--dry-run", action="store_true", help="chỉ sinh + tính đáp án, không gửi")
    ap.add_argument("--records-out", default=None, help="ghi bản ghi ra JSONL (để kiểm tra/tái lập)")
    ap.add_argument("--summary-out", default=None, help="ghi tóm tắt + ground truth ra JSON")
    args = ap.parse_args(argv)

    if args.profile == "golden":
        records, info = golden_dataset(args.seed if args.seed != 42 else 20260106, Path(args.symbols))
        truth, meta = [], {"profile": "golden", **info}
        expected = expected_layers(records)
        meta["expected"] = {k: v for k, v in expected.items() if k not in ("ohlcv", "spread")}
    else:
        t0 = parse_ts(args.t0) if args.t0 else datetime.now(timezone.utc).replace(microsecond=0)
        records, truth, meta = build_profile(PROFILES[args.profile], seed=args.seed, t0=t0,
                                             symbols_file=Path(args.symbols), eps=args.eps,
                                             minutes=args.minutes, num_assets=args.num_assets)
    by_source: dict[str, int] = defaultdict(int)
    for r in records:
        by_source[r["source"]] += 1
    summary: dict[str, Any] = {"meta": meta, "generated": len(records), "generated_by_source": dict(by_source),
                               "sha256": records_digest(records), "ground_truth": truth}
    if args.records_out:
        Path(args.records_out).parent.mkdir(parents=True, exist_ok=True)
        with open(args.records_out, "w", encoding="utf-8") as fh:
            for r in records:
                fh.write(json.dumps(r, ensure_ascii=False) + "\n")

    if not args.dry_run and (args.kafka or args.raw_out):
        from infra.replay.replayer import KafkaSink

        kafka_sink = KafkaSink(args.kafka, args.namespace) if args.kafka else None
        raw_sink = RawFileSink(args.raw_out) if args.raw_out else None
        try:
            summary["send"] = send(records, kafka_sink=kafka_sink, raw_sink=raw_sink, pace=args.pace)
        finally:
            if raw_sink is not None:
                raw_sink.close()
            if kafka_sink is not None:
                kafka_sink.close()  # ném lỗi nếu còn bản ghi chưa giao: không báo thành công giả
                summary["kafka"] = kafka_sink.summary()
        summary["raw_files_written"] = raw_sink.count if raw_sink else 0
    else:
        summary["send"] = None

    text = json.dumps(summary, ensure_ascii=False, indent=2, default=str)
    if args.summary_out:
        Path(args.summary_out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.summary_out).write_text(text, encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
