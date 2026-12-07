"""Deterministic offline replay for the recorded demonstration (synthetic trades)."""
from datetime import datetime, timedelta, timezone

from infra.replay.replayer import DryRunSink, ReplayConfig, replay_records
from observability.detectors.cross_source import CrossSourceDetector
from observability.detectors.features import iso_ms, records_to_observations
from observability.detectors.suite import load_config
from observability.rca.methods import diagnose


def fixture_trades():
    start = datetime(2026, 11, 25, 15, tzinfo=timezone.utc)
    for minute in range(85):
        ts = iso_ms(start + timedelta(minutes=minute))
        for source, symbol in (("binance", "BTCUSDT"), ("coinbase", "BTC-USD"), ("kraken", "BTC/USD")):
            price = 60000 + minute
            if source == "coinbase" and 75 <= minute < 80:
                price *= 1.05
            yield {"sequence": minute, "ingest_time": ts, "event_time": ts, "source": source,
                   "symbol_native": symbol, "symbol_canonical": symbol, "event_id": f"{source}:{minute}",
                   "payload": {"trade_id": minute, "price": str(price)}}


def snapshot():
    sink = DryRunSink(capture=True)
    replay_records(fixture_trades(), ReplayConfig(namespace="replay.demo", speed=0), sink=sink)
    obs = records_to_observations(sink.records)
    cfg = dict(load_config()["cross_source_c1"])
    cfg.pop("enabled", None)
    detector = CrossSourceDetector(**cfg)
    alerts = detector.detect(obs)
    if not alerts:
        raise RuntimeError("Synthetic drift produced no C1 alert")
    first = alerts[0]
    end = iso_ms(datetime.fromisoformat(first.ts.replace("Z", "+00:00")) + timedelta(minutes=5))
    by_node = {}
    for alert in alerts:
        if alert.ts <= end:
            by_node.setdefault(alert.asset, alert.ts)
    edges = {(o["asset"], "finobs:bronze.trades_raw") for o in obs}
    ranked = diagnose([o for o in obs if o["ts"] <= end], first.ts, edges, by_node)
    diagnostic = next(d for d in detector.last_diagnostics if d["ts"] == first.ts)
    return {"mode": "synthetic_replay", "incidents": [{"id": "demo-001", "detected_at": first.ts,
            "detector": first.detector, "alert_evidence": first.evidence, "candidates": ranked["hybrid"]}],
            "trust": [{"source": source, "ts": first.ts, "trust_score": item["trust_score"]}
                      for source, item in diagnostic["sources"].items()]}

