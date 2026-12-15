"""Exercise the actual FastAPI route using an isolated, synthetic producer publication."""
from datetime import datetime, timedelta, timezone
from importlib.util import find_spec
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

NOW = datetime(2026, 12, 15, 3, 24, 30, tzinfo=timezone.utc)


def at(seconds):
    return (NOW + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def publication(symbols):
    waiting = dict(status="connecting", last_event_at=None, last_received_at=None, live_count=0, snapshot_count=0)
    active = dict(status="live", last_event_at=at(-2), last_received_at=at(-1), live_count=1, snapshot_count=0)
    bar = dict(minute=at(-30), open="50000.12345678", high="50000.12345678", low="50000.12345678",
               close="50000.12345678", volume="0.00000001", trade_count=1, snapshot_count=0)
    sources, items = {}, []
    for source in ("binance", "coinbase", "kraken", "vnstock"):
        feed = active if source == "binance" else waiting
        sources[source] = dict(feed, invalid_count=0, duplicate_count=0, reconnects=0)
        for symbol in symbols[source]:
            canonical = symbol.replace("/", "-").replace("USDT", "-USDT")
            if source == "vnstock":
                canonical += "-VND"
            trading = source == "binance" and symbol == "BTCUSDT"
            items.append(dict(active if trading else waiting, source=source, symbol=symbol,
                              symbol_canonical=canonical, quote=canonical.split("-")[-1],
                              close=bar["close"] if trading else None, trade_count=int(trading),
                              candles=[bar] if trading else []))
    return dict(version=1, started_at=at(-60), updated_at=at(0), expires_at=at(300),
                running=True, sources=sources, items=items)


@unittest.skipUnless(find_spec("duckdb"), "install requirements-history.txt")
class LiveMarketAPITest(unittest.TestCase):
    def setUp(self):
        from fastapi.testclient import TestClient

        import api.live_market as live
        from api.history import app

        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path = folder / "market.json"
        self.live = live
        self.enterContext(patch.object(live, "LIVE_DIR", folder))
        self.enterContext(patch.object(live, "datetime", wraps=datetime)).now.return_value = NOW
        # Deliberately avoid the app lifespan so no actual archive or network is needed.
        self.client = TestClient(app)
        self.addCleanup(self.client.close)
        self.data = publication(live.SOURCES)

    def save(self):
        self.path.write_bytes(json.dumps(self.data).encode())

    def read(self):
        response = self.client.get("/demo/live")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["Cache-Control"], "no-store")
        self.assertEqual(response.json()["mode"], "live")
        return response.json()

    def test_snapshot_with_exact_prices_and_no_private_fields(self):
        ticker = next(t for t in self.data["items"] if t["symbol"] == "BTCUSDT")
        for obj in (self.data, self.data["sources"]["binance"], ticker, ticker["candles"][0]):
            obj["payload"] = "private-test-value"
        self.save()
        result = self.read()
        self.assertEqual(result["state"], "running")
        self.assertNotIn("private-test-value", json.dumps(result))
        rows = result["publication"]["items"]
        self.assertEqual(len(rows), 40)
        btc = next(row for row in rows if row["symbol"] == "BTCUSDT")
        self.assertEqual(btc["close"], "50000.12345678")
        self.assertEqual(btc["candles"][0]["volume"], "0.00000001")
        self.assertTrue(all(row["close"] is None for row in rows if not row["candles"]))

    def test_stale_source_retains_its_own_status_while_heartbeat_is_fresh(self):
        self.data["sources"]["binance"].update(status="stale", last_event_at=at(-100))
        self.save()
        result = self.read()
        self.assertEqual(result["state"], "running")
        self.assertEqual(result["publication"]["sources"]["binance"]["status"], "stale")

    def test_heartbeat_boundaries_and_automatic_expiry(self):
        for seconds, expected in [(-15, "running"), (5, "running"), (-16, "expired"), (6, "expired")]:
            with self.subTest(seconds=seconds):
                self.data.update(updated_at=at(seconds))
                self.save()
                self.assertEqual(self.live.current_market(self.path, NOW).state, expected)

    def test_expired_stopped_and_timed_out_feeds_cannot_appear_live(self):
        for fields, state in [({"updated_at": at(-16)}, "expired"), ({"running": False}, "stopped"),
                              ({"expires_at": at(0)}, "stopped")]:
            with self.subTest(fields=fields):
                self.data = publication(self.live.SOURCES)
                self.data.update(fields)
                self.save()
                result = self.read()
                self.assertEqual(result["state"], state)
                pub = result["publication"]
                self.assertFalse(pub["running"])
                self.assertEqual({row["status"] for row in pub["items"]}, {"stopped"})
                self.assertEqual({src["status"] for src in pub["sources"].values()}, {"stopped"})

    def test_unavailable_file_never_reuses_the_last_response(self):
        self.save()
        self.assertEqual(self.read()["state"], "running")
        self.path.unlink()
        self.assertEqual(self.read()["state"], "unavailable")
        for raw in (b"{", b"null", json.dumps(self.data).encode() + b" " * 2_000_001):
            self.path.write_bytes(raw)
            result = self.read()
            self.assertEqual(result["state"], "unavailable")
            self.assertIsNone(result["publication"])

    def test_invalid_schema_and_instrument_whitelist(self):
        for bad in ("version", "unknown", "missing", "duplicate", "status", "candles", "market", "naive", "count"):
            with self.subTest(bad=bad):
                data = self.data = publication(self.live.SOURCES)
                ticker = next(row for row in data["items"] if row["candles"])
                if bad == "version":
                    data["version"] = 99
                elif bad == "unknown":
                    ticker["symbol"] = "UNLISTED"
                elif bad == "missing":
                    data["items"].pop()
                elif bad == "duplicate":
                    data["items"][-1] = data["items"][0]
                elif bad == "status":
                    ticker["status"] = "unknown"
                elif bad == "candles":
                    ticker["candles"] *= 61
                elif bad == "market":
                    data["sources"]["alien"] = data["sources"].pop("kraken")
                elif bad == "naive":
                    data["updated_at"] = "2026-12-15T03:24:30"
                elif bad == "count":
                    ticker["live_count"] = -1
                self.save()
                self.assertEqual(self.read()["state"], "unavailable")

    def test_cors_is_limited_to_loopback_dashboards_even_when_unavailable(self):
        trusted = [f"http://{host}:{port}" for host in ("localhost", "127.0.0.1") for port in (8501, 8502)]
        for origin in [*trusted, "http://localhost:8503", "https://example.org", "null", None]:
            with self.subTest(origin=origin):
                response = self.client.get("/demo/live", headers={"Origin": origin} if origin else {})
                self.assertEqual(response.headers.get("Access-Control-Allow-Origin"),
                                 origin if origin in trusted else None)
                self.assertEqual(response.headers["Vary"], "Origin")
                self.assertEqual(response.headers["Cache-Control"], "no-store")
        self.assertEqual(self.client.post("/demo/live").status_code, 405)
