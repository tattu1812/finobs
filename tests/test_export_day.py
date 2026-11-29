"""Đóng gói ngày dữ liệu thật (DE-3, Sprint 6): khử trùng, cứu file gzip cụt, manifest, SHA-256."""

from __future__ import annotations

import gzip
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "platform" / "batch"))

import export_day as ed  # noqa: E402

DAY = "2026-11-25"


def _rec(i: int, minute: int, source: str = "binance") -> dict:
    ts = f"{DAY}T10:{minute:02d}:{i % 60:02d}.000Z"
    return {"event_id": f"{source}:BTCUSDT:{i}", "source": source, "symbol_native": "BTCUSDT",
            "symbol_canonical": "BTC-USDT", "event_time": ts, "ingest_time": ts, "sequence": i,
            "payload": {"p": "1.00000000", "q": "1.00000000", "t": i}}


def _write_gz(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(r) + "\n")


class ExportDayTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.raw = Path(self.tmp.name) / "raw"
        self.out = Path(self.tmp.name) / "out"
        day_dir = self.raw / "binance" / DAY
        _write_gz(day_dir / "10.1.jsonl.gz", [_rec(i, i // 10) for i in range(40)])
        # File thứ hai trùng 10 bản ghi cuối của file đầu (producer khởi động lại) rồi bị cụt đuôi.
        cut = day_dir / "10.2.jsonl.gz"
        _write_gz(cut, [_rec(i, i // 10) for i in range(30, 400)])
        data = cut.read_bytes()
        cut.write_bytes(data[: len(data) - 40])
        ops = self.raw / "_ops" / "producer.ops.jsonl"
        ops.parent.mkdir(parents=True)
        ops.write_text("\n".join(json.dumps(e) for e in [
            {"ts": f"{DAY}T10:00:00Z", "kind": "clock_offset", "ntp_offset_ms": 1900.0},
            {"ts": f"{DAY}T10:10:00Z", "kind": "clock_offset", "ntp_offset_ms": 12.0},
            {"ts": "2026-11-26T00:00:00Z", "kind": "clock_offset", "ntp_offset_ms": 5000.0},
        ]), encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def test_default_keeps_natural_duplicates(self):
        info = ed.export_day(self.raw, DAY, self.out, ["binance"])["sources"]["binance"]
        self.assertEqual(info["records"], info["records_read"])   # luồng đúng như producer nhận
        self.assertGreaterEqual(info["duplicates"], 10)
        self.assertEqual(info["duplicates_removed"], 0)

    def test_dedup_salvage_and_manifest(self):
        m = ed.export_day(self.raw, DAY, self.out, ["binance", "coinbase"], dedupe=True)
        info = m["sources"]["binance"]
        self.assertNotIn("coinbase", m["sources"])  # không có thư mục thì bỏ qua
        self.assertEqual(len(info["truncated_files"]), 1)
        self.assertGreater(info["records"], 40)          # cứu được phần trước chỗ cụt
        self.assertEqual(info["records"] + info["duplicates_removed"], info["records_read"])
        self.assertGreaterEqual(info["duplicates_removed"], 10)
        self.assertTrue(info["is_partial_day"])
        self.assertTrue(info["gaps"])  # đầu ngày tới 10:00 không có dữ liệu
        self.assertEqual(m["clock"]["skewed_samples"], 1)  # chỉ tính mẫu đúng ngày
        self.assertFalse(m["clock"]["latency_trustworthy"])

        with gzip.open(self.out / DAY / "binance.jsonl.gz", "rt", encoding="utf-8") as fh:
            rows = [json.loads(line) for line in fh]
        ids = [r["event_id"] for r in rows]
        self.assertEqual(len(ids), len(set(ids)))
        # giữ thứ tự đến: file 10.1 trước, phần mới của 10.2 sau (bỏ 10 bản trùng)
        self.assertEqual(ids[:40], [f"binance:BTCUSDT:{i}" for i in range(40)])
        self.assertEqual(ids[40], "binance:BTCUSDT:40")

    def test_sha256_reproducible_and_verify(self):
        first = ed.export_day(self.raw, DAY, self.out, ["binance"], dedupe=True)["sources"]["binance"]["sha256"]
        second = ed.export_day(self.raw, DAY, self.out, ["binance"], dedupe=True)["sources"]["binance"]["sha256"]
        self.assertEqual(first, second)
        self.assertEqual(ed.verify_day(self.out, DAY), [])
        (self.out / DAY / "binance.jsonl.gz").write_bytes(b"hong")
        self.assertTrue(ed.verify_day(self.out, DAY))

    def test_gaps_cover_whole_day_edges(self):
        gaps = ed._gaps([f"{DAY}T00:00", f"{DAY}T00:01", f"{DAY}T23:59"], DAY)
        self.assertEqual(len(gaps), 1)
        self.assertEqual(gaps[0]["from"], f"{DAY}T00:02:00Z")
        self.assertEqual(ed._gaps([f"{DAY}T{h:02d}:{m:02d}" for h in range(24) for m in range(60)], DAY), [])


if __name__ == "__main__":
    unittest.main()
