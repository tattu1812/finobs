"""Compare the out-of-core D+1 implementation to the project's reference C2 algorithm."""
from __future__ import annotations

from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import zipfile

try:
    import duckdb  # noqa: F401
    import numpy as np
    import pyarrow  # noqa: F401
except ImportError:
    np = None
else:
    from evaluation.bench import real_c2 as c2
    from observability.reconcile.reconcile import reconcile_symbol


def make(ids):
    return np.array([ids, [110000000] * len(ids), [2] * len(ids), [c2.epoch(c2.DAY) + 1700] * len(ids)],
                    dtype=np.int64)


def as_rows(a):
    return [dict(trade_id=int(i), price=Decimal(int(p)) / c2.SCALE, qty=Decimal(int(q)) / c2.SCALE,
                 trade_ts_ms=int(t), event_ts_ms=int(t)) for i, p, q, t in a.T]


@unittest.skipUnless(np is not None, "requires DuckDB, Arrow and NumPy")
class RealC2Tests(unittest.TestCase):
    def test_matches_reference_even_when_unequal_chunks_and_missing_edges(self):
        a = make([2, 4, 5, 6, 8, 9])
        b = make([1, 2, 3, 4, 6, 7, 8, 9, 10])
        a[1, 0] += 1
        a[2, 0] += 1
        a[3, 1] += c2.TOL["time_tolerance_ms"]
        a[3, 3] += c2.TOL["time_tolerance_ms"] + 1
        result = reconcile_symbol(as_rows(a), as_rows(b), c2.SYMBOL, c2.TOL)
        for size in (1, 2, 3, 6):
            with self.subTest(size=size):
                stream = [a[:, k:k+size] for k in range(0, a.shape[1], size)]
                got = c2.window(c2.compare(stream, np.array_split(b, 3, axis=1), c2.DAY))
                self.assertEqual(got["matched"], result.matched)
                self.assertEqual(got["missing"], len(result.missing_in_stream))
                self.assertEqual(got["extra"], len(result.extra_in_stream))
                self.assertEqual(got["detection_coverage"], result.detection_coverage)
                self.assertEqual(got["detection_coverage"], 0.5)
                self.assertEqual(got["mismatch"], 2)
                self.assertEqual(got["price_mismatch"] + got["qty_mismatch"] + got["time_mismatch"],
                                 len(result.value_mismatches))

    def test_no_missing_means_undefined_detection_coverage(self):
        d = make([2, 4])
        report = c2.window(c2.compare([d], [d], c2.DAY))
        self.assertEqual(report["match_ratio"], 1)
        self.assertIsNone(report["detection_coverage"])

    def test_fail_closed_invalid_input(self):
        bad_day = make([1])
        bad_day[3, 0] = c2.epoch(c2.DAY) + c2.DAY_MS
        for chunks in ([], [bad_day], [make([2, 2])], [make([3]), make([2])]):
            with self.assertRaises(ValueError):
                c2.compare(chunks, [make([1, 2])], c2.DAY)
            with self.assertRaises(ValueError):
                c2.compare([make([1, 2])], chunks, c2.DAY)

    def test_archive_verification_and_exact_eight_digits(self):
        with TemporaryDirectory() as folder:
            archive = Path(folder) / c2.official.file_name(c2.SYMBOL, c2.DAY)
            stamp = c2.epoch(c2.DAY) * 1000 + 1999
            with zipfile.ZipFile(archive, "w") as z:
                z.writestr(archive.stem + ".csv", f"6,41234.12345678,0.00000001,0.01,{stamp},False,True\n")
            check = archive.with_suffix(".zip.CHECKSUM")
            check.write_text("0" * 64)
            with self.assertRaises(c2.official.ChecksumMismatch):
                c2.fetch(c2.DAY, Path(folder))
            check.write_text(sha256(archive.read_bytes()).hexdigest() + "  " + archive.name)
            path, _, _ = c2.fetch(c2.DAY, Path(folder))
            row = next(c2.batches(path))
            self.assertEqual(row[:, 0].tolist(), [6, 4123412345678, 1, stamp // 1000])

    def test_gap_inside_hour_not_in_half_open_end(self):
        a = make([1, 4])
        b = make([1, 2, 3, 4])
        base = c2.epoch(c2.DAY) + 11 * 3600000
        a[3, :] = [base, base + 3600001]
        b[3, :] = [base, base + 3599999, base + 3600000, base + 3600001]
        totals = c2.compare([a], [b], c2.DAY)
        self.assertEqual(c2.window(totals, 660, 720)["missing"], 1)
        self.assertEqual(c2.window(totals, 720, 780)["missing"], 1)
        self.assertEqual(c2.window(totals)["missing"], 2)

    def test_volume_buckets_by_source_timestamp(self):
        a = make([1, 2])
        b = make([1, 2])
        a[3, 1] = c2.epoch(c2.DAY) + 3600000
        b[3, 1] = a[3, 1] - 1
        counts = c2.compare([a], [b], c2.DAY)
        report = c2.window(counts)
        self.assertEqual(report["matched"], 2)
        hours = c2.hourly_volume(counts)
        self.assertEqual(len(hours), 24)
        self.assertEqual(hours[0]["volume_delta"], 1)
        self.assertEqual(hours[1]["volume_delta"], -1)
        self.assertEqual(sum(i["volume_delta"] for i in hours), 0)

    def test_aggregating_days_requires_complete_hourly_breakdown(self):
        totals = c2.compare([make([2, 4])], [make([1, 2, 3, 4])], c2.DAY)
        hours = c2.hourly_volume(totals)
        day = dict(c2.window(totals), date=c2.DAY.isoformat(), active_minutes=1, late=0,
                   hourly_volume=hours)
        with self.assertRaises(ValueError):
            c2.aggregate([day, day])
        for invalid in [hours[:-1], hours[:-1] + [hours[1]], [dict(hours[0], volume_delta=1)] + hours[1:],
                        [dict(hours[0], stream_count=1, volume_delta=3)] + hours[1:]]:
            with self.assertRaises(ValueError):
                c2.aggregate([dict(day, hourly_volume=invalid)])
        with patch.object(c2, "file_hash", return_value="test"):
            report = c2.aggregate([day])
        self.assertEqual(report["totals"]["equal_volume_hours"], 23)
        self.assertEqual(report["totals"]["undetected_edges"], 1)
        self.assertEqual(report["totals"]["detection_coverage"], 0.5)
