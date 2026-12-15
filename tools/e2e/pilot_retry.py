"""Kiểm tra MERGE lặp cho phút có nhiều ID trùng nhất của pilot. Chỉ chạy Spark local --network none."""

from __future__ import annotations

import gzip
import hashlib
import json
import sys
import tempfile
from pathlib import Path
from unittest import mock

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "platform" / "streaming")]
import silver_gold as sg  # noqa: E402

from tests.test_silver_gold import GoldFreshAcrossSessionsTest  # noqa: E402

MINUTE = "2026-12-05T11:06"


def sample(pack: Path):
    manifest = json.loads((pack / "manifest.json").read_bytes())
    rows = []
    for src in ("binance", "coinbase"):
        path = pack / f"{src}.jsonl.gz"
        if hashlib.sha256(path.read_bytes()).hexdigest() != manifest["sources"][src]["sha256"]:
            raise ValueError("Sai checksum input")
        with gzip.open(path, "rb") as f:
            for line in f:
                if MINUTE.encode() in line:
                    row = json.loads(line)
                    if row["event_time"].startswith(MINUTE):
                        rows.append(row)
    rows.sort(key=lambda r: (r["event_time"], int(r["sequence"])))
    if len(rows) - len({r["event_id"] for r in rows}) != 8:
        raise ValueError("Sai tập bản trùng")
    return rows


def check(spark, folder, rows):
    spark.conf.set("spark.sql.catalog.retry", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.retry.type", "hadoop")
    spark.conf.set("spark.sql.catalog.retry.warehouse", f"file://{folder}")
    for name in ("silver", "gold"):
        spark.sql(f"CREATE NAMESPACE retry.{name}")
    for table, ddl in sg.DDL.items():
        if table != sg.SYMBOL_MAP:
            spark.sql(ddl.replace("iceberg.", "retry."))
    expected = len({r["event_id"] for r in rows})
    before = {}
    counts = []
    # Offset trong bộ thử cục bộ là chỉ số hàng, cả hai lượt dùng cùng batch.
    bronze = GoldFreshAcrossSessionsTest().bronze(spark, rows)
    with mock.patch.multiple(sg, SILVER="retry.silver.trades", OHLCV="retry.gold.ohlcv_1m",
                             SPREAD="retry.gold.cross_exchange_spread"):
        for attempt in (1, 2):
            sg.process_bronze_batch(bronze, mock.Mock())
            values = {}
            for name, table in (("silver", sg.SILVER), ("ohlcv", sg.OHLCV), ("spread", sg.SPREAD)):
                df = spark.table(table).drop("silver_ts", "updated_at")
                values[name] = sorted(df.toJSON().collect())
            counts.append({name: len(items) for name, items in values.items()})
            if counts[-1] != {"silver": expected, "ohlcv": 2, "spread": 1}:
                raise RuntimeError("Sai số dòng sau MERGE")
            if attempt == 2 and values != before:
                raise RuntimeError("Dữ liệu nghiệp vụ thay đổi sau khi xử lý lại")
            before = values
    return dict(status="PASS", minute=MINUTE + ":00Z", input=len(rows), duplicate_ids=len(rows) - expected,
                attempts=counts, differences=0, excluded=["silver_ts", "updated_at"], catalog="temporary local")


if __name__ == "__main__":
    events = sample(Path(sys.argv[1]))
    session = (SparkSession.builder.master("local[1]").appName("pilot-retry")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.defaultCatalog", "spark_catalog")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    with tempfile.TemporaryDirectory() as temp:
        try:
            print("PILOT_RESULT " + json.dumps(check(session, temp, events)), flush=True)
        finally:
            session.stop()
