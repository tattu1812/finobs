"""Import validated envelopes into an isolated supplemental Iceberg table."""
import hashlib
import os
import re
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

import bronze_trades as bt


def main():
    name = os.environ["CAPTURE_TABLE"]
    if not re.fullmatch(r"iceberg\.supplemental\.trades_\d{8}_\d{4}", name):
        raise ValueError("Expected a dedicated capture table")
    path = Path("/capture/envelopes.txt")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    spark = SparkSession.builder.appName("FinObs-supplemental").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.supplemental")
        spark.sql(bt.DDL.replace(bt.TABLE, name))
        history = spark.sql(f"SELECT summary['capture.sha256'] FROM {name}.snapshots").collect()
        if history and [r[0] for r in history] != [digest]:
            raise ValueError("Table already contains another capture")
        if not history:
            raw = spark.read.text(str(path))
            for field, kind in (("topic", "string"), ("partition", "int"), ("offset", "long"),
                                ("timestamp", "timestamp")):
                raw = raw.withColumn(field, F.lit(None).cast(kind))
            rows = bt.bronze_columns(raw)
            (rows.writeTo(name).option("snapshot-property.capture.sha256", digest).append())
        spark.table(name).groupBy("source").count().show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
