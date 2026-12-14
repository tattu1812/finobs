"""Đọc các Parquet active của ngày pilot qua MinIO và kiểm offset đã commit của Spark test."""
from __future__ import annotations

import argparse
import io
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.e2e.real_audit import (  # noqa: E402
    SYMBOLS, TABLES, TOPICS, Env, catalog, event_window, read_json, validate_pack,
)
from tools.e2e.real_pilot import REPORTS  # noqa: E402


def read_offset(service: str, checkpoint: str):
    output = subprocess.check_output([
        "docker", "exec", f"finobs-it-{service}", "sh", "-ec",
        'cd "/checkpoints/$1"; n=$(ls -1 commits | sort -n | tail -1); echo "$n"; tail -1 "offsets/$n"',
        "sh", checkpoint,
    ]).splitlines()
    return int(output[0]), json.loads(output[1])


def read_object(uri: str) -> bytes:
    if not uri.startswith("s3://finobs-warehouse/") or ".." in uri.split("/"):
        raise ValueError("Object ngoài warehouse test")
    # Credentials chỉ nằm trong môi trường sẵn có của service, không xuất config, log hoặc alias.
    proc = subprocess.run([
        "docker", "exec", "finobs-it-minio", "sh", "-ec",
        'export MC_HOST_pilot="http://${MINIO_ROOT_USER}:${MINIO_ROOT_PASSWORD}@localhost:9000"; mc cat "pilot/$1"',
        "sh", uri.removeprefix("s3://"),
    ], capture_output=True)
    if proc.returncode:
        raise RuntimeError("MinIO read failed")
    return proc.stdout


def read_layer(env, layer, window):
    import pyarrow.parquet as pq

    db, table = TABLES[layer].split(".")
    objects = env.q(f'SELECT file_path, record_count, file_size_in_bytes, partition '
                    f'FROM iceberg.{db}."{table}$files" WHERE content = 0')
    trades = layer in ("bronze", "silver")
    ts = "event_ts" if trades else "minute"
    columns = [ts, "source", "symbol"] if trades else [ts, "symbol_std"]
    if layer == "ohlcv":
        columns += ["trade_count"]
    sizes = []
    rows = total_trades = 0
    lo, hi = window
    for obj in objects:
        day = obj["partition"][-1]
        if not lo.date().isoformat() <= day <= hi.date().isoformat():
            continue
        content = read_object(obj["file_path"])
        sizes.append(len(content))
        with pq.ParquetFile(io.BytesIO(content)) as parquet:
            if len(content) != obj["file_size_in_bytes"] or parquet.metadata.num_rows != obj["record_count"]:
                raise ValueError(f"Metadata không khớp Parquet {layer}")
            for batch in parquet.iter_batches(columns=columns, batch_size=8192, use_threads=False):
                for r in batch.to_pylist():
                    selected = (r["source"] in SYMBOLS and r["symbol"] == SYMBOLS[r["source"]][0]
                                if trades else r["symbol_std"] == "BTC/USD")
                    if selected and lo <= r[ts] < hi:
                        rows += 1
                        total_trades += r.get("trade_count", 0)
    result = dict(files=len(sizes), bytes=sum(sizes), smallest=min(sizes, default=0),
                  largest=max(sizes, default=0), rows=rows)
    if layer == "ohlcv":
        result["trade_count"] = total_trades
    return result


def checked_watermarks(audit: dict, state: dict) -> dict:
    after = state["after"]
    if audit["status"] != "PASS" or state["returncode"] != 0:
        raise ValueError("Replay hoặc đối soát chưa đạt")
    if set(after) != set(TOPICS) or any(set(parts) != {"0", "1", "2"} for parts in after.values()):
        raise ValueError("Thiếu topic hoặc partition của finobs-it")
    return after


def check(pack: Path) -> dict:
    run = REPORTS / f"pilot-{pack.name}"
    verify = read_json(run / "verify.json")
    validate_pack(pack, verify)
    env = Env(run)
    if env.e.get("COMPOSE_PROJECT_NAME") != "finobs-it":
        raise ValueError("Chỉ đọc finobs-it")
    window = event_window(verify)
    audit = read_json(run / "audit.json")
    after = checked_watermarks(audit, read_json(run / "replay-state.json"))
    current = catalog(env)
    if any(info["snapshot_id"] != audit["iceberg"][key]["snapshot_id"] or info["total-delete-files"] != 0
           for key, info in current.items()):
        raise ValueError("Snapshot đã đổi hoặc cần áp dụng delete file trước khi đếm")
    layers = {key: read_layer(env, key, window) for key in TABLES}
    b, marks = read_offset("bronze-stream", "bronze_trades")
    s, ref = read_offset("silver-gold", "silver_gold")
    lag = {topic: {pid: end - marks[topic][pid] for pid, end in offsets.items()}
           for topic, offsets in after.items() if topic.endswith(".trade")}
    caught_up = str(ref["snapshot_id"]) == audit["iceberg"]["bronze"]["snapshot_id"]
    passed = (all(layers[k]["rows"] == audit["expected"][k] for k in layers)
              and layers["ohlcv"]["trade_count"] == verify["expected"]["silver"]
              and all(diff == 0 for parts in lag.values() for diff in parts.values()) and caught_up)
    return dict(status="PASS" if passed else "FAIL", at=datetime.now(timezone.utc).isoformat(),
                layers=layers, bronze_batch=b, silver_batch=s, lag_by_partition=lag,
                silver_offset=ref, latest_bronze_snapshot=caught_up)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pack", type=Path, required=True)
    args = parser.parse_args()
    result = check(args.pack)
    with (REPORTS / f"pilot-{args.pack.name}" / "storage.json").open("x", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=2)
        f.write("\n")
    print(json.dumps(result))
    raise SystemExit(0 if result["status"] == "PASS" else 1)
