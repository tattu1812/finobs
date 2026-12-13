"""Tái hiện có kiểm soát lỗi tranh chấp catalog (BUG-15) trên stack TEST — A/B theo ``CATALOG_CLIENTS``.

Mỗi luồng commit liên tục vào MỘT bảng riêng trong schema ``iceberg.it_stress`` (qua Trino → Iceberg REST),
nên không có xung đột Iceberg giữa các luồng: lỗi nào xuất hiện là của tầng catalog (SQLite JDBC).
Đếm lỗi INSERT và số dòng ``SQLITE_BUSY`` mới trong log ``finobs-it-iceberg-rest`` trong khoảng chạy.

    python tools/e2e/catalog_stress.py --threads 6 --commits 25 --out reports/integration/<run>/stress-A.json

Chỉ chạm stack ``finobs-it`` (cổng Trino lấy từ .env.it). Bảng ``it_stress.*`` bị xóa khi kết thúc.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from tools.e2e import stack  # noqa: E402
from tools.e2e.run_e2e import TrinoClient  # noqa: E402

CONTAINER = "finobs-it-iceberg-rest"


def busy_lines(since: str) -> int:
    out = subprocess.run(["docker", "logs", "--since", since, CONTAINER], capture_output=True, text=True,
                         encoding="utf-8", errors="replace")
    text = out.stdout + out.stderr
    return text.count("SQLITE_BUSY")


def catalog_clients() -> str:
    out = subprocess.run(["docker", "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", CONTAINER],
                         capture_output=True, text=True)
    for line in out.stdout.splitlines():
        if line.startswith("CATALOG_CLIENTS="):
            return line.split("=", 1)[1]
    return "(mặc định của JdbcCatalog)"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--threads", type=int, default=6)
    ap.add_argument("--commits", type=int, default=25, help="số INSERT mỗi luồng")
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args(argv)
    env = stack.env()
    if env.get("COMPOSE_PROJECT_NAME", "finobs-it") != "finobs-it":
        print("Từ chối: chỉ chạy trên stack finobs-it", file=sys.stderr)
        return 2
    url = stack.urls(env)["trino"]
    admin = TrinoClient(url, timeout=120)
    since = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    admin.query("CREATE SCHEMA IF NOT EXISTS iceberg.it_stress")
    for i in range(args.threads):
        admin.query(f"CREATE TABLE IF NOT EXISTS iceberg.it_stress.t{i} (k integer, ts timestamp(6) with time zone)")
    errors: Counter = Counter()
    ok = Counter()
    lock = threading.Lock()

    def worker(i: int) -> None:
        client = TrinoClient(url, timeout=120)
        for n in range(args.commits):
            try:
                client.query(f"INSERT INTO iceberg.it_stress.t{i} VALUES ({n}, current_timestamp)")
                with lock:
                    ok[i] += 1
            except Exception as exc:  # noqa: BLE001 — đếm loại lỗi
                msg = str(exc)
                kind = ("catalog_500" if "500" in msg or "ServiceFailure" in msg
                        else "commit_state_unknown" if "CommitStateUnknown" in msg else msg[:120])
                with lock:
                    errors[kind] += 1

    started = time.monotonic()
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(args.threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.monotonic() - started
    cleanup_errors = []
    for stmt in [f"DROP TABLE IF EXISTS iceberg.it_stress.t{i}" for i in range(args.threads)] + [
            "DROP SCHEMA IF EXISTS iceberg.it_stress"]:
        for _attempt in range(5):  # dọn bảng cũng đi qua catalog: lỗi ở đây cũng là bằng chứng tranh chấp
            try:
                admin.query(stmt)
                break
            except Exception as exc:  # noqa: BLE001
                cleanup_errors.append(f"{stmt}: {str(exc)[:120]}")
                time.sleep(1)
    busy = busy_lines(since)
    result = {"catalog_clients": catalog_clients(), "threads": args.threads, "commits_per_thread": args.commits,
              "attempted": args.threads * args.commits, "succeeded": sum(ok.values()),
              "failed": sum(errors.values()), "errors": dict(errors), "cleanup_errors": cleanup_errors,
              "sqlite_busy_log_lines": busy, "elapsed_s": round(elapsed, 1), "since": since}
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
