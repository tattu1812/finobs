"""Quản lý stack integration test CÁCH LY (project Compose finobs-it).

    python tools/e2e/stack.py up [--ops]          # dựng stack test (không chạy producer thật)
    python tools/e2e/stack.py health [--wait 600] # chờ/kiểm tra dịch vụ sẵn sàng, in JSON
    python tools/e2e/stack.py ps | logs [svc] | stop | down [--volumes]

Mọi lệnh LUÔN có ``-p finobs-it`` và hai file compose (gốc + infra/docker-compose.it.yml): không thể
chạm container/volume của stack thật (project finobs). ``down --volumes`` chỉ xóa volume finobs-it_*.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.e2e.preflight import ENV_IT, read_env  # noqa: E402

PROJECT = "finobs-it"
CORE_LONG_RUNNING = ["kafka", "minio", "iceberg-rest", "trino", "spark-master", "spark-worker", "bronze-stream",
                     "silver-gold", "metrics-postgres", "metrics-collector", "detector-runner", "prometheus",
                     "alertmanager", "alert-sink"]
INIT_SERVICES = ["kafka-init", "minio-init", "iceberg-init"]


def compose_cmd(*args: str, profiles: list[str] | None = None) -> list[str]:
    cmd = ["docker", "compose", "-p", PROJECT, "--env-file", str(ENV_IT),
           "-f", str(ROOT / "infra" / "docker-compose.yml"), "-f", str(ROOT / "infra" / "docker-compose.it.yml")]
    for p in profiles or []:
        cmd += ["--profile", p]
    return cmd + list(args)


def compose(*args: str, profiles: list[str] | None = None, check: bool = True, capture: bool = False,
            timeout: float | None = None) -> subprocess.CompletedProcess:
    cmd = compose_cmd(*args, profiles=profiles)
    proc = subprocess.run(cmd, cwd=ROOT, text=True, encoding="utf-8", errors="replace",
                          capture_output=capture, timeout=timeout)
    if check and proc.returncode != 0:
        raise RuntimeError(f"Lệnh lỗi ({proc.returncode}): {' '.join(cmd[-6:])}\n{(proc.stderr or '')[-2000:]}")
    return proc


def env() -> dict[str, str]:
    return read_env(ENV_IT)


def urls(e: dict[str, str] | None = None) -> dict[str, str]:
    e = e or env()
    return {
        "kafka": f"localhost:{e.get('KAFKA_PORT', '19092')}",
        "trino": f"http://localhost:{e.get('IT_TRINO_PORT', '18081')}",
        "iceberg_rest": f"http://localhost:{e.get('IT_ICEBERG_PORT', '18181')}",
        "minio_console": f"http://localhost:{e.get('MINIO_CONSOLE_PORT', '29001')}",
        "spark_ui": f"http://localhost:{e.get('SPARK_UI_PORT', '18082')}",
        "metric_store_dsn": (f"postgresql://finobs:{e.get('METRICS_DB_PASSWORD', '')}@localhost:"
                             f"{e.get('METRICS_DB_PORT', '15435')}/finobs_metrics"),
        "prometheus": f"http://localhost:{e.get('IT_PROMETHEUS_PORT', '19090')}",
        "alertmanager": f"http://localhost:{e.get('ALERTMANAGER_PORT', '19093')}",
        "alert_sink": f"http://localhost:{e.get('IT_ALERT_SINK_PORT', '19094')}",
        "grafana": f"http://localhost:{e.get('IT_GRAFANA_PORT', '13000')}",
        "marquez": f"http://localhost:{e.get('IT_MARQUEZ_PORT', '15000')}",
        "api": f"http://localhost:{e.get('IT_API_PORT', '18090')}",
    }


def redact(dsn: str) -> str:
    """DSN không lộ mật khẩu trong log/báo cáo."""
    if "://" in dsn and "@" in dsn:
        scheme, rest = dsn.split("://", 1)
        creds, host = rest.split("@", 1)
        user = creds.split(":", 1)[0]
        return f"{scheme}://{user}:***@{host}"
    return dsn


def http_ok(url: str, timeout: float = 3.0, contains: str | None = None) -> tuple[bool, str]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            body = resp.read(4096).decode("utf-8", "replace")
            ok = 200 <= resp.status < 300 and (contains is None or contains in body)
            return ok, f"HTTP {resp.status}"
    except Exception as exc:  # noqa: BLE001
        return False, type(exc).__name__ + ": " + str(exc)[:120]


def container_states() -> dict[str, dict]:
    proc = compose("ps", "-a", "--format", "json", check=False, capture=True)
    states: dict[str, dict] = {}
    for line in (proc.stdout or "").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rows = json.loads(line)
        except json.JSONDecodeError:
            continue
        for row in rows if isinstance(rows, list) else [rows]:
            states[row.get("Service")] = {"state": row.get("State"), "health": row.get("Health") or "",
                                          "status": row.get("Status"), "name": row.get("Name"),
                                          "exit_code": row.get("ExitCode")}
    return states


def logs(service: str, tail: int = 200) -> str:
    proc = compose("logs", "--no-color", "--tail", str(tail), service, check=False, capture=True)
    return (proc.stdout or "") + (proc.stderr or "")


def health(e: dict[str, str] | None = None) -> dict:
    """Một lần kiểm tra mọi dịch vụ lõi. ready = tất cả đều sẵn sàng."""
    e = e or env()
    u = urls(e)
    states = container_states()
    checks: dict[str, dict] = {}
    for svc in CORE_LONG_RUNNING:
        st = states.get(svc, {})
        running = st.get("state") == "running"
        healthy = st.get("health") in ("", "healthy")
        checks[svc] = {"container": st.get("status", "missing"), "ok": running and healthy}
    for svc in INIT_SERVICES:
        st = states.get(svc, {})
        checks[svc] = {"container": st.get("status", "missing"),
                       "ok": st.get("state") == "exited" and str(st.get("exit_code")) == "0"}
    probes = {
        "trino": (f"{u['trino']}/v1/info", '"starting":false'),
        "iceberg-rest": (f"{u['iceberg_rest']}/v1/config", None),
        "prometheus": (f"{u['prometheus']}/-/ready", None),
        "alertmanager": (f"{u['alertmanager']}/-/healthy", None),
        "alert-sink": (f"{u['alert_sink']}/", None),
    }
    for svc, (url, needle) in probes.items():
        ok, detail = http_ok(url, contains=needle)
        checks.setdefault(svc, {})["probe"] = detail
        checks[svc]["ok"] = checks[svc].get("ok", True) and ok
    try:
        import psycopg

        with psycopg.connect(u["metric_store_dsn"], connect_timeout=3) as conn, conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM information_schema.tables WHERE table_name IN "
                        "('metric_observations','alerts','contract_violation_samples')")
            n = cur.fetchone()[0]
        checks["metrics-postgres"]["probe"] = f"{n}/3 bảng"
        checks["metrics-postgres"]["ok"] = checks["metrics-postgres"]["ok"] and n == 3
    except Exception as exc:  # noqa: BLE001
        checks["metrics-postgres"]["probe"] = type(exc).__name__
        checks["metrics-postgres"]["ok"] = False
    for svc, marker in (("bronze-stream", "bronze_trades:"), ("silver-gold", "silver_gold:")):
        # dòng khởi động bị log tiến độ Spark đẩy ra khỏi phần đuôi: nhận cả bằng chứng query đang chạy
        text = logs(svc, tail=3000)
        started = marker in text or '"numInputRows"' in text
        checks[svc]["probe"] = "streaming query đã chạy" if started else "chưa thấy query khởi động"
        checks[svc]["ok"] = checks[svc]["ok"] and started
    return {"ready": all(c.get("ok") for c in checks.values()), "services": checks,
            "endpoints": {k: (redact(v) if k == "metric_store_dsn" else v) for k, v in u.items()}}


def wait_healthy(timeout_s: float = 600, interval_s: float = 10, verbose: bool = True) -> dict:
    deadline = time.monotonic() + timeout_s
    last: dict = {}
    while time.monotonic() < deadline:
        last = health()
        if last["ready"]:
            return last
        if verbose:
            pending = [k for k, v in last["services"].items() if not v.get("ok")]
            print(f"[stack] chờ: {', '.join(pending)}", file=sys.stderr, flush=True)
        time.sleep(interval_s)
    last["timed_out"] = True
    return last


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    up = sub.add_parser("up")
    up.add_argument("--ops", action="store_true", help="thêm Grafana, Marquez, Airflow, API (cần nhiều RAM)")
    up.add_argument("--build", action="store_true")
    h = sub.add_parser("health")
    h.add_argument("--wait", type=float, default=0, help="giây chờ tới khi sẵn sàng (0 = kiểm một lần)")
    lg = sub.add_parser("logs")
    lg.add_argument("service", nargs="?", default=None)
    lg.add_argument("--tail", type=int, default=100)
    sub.add_parser("ps")
    sub.add_parser("stop")
    dn = sub.add_parser("down")
    dn.add_argument("--volumes", action="store_true", help="xóa CẢ volume finobs-it_* (dữ liệu test)")
    sub.add_parser("config")
    args = ap.parse_args(argv)

    if not ENV_IT.exists():
        print("Thiếu .env.it: chạy python tools/e2e/preflight.py --fix", file=sys.stderr)
        return 2
    if args.cmd == "up":
        (ROOT / "reports" / "integration").mkdir(parents=True, exist_ok=True)
        profiles = ["ops"] if args.ops else []
        compose("up", "-d", *(["--build"] if args.build else []), profiles=profiles)
        return 0
    if args.cmd == "health":
        result = wait_healthy(args.wait) if args.wait else health()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["ready"] else 1
    if args.cmd == "logs":
        extra = [args.service] if args.service else []
        return compose("logs", "--no-color", "--tail", str(args.tail), *extra, check=False).returncode
    if args.cmd == "ps":
        return compose("ps", "-a", check=False, profiles=["ops", "synthetic"]).returncode
    if args.cmd == "stop":
        return compose("stop", check=False, profiles=["ops", "synthetic"]).returncode
    if args.cmd == "down":
        extra = ["-v"] if args.volumes else []
        return compose("down", *extra, "--remove-orphans", check=False, profiles=["ops", "synthetic"]).returncode
    if args.cmd == "config":
        return compose("config", "--quiet", check=False, profiles=["ops", "synthetic"]).returncode
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
