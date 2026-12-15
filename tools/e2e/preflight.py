"""Preflight: kiểm tra môi trường trước khi dựng stack integration test FinObs.

    python tools/e2e/preflight.py                 # in bảng + exit 1 nếu có lỗi chặn
    python tools/e2e/preflight.py --json out.json
    python tools/e2e/preflight.py --fix           # tạo .env.it từ .env.it.example nếu chưa có

Mỗi mục: OK | WARN (chạy được nhưng nên xử lý) | FAIL (chặn) kèm cách xử lý. Chỉ ĐỌC: không sửa
container, volume hay dữ liệu thật. Thư mục dữ liệu thật (mặc định A:\\finobs-data) chỉ được kiểm
tra tồn tại, không đọc nội dung, và preflight báo lỗi nếu cấu hình test trỏ vào đó.
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import platform
import shutil
import socket
import subprocess
import sys
from dataclasses import asdict, dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENV_IT = ROOT / ".env.it"
ENV_IT_EXAMPLE = ROOT / ".env.it.example"
# Mặc định là một đường dẫn Windows: không tách theo os.pathsep (trên Linux là ":", sẽ cắt "A:\...").
REAL_DATA_DIRS = ([p for p in os.environ["FINOBS_REAL_DATA_DIR"].split(os.pathsep) if p]
                  if os.environ.get("FINOBS_REAL_DATA_DIR") else [r"A:\finobs-data"])
REQUIRED_IMAGES = ["finobs-spark:local", "finobs-app:local", "finobs-trino:local", "finobs-prometheus:local",
                   "finobs-alertmanager:local", "apache/kafka:3.9.1",
                   "dappros/minio:RELEASE.2025-09-07T16-13-09Z", "tabulario/iceberg-rest:1.6.0",
                   "postgres:16", "alpine:3.20"]
OPTIONAL_IMAGES = ["grafana/grafana:11.6.0", "finobs-marquez:local", "finobs-airflow:local"]
PY_MODULES = {"jsonschema": "requirements-ingest.txt", "yaml": "requirements-ingest.txt",
              "confluent_kafka": "confluent-kafka==2.6.1", "psycopg": "requirements-observability.txt",
              "fastapi": "requirements-api.txt", "httpx": "requirements-test.txt", "pandas": "requirements-eval.txt",
              "pyarrow": "requirements-test.txt", "prometheus_client": "requirements-test.txt"}
PORT_KEYS = ["KAFKA_PORT", "MINIO_API_PORT", "MINIO_CONSOLE_PORT", "SPARK_UI_PORT", "METRICS_DB_PORT",
             "ALERTMANAGER_PORT", "IT_ICEBERG_PORT", "IT_TRINO_PORT", "IT_PROMETHEUS_PORT", "IT_ALERT_SINK_PORT",
             "IT_API_PORT", "IT_GRAFANA_PORT", "IT_MARQUEZ_PORT", "AIRFLOW_PORT"]
PROJECT = "finobs-it"


@dataclass
class Check:
    name: str
    status: str  # OK | WARN | FAIL
    detail: str
    fix: str = ""


def run(cmd: list[str], timeout: float = 30.0) -> tuple[int, str]:
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                              timeout=timeout)
        return proc.returncode, (proc.stdout + proc.stderr).strip()
    except FileNotFoundError:
        return 127, f"không tìm thấy lệnh {cmd[0]}"
    except subprocess.TimeoutExpired:
        return 124, f"quá {timeout}s"


def read_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    if not path.exists():
        return env
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip()
    return env


def check_python() -> list[Check]:
    out = []
    ver = sys.version_info
    out.append(Check("python", "OK" if ver >= (3, 11) else "FAIL", f"{platform.python_version()} ({sys.executable})",
                     "" if ver >= (3, 11) else "Cài Python 3.11+ rồi chạy .\\scripts\\finobs.ps1 setup"))
    in_venv = sys.prefix != sys.base_prefix
    out.append(Check("venv", "OK" if in_venv else "WARN", sys.prefix if in_venv else "không chạy trong venv",
                     "" if in_venv else ".\\scripts\\finobs.ps1 setup (tạo .venv-it riêng, không đụng .venv cũ)"))
    old_cfg = ROOT / ".venv" / "pyvenv.cfg"
    if old_cfg.exists():
        home = read_env(old_cfg).get("home", "")
        if home and not Path(home).exists():
            out.append(Check(".venv cũ", "WARN", f".venv trỏ tới Python đã mất: {home}",
                             "Không dùng .venv cũ; dùng .venv-it (scripts/finobs.ps1 setup). Không cần xóa."))
    missing = []
    for mod, req in PY_MODULES.items():
        try:
            importlib.import_module(mod)
        except Exception:  # noqa: BLE001
            missing.append(f"{mod} ({req})")
    out.append(Check("python packages", "OK" if not missing else "FAIL",
                     "đủ" if not missing else "thiếu: " + ", ".join(missing),
                     "" if not missing else ".\\scripts\\finobs.ps1 setup"))
    utf8 = sys.flags.utf8_mode or os.environ.get("PYTHONIOENCODING", "").lower().startswith("utf")
    out.append(Check("UTF-8", "OK" if utf8 else "WARN",
                     "UTF-8 mode bật" if utf8 else f"console encoding {sys.stdout.encoding}",
                     "" if utf8 else "Đặt PYTHONUTF8=1 (scripts/finobs.ps1 tự đặt) để in tiếng Việt trên Windows"))
    return out


def check_docker() -> tuple[list[Check], dict]:
    out, info = [], {}
    if shutil.which("docker") is None:
        return [Check("docker CLI", "FAIL", "không có lệnh docker", "Cài Docker Desktop, bật WSL2 backend")], info
    code, text = run(["docker", "version", "--format", "{{.Server.Version}}"])
    if code != 0:
        return [Check("docker daemon", "FAIL", text.splitlines()[-1] if text else "không kết nối được",
                      "Mở Docker Desktop và chờ 'Engine running'")], info
    out.append(Check("docker daemon", "OK", f"server {text}"))
    code, text = run(["docker", "compose", "version", "--short"])
    ver = text.lstrip("v")
    major_minor = tuple(int(x) for x in ver.split(".")[:2] if x.isdigit()) if code == 0 else (0,)
    ok = code == 0 and (major_minor[0] > 2 or (major_minor[0] == 2 and major_minor[1] >= 24))
    out.append(Check("docker compose", "OK" if ok else "FAIL", text,
                     "" if ok else "Cần Compose >= 2.24 (tag !override trong infra/docker-compose.it.yml)"))
    code, text = run(["docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}"])
    if code == 0 and text:
        ncpu, mem = text.split()[:2]
        mem_gb = int(mem) / 1024**3
        info.update(ncpu=int(ncpu), mem_gb=round(mem_gb, 1))
        out.append(Check("docker VM", "OK" if mem_gb >= 7 else "WARN", f"{ncpu} CPU, {mem_gb:.1f} GB RAM",
                         "" if mem_gb >= 7 else "Tăng RAM cho Docker Desktop/WSL (.wslconfig) lên >= 8 GB"))
    code, text = run(["docker", "ps", "--format", "{{.Names}}\t{{.Label \"com.docker.compose.project\"}}"])
    projects: dict[str, int] = {}
    for line in text.splitlines() if code == 0 else []:
        parts = line.split("\t")
        projects[parts[1] if len(parts) > 1 and parts[1] else "(none)"] = projects.get(
            parts[1] if len(parts) > 1 and parts[1] else "(none)", 0) + 1
    info["running_projects"] = projects
    others = {p: n for p, n in projects.items() if p != PROJECT}
    if "finobs" in others:
        out.append(Check("stack thật (project finobs)", "WARN",
                         f"{others['finobs']} container đang chạy (gồm producer kết nối sàn thật nếu có)",
                         "Test cách ly vẫn chạy được nếu đủ RAM. Máy 8 GB: dừng stack thật trước "
                         "(trong WSL: make stop), KHÔNG dùng down -v."))
    elif others:
        out.append(Check("container khác", "WARN", f"đang chạy: {others}", "Cân nhắc dừng để đủ RAM"))
    code, text = run(["docker", "images", "--format", "{{.Repository}}:{{.Tag}}"])
    have = set(text.splitlines()) if code == 0 else set()
    missing = [i for i in REQUIRED_IMAGES if i not in have]
    out.append(Check("images bắt buộc", "OK" if not missing else "WARN",
                     "đủ" if not missing else "thiếu: " + ", ".join(missing),
                     "" if not missing else "Lần đầu: .\\scripts\\finobs.ps1 build-test (build image finobs-*; "
                                            "image công khai được tải tự động khi up-test)"))
    missing_opt = [i for i in OPTIONAL_IMAGES if i not in have]
    if missing_opt:
        out.append(Check("images tùy chọn (ops)", "WARN", "thiếu: " + ", ".join(missing_opt),
                         "Chỉ cần khi chạy profile ops (Grafana/Marquez/Airflow)"))
    return out, info


def port_owner(port: int) -> str | None:
    code, text = run(["docker", "ps", "--format", "{{.Names}}\t{{.Ports}}"])
    for line in text.splitlines() if code == 0 else []:
        name, _, ports = line.partition("\t")
        if f":{port}->" in ports:
            return name
    return None


def check_ports(env: dict[str, str]) -> list[Check]:
    out = []
    for key in PORT_KEYS:
        if key not in env or not env[key].isdigit():
            continue
        port = int(env[key])
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.3)
            busy = sock.connect_ex(("127.0.0.1", port)) == 0
        if not busy:
            out.append(Check(f"port {port} ({key})", "OK", "trống"))
            continue
        owner = port_owner(port)
        if owner and owner.startswith("finobs-it-"):
            out.append(Check(f"port {port} ({key})", "OK", f"đang dùng bởi stack test ({owner})"))
        else:
            out.append(Check(f"port {port} ({key})", "FAIL", f"đã bị chiếm bởi {owner or 'tiến trình khác'}",
                             f"Đổi {key} trong .env.it sang cổng trống"))
    return out


def check_disk() -> list[Check]:
    out = []
    drives = {Path(ROOT.anchor)}
    if os.name == "nt":
        drives.add(Path("C:\\"))
    for d in sorted(drives):
        try:
            free = shutil.disk_usage(d).free / 1024**3
        except OSError:
            continue
        need = 10 if str(d).upper().startswith("C") else 3
        status = "OK" if free >= need else ("WARN" if free >= need / 2 else "FAIL")
        note = " (Docker Desktop/WSL vhdx nằm ở C:)" if str(d).upper().startswith("C") else ""
        out.append(Check(f"disk {d}", status, f"trống {free:.1f} GB{note}",
                         "" if status == "OK" else f"Giải phóng tới >= {need} GB trước khi chạy Docker"))
    return out


def check_isolation(env: dict[str, str]) -> list[Check]:
    out = []
    joined = json.dumps(env).lower()
    for real in REAL_DATA_DIRS:
        norm = real.lower().replace("\\", "/")
        if norm and (norm in joined.replace("\\\\", "/") or norm in joined):
            out.append(Check("cách ly dữ liệu thật", "FAIL", f".env.it trỏ tới {real}",
                             "Không bao giờ trỏ môi trường test vào dữ liệu thật"))
    project = env.get("COMPOSE_PROJECT_NAME", "")
    out.append(Check("project test", "OK" if project == PROJECT else "FAIL", project or "(trống)",
                     "" if project == PROJECT else f"COMPOSE_PROJECT_NAME={PROJECT} trong .env.it"))
    for key in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "HEARTBEAT_URL", "FINOBS_LLM_API_KEY"):
        if env.get(key):
            out.append(Check(f"{key} trong .env.it", "FAIL", "đang có giá trị",
                             "Xóa giá trị: test không gửi Telegram/heartbeat, không gọi LLM trả phí"))
    for real in REAL_DATA_DIRS:
        exists = Path(real).exists()
        out.append(Check("dữ liệu thật", "OK", f"{real}: {'có' if exists else 'không thấy'} "
                         "(chỉ kiểm tra tồn tại, KHÔNG đọc/ghi)"))
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--json", default=None, help="ghi kết quả JSON")
    ap.add_argument("--fix", action="store_true", help="tạo .env.it từ .env.it.example nếu chưa có")
    ap.add_argument("--no-docker", action="store_true", help="bỏ qua các kiểm tra Docker (chỉ chạy unit test)")
    args = ap.parse_args(argv)

    checks: list[Check] = []
    if not ENV_IT.exists() and args.fix and ENV_IT_EXAMPLE.exists():
        shutil.copyfile(ENV_IT_EXAMPLE, ENV_IT)
    env = read_env(ENV_IT)
    checks.append(Check(".env.it", "OK" if env else "FAIL", str(ENV_IT) if env else "chưa có",
                        "" if env else "python tools/e2e/preflight.py --fix (chép từ .env.it.example)"))
    checks += check_python()
    info: dict = {}
    if not args.no_docker:
        docker_checks, info = check_docker()
        checks += docker_checks
        if any(c.name == "docker daemon" and c.status == "OK" for c in checks):
            checks += check_ports(env)
    checks += check_disk()
    checks += check_isolation(env)

    width = max(len(c.name) for c in checks)
    for c in checks:
        line = f"[{c.status:<4}] {c.name:<{width}}  {c.detail}"
        if c.fix and c.status != "OK":
            line += f"\n        -> {c.fix}"
        print(line)
    failed = [c for c in checks if c.status == "FAIL"]
    warned = [c for c in checks if c.status == "WARN"]
    print(f"\nPreflight: {len(checks) - len(failed) - len(warned)} OK, {len(warned)} WARN, {len(failed)} FAIL")
    if args.json:
        Path(args.json).parent.mkdir(parents=True, exist_ok=True)
        Path(args.json).write_text(json.dumps({"checks": [asdict(c) for c in checks], "docker": info,
                                               "platform": platform.platform(), "python": sys.version},
                                              ensure_ascii=False, indent=2), encoding="utf-8")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
