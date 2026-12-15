"""Read-only HTTP checks from the Streamlit server. No external destinations."""
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.client import HTTPConnection, HTTPException

ENDPOINTS = (
    ("Trino · kho bốn nguồn", 18083, "/v1/info", "/"),
    ("API lịch sử", 18092, "/health", "/docs"),
    ("API dự phòng", 18091, "/health", "/docs"),
    ("Streamlit dự phòng", 8501, "/_stcore/health", "/"),
    ("API thử nghiệm", 18090, "/health", "/docs"),
    ("Spark", 18082, "/json/", "/"),
    ("Trino thử nghiệm", 18081, "/v1/info", "/"),
    ("MinIO thử nghiệm", 29000, "/minio/health/ready", "/minio/health/ready"),
    ("Iceberg REST thử nghiệm", 18181, "/v1/config", "/v1/config"),
    ("Prometheus", 19090, "/api/v1/targets", "/targets"),
    ("Grafana", 13000, "/api/health", "/"),
    ("Airflow", 18080, "/health", "/"),
    ("Marquez", 15000, "/api/v1/namespaces", "/api/v1/namespaces"),
    ("Alertmanager", 19093, "/-/ready", "/"),
)


def probe(endpoint):
    name, port, path, link = endpoint
    conn = HTTPConnection("127.0.0.1", port, timeout=8)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        ok, note = response.status == 200, f"HTTP {response.status}"
        if ok:
            payload = response.read()
            obj = json.loads(payload) if payload.startswith(b"{") else {}
            if path == "/v1/info":
                ok = obj.get("starting") is False
                note = "Sẵn sàng" if ok else "Đang khởi động"
            elif port == 18082:
                jobs = sum(app["state"] == "RUNNING" for app in obj["activeapps"])
                ok = jobs >= 2 and obj["aliveworkers"] > 0
                note = f"{jobs} ứng dụng · {obj['aliveworkers']} worker"
            elif port == 18080:
                ok = all(obj[k]["status"] == "healthy" for k in ("scheduler", "metadatabase"))
                note = "Scheduler và DB sẵn sàng" if ok else "Kiểm tra scheduler và DB"
            elif port == 19090:
                targets = obj["data"]["activeTargets"]
                ok = bool(targets) and all(x["health"] == "up" for x in targets
                                           if x["labels"].get("job") != "producer")
                note = f"{sum(x['health'] == 'up' for x in targets)}/{len(targets)} đích phản hồi"
            elif port == 13000:
                ok = obj.get("database") == "ok"
    except (HTTPException, OSError, KeyError, TypeError, ValueError):
        ok, note = False, "Không xác minh được"
    finally:
        conn.close()
    return dict(name=name, ok=ok, note=note, url=f"http://127.0.0.1:{port}{link}")


def check():
    with ThreadPoolExecutor(max_workers=5) as pool:
        items = list(pool.map(probe, ENDPOINTS))
    return {"checked": datetime.now(timezone.utc).isoformat(), "items": items}


if __name__ == "__main__":
    import sys
    import time

    deadline = time.monotonic() + (120 if "--wait" in sys.argv else 0)
    while True:
        checks = check()["items"]
        failed = [row for row in checks if not row["ok"]]
        if not failed or time.monotonic() >= deadline:
            break
        time.sleep(5)
    for row in checks:
        print(row["name"], row["note"])
    sys.exit(int(bool(failed)))
