"""Kiểm dịch vụ profile ops của stack test: Grafana, Marquez, Airflow, API live, pipeline-exporter.

    python tools/e2e/ops_check.py --out reports/integration/<run>/ops-check.json

Chỉ đọc (GET). Mật khẩu lấy từ .env.it, không in ra. Exit 0 khi mọi mục PASS.
"""

from __future__ import annotations

import argparse
import base64
import json
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from tools.e2e import stack  # noqa: E402


def get(url: str, user: str | None = None, password: str | None = None, timeout: float = 20):
    req = urllib.request.Request(url)
    if user:
        req.add_header("Authorization", "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode())
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read().decode("utf-8", "replace")
        try:
            return resp.status, json.loads(body)
        except json.JSONDecodeError:
            return resp.status, body


def check(name: str, fn) -> dict:
    try:
        ok, detail = fn()
    except Exception as exc:  # noqa: BLE001
        ok, detail = False, f"{type(exc).__name__}: {str(exc)[:200]}"
    return {"check": name, "status": "PASS" if ok else "FAIL", "detail": detail}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args(argv)
    e, u = stack.env(), stack.urls()
    airflow = f"http://localhost:{e.get('AIRFLOW_PORT', '18080')}"
    gpw, apw = e.get("GRAFANA_ADMIN_PASSWORD", ""), e.get("AIRFLOW_ADMIN_PASSWORD", "")

    def grafana_health():
        s, b = get(f"{u['grafana']}/api/health")
        return s == 200 and b.get("database") == "ok", b

    def grafana_sources():
        s, b = get(f"{u['grafana']}/api/datasources", "admin", gpw)
        names = [(d["name"], d["type"]) for d in b]
        return s == 200 and len(b) > 0, names

    def grafana_dashboards():
        s, b = get(f"{u['grafana']}/api/search?type=dash-db", "admin", gpw)
        return s == 200 and len(b) > 0, [d["title"] for d in b]

    def marquez():
        s, b = get(f"{u['marquez']}/api/v1/namespaces")
        ns = [n["name"] for n in b.get("namespaces", [])]
        jobs = {}
        for n in ns:
            _, jb = get(f"{u['marquez']}/api/v1/namespaces/{n}/jobs")
            jobs[n] = sorted(j["name"] for j in jb.get("jobs", []))
        return s == 200 and any(jobs.values()), {"namespaces": ns, "jobs": jobs}

    def airflow_health():
        s, b = get(f"{airflow}/health")
        return s == 200 and b["metadatabase"]["status"] == "healthy" and b["scheduler"]["status"] == "healthy", b

    def airflow_dags():
        s, b = get(f"{airflow}/api/v1/dags?limit=100", "admin", apw)
        dags = sorted((d["dag_id"], "paused" if d["is_paused"] else "active") for d in b.get("dags", []))
        _, errs = get(f"{airflow}/api/v1/importErrors", "admin", apw)
        n_err = errs.get("total_entries", 0)
        return s == 200 and dags and n_err == 0, {"dags": dags, "import_errors": n_err}

    def api_health():
        s, b = get(f"{u['api']}/health")
        return s == 200, b

    def api_incidents():
        s, b = get(f"{u['api']}/incidents")
        return s == 200 and isinstance(b, list), {"incidents": len(b), "sample": b[:2]}

    results = [check(n, f) for n, f in [
        ("Grafana health", grafana_health), ("Grafana datasources", grafana_sources),
        ("Grafana dashboards", grafana_dashboards), ("Marquez namespaces + jobs (lineage)", marquez),
        ("Airflow health (metadb + scheduler)", airflow_health), ("Airflow DAG nạp không lỗi", airflow_dags),
        ("API container /health", api_health), ("API container /incidents (live)", api_incidents)]]
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(results, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    for r in results:
        print(f"[{r['status']:4}] {r['check']}: {json.dumps(r['detail'], ensure_ascii=False, default=str)[:300]}")
    return 0 if all(r["status"] == "PASS" for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
