"""Smoke GET của dashboard trên finobs-it. Chỉ lưu số lượng, mã HTTP và các cờ kiểm tra."""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import urlopen

BASE = "http://127.0.0.1:18090"
WINDOW = {"start": "2026-12-05T11:00:00Z", "end": "2026-12-05T12:00:00Z"}


def smoke(pilot: str | None) -> dict:
    checks = []

    def get(path, params=None, expected=200, label=None):
        url = BASE + path + ("?" + urlencode(params) if params else "")
        started = time.monotonic()
        data = {}
        try:
            with urlopen(url, timeout=60) as response:
                data = json.load(response)
                status = response.status
        except HTTPError as error:
            status = error.code
            error.close()
        items = data if isinstance(data, list) else data.get("items")
        checks.append({"route": label or path, "expected": expected, "actual": status,
                       "count": len(items) if items is not None else None,
                       "ms": round((time.monotonic() - started) * 1000), "ok": status == expected})
        return data

    health = get("/health")
    checks[-1]["ok"] &= health.get("mode") == "live" and health.get("status") == "ok"
    incidents = get("/incidents")
    if incidents:
        detail = get("/incidents/" + quote(incidents[0]["id"], safe=""), {"k": 3}, label="/incidents/{id}")
        checks[-1]["ok"] &= detail.get("id") == incidents[0]["id"] and len(detail["candidates"]) <= 3
    get("/incidents/finobs-it-nonexistent", expected=404, label="/incidents/{id} missing")
    get("/sources/trust")
    get("/slo")
    for path in ("/metrics", "/alerts", "/pipeline/health", "/layers/stats", "/ohlcv",
                 "/pilots", "/historical", "/historical/scenarios"):
        params = {"limit": 2}
        if path in ("/layers/stats", "/ohlcv"):
            params.update(WINDOW)
        historical = path.startswith(("/pilots", "/historical"))
        if historical and pilot:
            params.update(pilot=pilot)
        page = get(path, params)
        checks[-1]["ok"] &= (page.get("mode") == ("historical" if historical else "live")
                             and len(page.get("items", [])) <= 2 and page.get("offset") == 0)
        if pilot and (historical or path in ("/layers/stats", "/ohlcv")):
            checks[-1]["ok"] &= bool(page.get("items"))
        if page.get("next_offset") is not None:
            more = get(path, dict(params, offset=page["next_offset"]), label=path + " page 2")
            checks[-1]["ok"] &= more.get("offset") == 2 and bool(more.get("items"))
    get("/metrics", {"limit": 0}, 422, label="/metrics invalid limit")
    get("/ohlcv", {"start": WINDOW["start"]}, 422, label="/ohlcv incomplete window")
    none = get("/ohlcv", {**WINDOW, "source": "no_such_source"})
    checks[-1]["ok"] &= none.get("items") == [] and none.get("next_offset") is None
    return {"at": datetime.now(timezone.utc).isoformat(), "mode": health.get("mode"), "pilot": pilot,
            "status": "PASS" if all(r["ok"] for r in checks) else "FAIL", "checks": checks}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pilot", help="Tên pilot đã có báo cáo lịch sử, yêu cầu các trang tương ứng có dữ liệu")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    result = smoke(args.pilot)
    with args.out.open("x", encoding="utf-8", newline="\n") as fh:
        json.dump(result, fh, indent=2)
        fh.write("\n")
    print(json.dumps(result))
    raise SystemExit(0 if result["status"] == "PASS" else 1)
