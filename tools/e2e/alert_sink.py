"""Receiver webhook cục bộ cho Alertmanager trong môi trường test: ghi mỗi thông báo ra JSONL.

    python tools/e2e/alert_sink.py --port 8080 --out /sink/alerts.jsonl
    GET /alerts  -> toàn bộ thông báo đã nhận (để test đọc lại)

Thay cho Telegram trong integration test: kiểm firing/resolved, routing, grouping mà không gửi ra ngoài.
"""

from __future__ import annotations

import argparse
import json
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

LOCK = threading.Lock()


def make_handler(out: Path):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length)
            try:
                payload = json.loads(body or b"{}")
            except json.JSONDecodeError:
                payload = {"invalid_json": body.decode("utf-8", "replace")[:500]}
            row = {"received_at": datetime.now(timezone.utc).isoformat(), "path": self.path, "payload": payload}
            with LOCK, out.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
            self.send_response(200)
            self.end_headers()

        def do_GET(self):  # noqa: N802
            rows = []
            if out.exists():
                with LOCK:
                    rows = [json.loads(line) for line in out.read_text(encoding="utf-8").splitlines() if line]
            data = json.dumps(rows if self.path.startswith("/alerts") else {"status": "ok", "received": len(rows)})
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(data.encode())

        def log_message(self, fmt, *args):  # yên lặng, bằng chứng nằm trong file
            return

    return Handler


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--out", default="alerts.jsonl")
    args = ap.parse_args()
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(out)).serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
