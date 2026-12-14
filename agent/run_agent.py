"""CLI chạy ReAct Agent (AI, Sprint 5; Sprint 6: chế độ live và LLM thật).

    python agent/run_agent.py                                   # dữ liệu giả + ScriptedFakeLLM (offline)
    python agent/run_agent.py --live --use-live-llm \\
        --start 2026-11-25T20:00:00.000Z --end 2026-11-25T20:30:00.000Z

--live đọc FINOBS_METRIC_DSN, MARQUEZ_URL (mặc định http://localhost:5000), TRINO_URL (mặc định
http://localhost:8081). --use-live-llm cần FINOBS_LLM_API_KEY (và tuỳ chọn FINOBS_LLM_BASE_URL,
FINOBS_LLM_MODEL, FINOBS_LLM_PRICE_IN_PER_MTOK, FINOBS_LLM_PRICE_OUT_PER_MTOK để ước chi phí).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from agent.llm.provider import OpenAICompatibleProvider, ScriptedFakeLLM  # noqa: E402
from agent.react_agent import AgentConfig, ReActAgent  # noqa: E402
from agent.tools.readonly_tools import ReadOnlyToolkit  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--incident-id", default="INC-S002")
    parser.add_argument("--source", default=None, help="nguồn nghi ngờ (bỏ trống = theo cảnh báo)")
    parser.add_argument("--start", default="2026-10-27T03:00:00.000Z")
    parser.add_argument("--end", default="2026-10-27T03:20:00.000Z")
    parser.add_argument("--max-steps", type=int, default=8)
    parser.add_argument("--max-tokens", type=int, default=None, help="mặc định 8000; LLM thật: 60000")
    parser.add_argument("--timeout", type=float, default=None, help="giây; mặc định 30, LLM thật: 180")
    parser.add_argument("--live", action="store_true", help="đọc hệ thống thật thay vì dữ liệu giả")
    parser.add_argument("--use-live-llm", action="store_true", help="dùng FINOBS_LLM_API_KEY từ env")
    parser.add_argument("--out", default=None, help="File JSON ghi kết quả")
    args = parser.parse_args(argv)

    if args.use_live_llm and not os.environ.get("FINOBS_LLM_API_KEY"):
        print("Thiếu FINOBS_LLM_API_KEY: không chạy được LLM thật.", file=sys.stderr)
        return 2
    llm = OpenAICompatibleProvider() if args.use_live_llm else ScriptedFakeLLM()

    if args.live:
        dsn = os.environ.get("FINOBS_METRIC_DSN")
        if not dsn:
            print("--live cần FINOBS_METRIC_DSN", file=sys.stderr)
            return 2
        toolkit = ReadOnlyToolkit.live(dsn, os.environ.get("MARQUEZ_URL", "http://localhost:5000"),
                                       os.environ.get("TRINO_URL", "http://localhost:8081"))
    else:
        toolkit = ReadOnlyToolkit()

    live_llm = args.use_live_llm
    config = AgentConfig(
        max_steps=args.max_steps,
        max_tokens=args.max_tokens or (60000 if live_llm else 8000),
        timeout_s=args.timeout or (180.0 if live_llm else 30.0),
    )
    agent = ReActAgent(toolkit=toolkit, llm=llm, config=config)
    incident = {"incident_id": args.incident_id, "start": args.start, "end": args.end}
    if args.source:
        incident["source"] = args.source
    result = agent.diagnose(incident)

    if args.out:
        out_p = Path(args.out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"Đã ghi kết quả vào {out_p} (status={result['status']}, tokens={result['total_tokens']}, "
              f"cost_usd={result['cost_usd']})")
    else:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    if result.get("error"):
        print(result["error"], file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
