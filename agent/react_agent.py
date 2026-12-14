"""ReAct Agent v1 với Evidence Verifier & giới hạn tài nguyên (AI, Sprint 5; Sprint 6: giao thức tool
call đúng chuẩn OpenAI để chạy được với LLM thật, prompt v1.3, ghi token/độ trễ/chi phí)."""

from __future__ import annotations

import json
import time
import urllib.error
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent.llm.provider import LLMProvider, OpenAICompatibleProvider, ScriptedFakeLLM, retry_after_seconds
from agent.tools.readonly_tools import ReadOnlyToolkit

PROMPT_PATH = Path(__file__).resolve().parent / "prompts" / "react_v1_3.md"
PROMPT_VERSION = "v1.3.0"


@dataclass
class AgentConfig:
    max_steps: int = 8
    timeout_s: float = 30.0
    max_tokens: int = 8000  # tổng token qua mọi lượt; LLM thật cần nâng (run_agent.py --max-tokens)
    require_verified_evidence: bool = True


def _extract_json_block(text: str) -> dict[str, Any]:
    raw = text.strip()
    if raw.startswith("```"):
        lines = raw.splitlines()
        if len(lines) >= 3:
            raw = "\n".join(lines[1:-1]).strip()
            if raw.startswith("json"):
                raw = raw[4:].strip()
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        # LLM thật hay viết thêm câu trước/sau JSON: lấy từ '{' đầu tiên tới '}' cuối cùng.
        start, end = raw.find("{"), raw.rfind("}")
        if start == -1 or end <= start:
            raise
        return json.loads(raw[start : end + 1])


def _field_excerpt(observation: str, path: object) -> str:
    """Resolve a path relative to the tool result, rejecting missing or composite values."""
    if not isinstance(path, list) or not path:
        return ""
    value = json.loads(observation)
    if not isinstance(value, dict) or "error" in value:
        return ""
    for key in path:
        if isinstance(value, dict) and isinstance(key, str) and key in value:
            value = value[key]
        elif isinstance(value, list) and type(key) is int and 0 <= key < len(value):
            value = value[key]
        else:
            return ""
    if not isinstance(value, (str, int, float)) or isinstance(value, bool) or not str(value).strip():
        return ""
    return json.dumps(value, ensure_ascii=False)


def verify_evidence(
    hypotheses: list[dict[str, Any]],
    tool_observations: dict[str, str],
    tool_names: dict[str, str] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Kiểm tra mỗi hypothesis có call_id tồn tại và excerpt xuất hiện trong observation."""
    verified: list[dict[str, Any]] = []
    errors: list[str] = []

    for idx, hyp in enumerate(hypotheses):
        ev_list = hyp.get("evidence") if isinstance(hyp, dict) else None
        if not isinstance(ev_list, list) or not ev_list:
            errors.append(f"Hypothesis #{idx + 1} thiếu mảng evidence")
            continue

        valid_evs = []
        for ev in ev_list:
            if not isinstance(ev, dict):
                errors.append(f"Hypothesis #{idx + 1}: malformed citation")
                continue
            cid = str(ev.get("call_id", ""))
            obs_text = tool_observations.get(cid)
            if obs_text is None:
                errors.append(f"Hypothesis #{idx + 1}: call_id '{cid}' không tồn tại trong trace")
                continue
            if tool_names is not None and ev.get("tool") != tool_names.get(cid):
                errors.append(f"Hypothesis #{idx + 1}: tool mismatch for '{cid}'")
                continue
            if "path" in ev:
                excerpt = _field_excerpt(obs_text, ev["path"])
                if not excerpt or ("excerpt" in ev and ev["excerpt"] != excerpt):
                    errors.append(f"Hypothesis #{idx + 1}: invalid field citation for '{cid}'")
                    continue
                ev = {**ev, "excerpt": excerpt}
            else:
                excerpt = ev.get("excerpt")
                excerpt = excerpt.strip() if isinstance(excerpt, str) else ""
            if not excerpt or excerpt.lower() not in obs_text.lower():
                errors.append(
                    f"Hypothesis #{idx + 1}: excerpt '{excerpt}' không khớp observation của '{cid}'"
                )
                continue
            valid_evs.append(ev)

        if valid_evs:
            clean_hyp = dict(hyp)
            clean_hyp["evidence"] = valid_evs
            clean_hyp["verified"] = True
            verified.append(clean_hyp)

    return verified, errors


class ReActAgent:
    """Agent chẩn đoán RCA v1 theo vòng lặp Thought -> Action -> Observation."""

    def __init__(
        self,
        toolkit: ReadOnlyToolkit | None = None,
        llm: LLMProvider | None = None,
        config: AgentConfig | None = None,
    ) -> None:
        self.toolkit = toolkit or ReadOnlyToolkit()
        self.llm = llm or ScriptedFakeLLM()
        self.config = config or AgentConfig()
        self.system_prompt = PROMPT_PATH.read_text(encoding="utf-8") if PROMPT_PATH.is_file() else ""

    def diagnose(self, incident_context: dict[str, Any]) -> dict[str, Any]:
        started = time.perf_counter()
        deadline = started + self.config.timeout_s
        failure: dict[str, Any] = {}
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": self.system_prompt},
            {
                "role": "user",
                "content": json.dumps({"incident": incident_context}, ensure_ascii=False),
            },
        ]
        tools = self.toolkit.definitions()
        trace: list[dict[str, Any]] = []
        tool_observations: dict[str, str] = {}
        tool_names: dict[str, str] = {}
        call_counter = 0
        total_tokens = 0
        llm_calls: list[dict[str, Any]] = []
        final_hypotheses: list[dict[str, Any]] = []
        status = "completed"
        verification_errors: list[str] = []

        for step in range(1, self.config.max_steps + 1):
            if time.perf_counter() >= deadline:
                status = "timeout"
                break
            if total_tokens >= self.config.max_tokens:
                status = "token_budget_exceeded"
                break

            try:
                if isinstance(self.llm, OpenAICompatibleProvider):
                    resp = self.llm.complete(messages, tools, deadline=deadline)
                else:
                    resp = self.llm.complete(messages, tools)
            except urllib.error.HTTPError as exc:
                # Không đưa nội dung HTTP, URL, header hay thông tin xác thực vào báo cáo.
                if exc.code == 429:
                    status = "rate_limited"
                    failure["error"] = "LLM đã đạt hạn mức (HTTP 429)."
                    delay = retry_after_seconds(exc)
                    if delay is not None:
                        failure["retry_after_s"] = delay
                        failure["error"] += f" Thử lại sau ít nhất {delay} giây."
                else:
                    status = "provider_error"
                    failure["error"] = f"Dịch vụ LLM từ chối yêu cầu (HTTP {exc.code})."
                exc.close()
                break
            except TimeoutError:
                status = "timeout"
                break
            except urllib.error.URLError as exc:
                status = "timeout" if isinstance(exc.reason, TimeoutError) else "provider_error"
                if status == "provider_error":
                    failure["error"] = "Không kết nối được dịch vụ LLM."
                break
            total_tokens += resp.tokens_used
            llm_calls.append({"step": step, "tokens": resp.tokens_used, "prompt_tokens": resp.prompt_tokens,
                              "completion_tokens": resp.completion_tokens, "latency_s": resp.latency_s})

            if time.perf_counter() >= deadline:
                status = "timeout"
                break
            if resp.tool_calls:
                step_calls = []
                ids = []
                for tc in resp.tool_calls:
                    call_counter += 1
                    ids.append((f"call_{call_counter:03d}", tc.get("id") or f"call_{call_counter:03d}"))
                # Chuẩn OpenAI: message assistant chứa tool_calls phải đứng trước các message tool,
                # và mỗi message tool mang đúng tool_call_id. call_NNN là id NỘI BỘ để trích bằng chứng.
                messages.append({
                    "role": "assistant",
                    "content": resp.content or None,
                    "tool_calls": [
                        {"id": api_id, "type": "function",
                         "function": {"name": str(tc.get("name", "")),
                                      "arguments": json.dumps(tc.get("args") or {}, ensure_ascii=False)}}
                        for (_cid, api_id), tc in zip(ids, resp.tool_calls)
                    ],
                })
                for (cid, api_id), tc in zip(ids, resp.tool_calls):
                    tname = str(tc.get("name", ""))
                    targs = tc.get("args") or {}
                    result = self.toolkit.call(tname, targs)
                    # Vẫn giữ lỗi trong trace nhưng không cho trích lỗi công cụ làm bằng chứng RCA.
                    if "error" not in result:
                        tool_observations[cid] = json.dumps(result, ensure_ascii=False)
                        tool_names[cid] = tname
                    step_calls.append({"call_id": cid, "tool": tname, "args": targs, "result": result})
                    messages.append({
                        "role": "tool",
                        "tool_call_id": api_id,
                        "name": tname,
                        "content": json.dumps({"call_id": cid, "result": result}, ensure_ascii=False),
                    })
                trace.append({"step": step, "thought": resp.content, "actions": step_calls})
                continue

            # Không còn tool call -> parse kết luận cuối
            trace.append({"step": step, "thought": resp.content, "actions": []})
            try:
                parsed = _extract_json_block(resp.content)
                raw_hyps = parsed.get("hypotheses", [])
            except Exception as exc:  # noqa: BLE001
                status = "invalid_output"
                verification_errors.append(f"Không parse được JSON đầu ra: {exc}")
                break

            if self.config.require_verified_evidence:
                verified, errs = verify_evidence(raw_hyps, tool_observations, tool_names)
                verification_errors.extend(errs)
                final_hypotheses = verified
                if not verified:
                    status = "rejected_unverified"
            else:
                final_hypotheses = raw_hyps
            break
        else:
            status = "max_steps_exceeded"

        if status == "timeout":
            failure["error"] = "Hết thời gian chờ điều tra."
        elapsed_s = round(time.perf_counter() - started, 4)
        cost_fn = getattr(self.llm, "cost_usd", None)
        cost = (cost_fn(sum(c["prompt_tokens"] for c in llm_calls), sum(c["completion_tokens"] for c in llm_calls))
                if callable(cost_fn) else None)
        return {
            "incident_id": incident_context.get("incident_id", "INC-UNKNOWN"),
            "prompt_version": PROMPT_VERSION,
            "status": status,
            **failure,
            "steps_taken": len(trace),
            "total_tokens": total_tokens,
            "elapsed_seconds": elapsed_s,
            "llm_model": getattr(self.llm, "model", type(self.llm).__name__),
            "llm_calls": llm_calls,
            "cost_usd": cost,
            "hypotheses": final_hypotheses,
            "verification_errors": verification_errors,
            "trace": trace,
        }
