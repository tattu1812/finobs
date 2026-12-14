"""LLM Provider interface, ScriptedFakeLLM (offline/test) và OpenAICompatibleProvider.

Không bao giờ hardcode API key. Đọc từ biến môi trường ``FINOBS_LLM_API_KEY``,
``FINOBS_LLM_BASE_URL``, ``FINOBS_LLM_MODEL``.
"""

from __future__ import annotations

import json
import math
import os
import time
import urllib.error
import urllib.request
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from typing import Any


@dataclass
class LLMResponse:
    """tool_calls: [{"name", "args", "id"?}]. ``id`` là id provider cấp (OpenAI ``tool_call_id``);
    agent phải gửi lại đúng id đó trong message ``tool`` (Sprint 6: thiếu id thì API thật từ chối)."""

    content: str
    tool_calls: list[dict[str, Any]] = field(default_factory=list)
    tokens_used: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    latency_s: float = 0.0


class LLMProvider(ABC):
    @abstractmethod
    def complete(self, messages: list[dict[str, Any]], tools: list[dict[str, Any]]) -> LLMResponse:
        raise NotImplementedError


class ScriptedFakeLLM(LLMProvider):
    """LLM giả lập tất định theo kịch bản (dùng cho unit test và offline demo)."""

    def __init__(self, script: list[LLMResponse] | None = None) -> None:
        self._script = list(script) if script is not None else self._default_script()
        self._cursor = 0

    @staticmethod
    def _default_script() -> list[LLMResponse]:
        return [
            LLMResponse(
                content="Bước 1: Kiểm tra thông tin sự cố và vi phạm contract.",
                tool_calls=[
                    {
                        "name": "read_incident",
                        "args": {
                            "incident_id": "INC-S002",
                            "start": "2026-10-27T03:00:00.000Z",
                            "end": "2026-10-27T03:20:00.000Z",
                            "source": "binance",
                        },
                    }
                ],
                tokens_used=120,
            ),
            LLMResponse(
                content="Bước 2: Truy vết lineage từ gold.ohlcv_1m ngược về nguồn.",
                tool_calls=[
                    {
                        "name": "read_lineage",
                        "args": {"asset": "finobs:gold.ohlcv_1m", "direction": "upstream", "depth": 5},
                    }
                ],
                tokens_used=110,
            ),
            LLMResponse(
                content=json.dumps({
                    "hypotheses": [
                        {
                            "rank": 1,
                            "root_cause": "FT07_schema_drift tại nguồn binance gây vi phạm data contract",
                            "suspected_asset": "finobs:raw.binance.trade",
                            "confidence": 0.9,
                            "evidence": [
                                {"call_id": "call_001", "tool": "read_incident", "excerpt": "binance"},
                                {"call_id": "call_002", "tool": "read_lineage", "excerpt": "finobs:raw.binance.trade"},
                            ],
                            "suggested_remediation_text": (
                                "Kiểm tra mapping schema nguồn Binance ở adapter trước khi cast vào bronze.trades_raw."
                            ),
                        }
                    ]
                }, ensure_ascii=False),
                tool_calls=[],
                tokens_used=160,
            ),
        ]

    def complete(self, messages: list[dict[str, Any]], tools: list[dict[str, Any]]) -> LLMResponse:
        if self._cursor >= len(self._script):
            return LLMResponse(content='{"hypotheses": []}', tool_calls=[], tokens_used=10)
        resp = self._script[self._cursor]
        self._cursor += 1
        return resp


def retry_after_seconds(exc: urllib.error.HTTPError) -> int | None:
    """Groq báo giây. Một số API tương thích gửi thời điểm HTTP."""
    headers = exc.headers or {}
    raw = headers.get("Retry-After") or headers.get("retry-after")
    if not raw:
        return None
    try:
        delay = float(raw)
    except ValueError:
        try:
            delay = parsedate_to_datetime(raw).timestamp() - time.time()
        except (ValueError, TypeError, OverflowError, OSError):
            return None
    return math.ceil(delay) if math.isfinite(delay) and delay >= 0 else None


class OpenAICompatibleProvider(LLMProvider):
    """Provider gọi endpoint OpenAI-compatible qua urllib (không thêm phụ thuộc nặng)."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        model: str | None = None,
        timeout_s: float = 60.0,
        max_retries: int = 3,
        price_in_per_mtok: float | None = None,
        price_out_per_mtok: float | None = None,
    ) -> None:
        self.api_key = api_key if api_key is not None else os.environ.get("FINOBS_LLM_API_KEY", "")
        self.base_url = (
            base_url or os.environ.get("FINOBS_LLM_BASE_URL", "https://api.openai.com/v1")
        ).rstrip("/")
        self.model = model or os.environ.get("FINOBS_LLM_MODEL", "gpt-4o-mini")
        self.timeout_s = timeout_s
        self.max_retries = max_retries
        # Giá USD / 1 triệu token, để ước chi phí mỗi lần chẩn đoán (AI-3). Không đặt = không ước.
        self.price_in = price_in_per_mtok if price_in_per_mtok is not None else _env_float("FINOBS_LLM_PRICE_IN_PER_MTOK")
        self.price_out = price_out_per_mtok if price_out_per_mtok is not None else _env_float("FINOBS_LLM_PRICE_OUT_PER_MTOK")
        if not self.api_key:
            raise ValueError("Thiếu biến môi trường FINOBS_LLM_API_KEY")

    def cost_usd(self, prompt_tokens: int, completion_tokens: int) -> float | None:
        if self.price_in is None or self.price_out is None:
            return None
        return round((prompt_tokens * self.price_in + completion_tokens * self.price_out) / 1e6, 6)

    def _post(self, payload: bytes, deadline: float) -> dict:
        """Tôn trọng Retry-After và thời gian còn lại của cả phiên điều tra."""
        for attempt in range(self.max_retries + 1):
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                raise TimeoutError("Hết thời gian chờ LLM")
            delay = 2 ** attempt
            req = urllib.request.Request(
                f"{self.base_url}/chat/completions",
                data=payload,
                headers={
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {self.api_key}",
                    "User-Agent": "FinObs-RCA/1.0",
                },
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=min(self.timeout_s, remaining)) as resp:
                    return json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as exc:
                if exc.code not in (429, 500, 502, 503, 504) or attempt == self.max_retries:
                    raise
                hint = retry_after_seconds(exc)
                if exc.code == 429:
                    # Nếu thiếu Retry-After, tránh dồn cả ba lần thử trong vài giây.
                    delay = max(1, hint if hint is not None else 15 * delay)
                elif hint is not None:
                    delay = max(delay, hint)
                if delay >= deadline - time.perf_counter():
                    raise
                exc.close()
            except (urllib.error.URLError, TimeoutError):
                if attempt == self.max_retries or delay >= deadline - time.perf_counter():
                    raise
            time.sleep(delay)
        raise RuntimeError("không tới được LLM")  # không tới đây

    def complete(
        self, messages: list[dict[str, Any]], tools: list[dict[str, Any]], *, deadline: float | None = None,
    ) -> LLMResponse:
        openai_tools = [
            {
                "type": "function",
                "function": {
                    "name": t["name"],
                    "description": t["description"],
                    "parameters": t["input_schema"],
                },
            }
            for t in tools
        ]
        payload = json.dumps({
            "model": self.model,
            "messages": messages,
            "tools": openai_tools,
            "temperature": 0.0,
        }).encode("utf-8")
        started = time.perf_counter()
        data = self._post(payload, started + self.timeout_s if deadline is None else deadline)
        latency = round(time.perf_counter() - started, 3)
        choice = data["choices"][0]["message"]
        calls = []
        for tc in choice.get("tool_calls") or []:
            fn = tc.get("function", {})
            raw_args = fn.get("arguments", "{}")
            try:
                args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
            except json.JSONDecodeError:
                args = {"_unparseable_arguments": raw_args}  # để tool trả lỗi invalid_input cho model tự sửa
            if not isinstance(args, dict):
                args = {"_unparseable_arguments": "expected object"}
            calls.append({"name": fn.get("name"), "args": args, "id": tc.get("id")})
        usage = data.get("usage", {})
        return LLMResponse(
            content=choice.get("content") or "", tool_calls=calls,
            tokens_used=int(usage.get("total_tokens", 0)),
            prompt_tokens=int(usage.get("prompt_tokens", 0)),
            completion_tokens=int(usage.get("completion_tokens", 0)),
            latency_s=latency,
        )


def _env_float(name: str) -> float | None:
    raw = os.environ.get(name)
    try:
        return float(raw) if raw not in (None, "") else None
    except ValueError:
        return None
