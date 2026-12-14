"""Local-only demonstration of RCA over fixed, aggregate evidence."""
import json
from threading import Lock
import time
from typing import Literal

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict

from agent.demo_cases import CASES, ROOT, CaseTools
from agent.llm.provider import OpenAICompatibleProvider
from agent.react_agent import AgentConfig, ReActAgent, verify_evidence
from api.demo_key import demo_key

router = APIRouter(prefix="/demo/ai", tags=["RCA"])
BENCH = ROOT / "docs/integration/real-data/evidence/agent-benchmark.json"
REPLAY = ROOT / "reports/integration/llm/second-test.json"
MODEL = "openai/gpt-oss-120b"
LOCK = Lock()


class Investigation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    case_id: str
    mode: Literal["local", "replay", "llm"]


def local_result(case_id, tools):
    """Deterministic reconciliation. No LLM, simulated reasoning, or inferred certainty."""
    calls = [dict(tool=name, result=data, call_id=f"call_{i:03d}") for i, (name, data)
             in enumerate(tools.data.items(), 1)]
    metrics = tools.data["read_metrics"]
    if case_id == "IT-CONTRACT":
        text = (f"PostgreSQL ghi nhận {metrics['total']} vi phạm hợp đồng Binance trong hai phút thử nghiệm. "
                "Chưa xác định được trường nào sai chỉ từ bộ đếm.")
        fix = "Đối chiếu mẫu vi phạm với schema gốc. Giữ nguyên kiểm tra dữ liệu đầu vào."
        fields = [("read_metrics", "total"), ("read_config", "trade_id_type")]
        asset, fault = "finobs:raw.binance.trade", "Vi phạm hợp đồng"
    else:
        bars = tools.data["query_table"]
        if case_id == "BTC-GAP":
            missing = bars["missing_minutes_utc"]
            if not missing or missing != metrics["missing_bronze_utc"]:
                raise ValueError("Changed interval")
            text = (f"Thiếu {len(missing)} phút ngay tại Bronze ({', '.join(missing)} UTC). "
                    "Silver và Gold khớp từng phút. Chưa đủ bằng chứng quy lỗi cho sàn hay Producer.")
            fix = "Đối chiếu thời gian nhận và nhật ký thu thập trước khi quyết định nạp bù."
            fields = [("read_metrics", "bronze"), ("query_table", "candles"), ("query_table", "trades")]
            fault = "Khoảng trống dữ liệu"
        else:
            diff = metrics["removed_duplicates"]
            if diff <= 0:
                raise ValueError("Changed interval")
            text = (f"Giảm {diff:,} giao dịch sau loại trùng, đã tách {metrics['late']:,} bản ghi trễ. "
                    "Tổng giao dịch Gold khớp Silver. Chưa có bằng chứng mất thêm dữ liệu ở bước tạo nến.")
            fix = "Kiểm tra ID giao dịch lặp và lần phát lại trước khi thay đổi quy tắc loại trùng."
            fields = [("read_metrics", "bronze"), ("read_metrics", "removed_duplicates"), ("query_table", "trades")]
            fault = "Đối soát trùng lặp"
        asset = "finobs:bronze.trades_raw"
    evidence = [dict(call_id=a["call_id"], tool=tool, path=[field]) for tool, field in fields
                for a in calls if a["tool"] == tool]
    hyp = dict(rank=1, root_cause=text, fault_type=fault, suspected_asset=asset, confidence=None,
               evidence=evidence, suggested_remediation_text=fix)
    return dict(status="completed", trace=[dict(actions=calls)], hypotheses=[hyp], llm_model="Đối soát cục bộ",
                steps_taken=len(calls), total_tokens=0, verification_errors=[])


def present(raw, tools, job):
    """Do not expose raw model traces, tool payloads, provider errors or credentials to the browser."""
    calls = [a for step in raw["trace"] for a in step["actions"]]
    names = {a["call_id"]: a["tool"] for a in calls}
    observations = {a["call_id"]: json.dumps(a["result"], ensure_ascii=False)
                    for a in calls if "error" not in a["result"]}
    verified, errors = verify_evidence(raw["hypotheses"], observations, names)
    actions = []
    for a in calls:
        name = a["tool"]
        ok = a["call_id"] in observations
        note = tools.notes.get(name) if tools else "Kết quả đã lưu · S002"
        actions.append(dict(call_id=a["call_id"], tool=name, status="ok" if ok else "error",
                            summary=(note or "Đã đọc") if ok else "Công cụ từ chối truy vấn"))
    result = {k: raw[k] for k in ("status", "llm_model", "total_tokens", "steps_taken", "elapsed_seconds",
                                    "prompt_version", "error", "retry_after_s") if k in raw}
    result.update(case_id=job.case_id, mode=job.mode, actions=actions, sources=tools.sources if tools else [],
                  verification_errors=raw["verification_errors"] + errors)
    if job.mode == "llm":
        # Merely quoting the request text or the configuration is insufficient.
        verified = [h for h in verified if any(e["tool"] in ("read_metrics", "query_table")
                                               and e.get("path") for e in h["evidence"])]
    if result["status"] == "completed" and not verified:
        result.update(status="rejected_unverified", error="Chưa có bằng chứng dữ liệu hợp lệ.")
    if result["status"] == "completed" and (any(s["status"] == "error" for s in result["sources"])
                                           or any(a["status"] == "error" for a in actions)):
        result["status"] = "partial"
    if job.mode == "replay" and verified:
        # Show a Vietnamese summary of this known recording, not a new model response.
        if verified[0].get("fault_type") != "FT07_schema_drift":
            raise ValueError("Unexpected replay")
        verified[0].update(root_cause="Bản ghi S002 · Mô hình nghi ngờ thay đổi schema Binance. "
                           "Bằng chứng xác nhận thiếu trường p và tỷ lệ vi phạm 22,28%.",
                           suggested_remediation_text="Lần chạy gốc không đọc được schema. Kiểm tra trường p và kiểu "
                           "dữ liệu của t trước khi cân nhắc điều chỉnh bộ chuyển đổi.")
    result["hypotheses"] = verified
    return result


@router.get("")
def overview(request: Request):
    bench = json.loads(BENCH.read_bytes()) if BENCH.is_file() else dict(rows=[], note="Chưa có kết quả.")
    cases = [dict(id=k, **v) for k, v in CASES.items() if k != "INC-S002" or REPLAY.is_file()]
    return dict(llm_ready=bool(demo_key()), model=MODEL, cases=cases, benchmark=bench,
                recent=getattr(request.app.state, "ai_recent", None))


def run(state, job):
    start = time.monotonic()
    if job.mode == "replay":
        raw = json.loads(REPLAY.read_bytes())
        if raw["incident_id"] != job.case_id or raw["llm_model"] != MODEL or raw["prompt_version"] != "v1.2.0":
            raise ValueError("Wrong recording")
        return present(raw, None, job)
    key = demo_key() if job.mode == "llm" else None
    if job.mode == "llm" and not key:
        raise HTTPException(409, "Chưa bật Groq hoặc phiên đã hết hạn.")
    tools = CaseTools(state, job.case_id)
    if job.mode == "local":
        raw = local_result(job.case_id, tools)
    else:
        provider = OpenAICompatibleProvider(api_key=key, model=MODEL, base_url="https://api.groq.com/openai/v1",
                                            timeout_s=35)
        agent = ReActAgent(toolkit=tools, llm=provider, config=AgentConfig(max_steps=5, timeout_s=150, max_tokens=16000))
        rules = agent.system_prompt.split("## Quy tắc bắt buộc")[-1]
        agent.system_prompt = """Bạn là SRE FinObs. Chỉ điều tra ca đã chọn. Trả tiếng Việt.
Mỗi công cụ nhận {}. Gọi read_metrics trước, rồi query_table nếu có hoặc read_config và read_lineage nếu có.
Dẫn chứng path từ số liệu read_metrics hoặc query_table. Không dẫn từ câu hỏi. Không suy đoán nguyên nhân
ngoài dữ liệu. Khoảng trống Bronze không chứng minh mất kết nối. Gold khớp Silver là đối soát số lượng.
Ca integration là thử nghiệm, không được suy ra lỗi trên sàn thật. Không đề xuất nới lỏng schema.
""" + rules
        raw = agent.diagnose(dict(incident_id=job.case_id, **tools.case))
    raw["elapsed_seconds"] = round(time.monotonic()-start, 3)
    return present(raw, tools, job)


@router.post("/investigate")
def investigate(request: Request, job: Investigation):
    if (not request.client or request.client.host not in {"127.0.0.1", "::1"}
            or request.headers.get("X-FinObs-Demo") != "1" or "origin" in request.headers):
        raise HTTPException(403, "Chỉ chấp nhận yêu cầu từ dashboard nội bộ.")
    if job.case_id not in CASES or (job.case_id == "INC-S002") != (job.mode == "replay"):
        raise HTTPException(422, "Ca điều tra và chế độ không khớp.")
    if not LOCK.acquire(blocking=False):
        raise HTTPException(409, "Đang có một phiên điều tra.")
    try:
        result = run(request.app.state, job)
        request.app.state.ai_recent = result
        return result
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(503, "Không đối soát được nguồn của ca đã chọn. Kiểm tra dịch vụ và dữ liệu.") from None
    finally:
        LOCK.release()
