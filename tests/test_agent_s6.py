"""Agent Sprint 6 (AI): giao thức tool call với LLM thật, retry, chi phí, bộ tool hợp nhất, list_alerts thật."""

from __future__ import annotations

import io
import json
import unittest
import urllib.error
from datetime import datetime, timezone
from unittest import mock

from agent.llm.provider import LLMResponse, OpenAICompatibleProvider, ScriptedFakeLLM
from agent.react_agent import AgentConfig, ReActAgent, _extract_json_block
from agent.run_agent import main
from agent.tools.fake_world import FakeWorld
from agent.tools.live_backends import AlertStore, alert_to_tool_format
from agent.tools.readonly_tools import ReadOnlyToolkit


class RecordingLLM(ScriptedFakeLLM):
    def __init__(self, script):
        super().__init__(script)
        self.seen = []

    def complete(self, messages, tools):
        self.seen.append(json.loads(json.dumps(messages)))
        return super().complete(messages, tools)


class ProtocolTest(unittest.TestCase):
    def test_assistant_tool_calls_precede_tool_messages_with_matching_ids(self):
        llm = RecordingLLM([
            LLMResponse(content="", tool_calls=[
                {"name": "read_lineage", "args": {"asset": "finobs:gold.ohlcv_1m"}, "id": "call_abc"},
                {"name": "read_config", "args": {"path": "config/symbols.json"}, "id": "call_def"},
            ], tokens_used=10, prompt_tokens=8, completion_tokens=2),
            LLMResponse(content='Kết luận:\n{"hypotheses": []}', tokens_used=5),
        ])
        res = ReActAgent(toolkit=ReadOnlyToolkit(), llm=llm).diagnose({"incident_id": "INC-1"})
        second = llm.seen[1]
        assistant = second[2]
        self.assertEqual(assistant["role"], "assistant")
        self.assertEqual([tc["id"] for tc in assistant["tool_calls"]], ["call_abc", "call_def"])
        self.assertEqual(json.loads(assistant["tool_calls"][0]["function"]["arguments"]), {"asset": "finobs:gold.ohlcv_1m"})
        self.assertEqual([m["tool_call_id"] for m in second[3:5]], ["call_abc", "call_def"])
        self.assertEqual(json.loads(second[3]["content"])["call_id"], "call_001")  # id nội bộ cho bằng chứng
        self.assertEqual(res["status"], "rejected_unverified")  # JSON lẫn trong văn bản vẫn parse được
        self.assertEqual(res["llm_calls"][0]["prompt_tokens"], 8)
        self.assertIsNone(res["cost_usd"])  # ScriptedFakeLLM không có giá

    def test_cannot_cite_error_from_failed_tool(self):
        llm = RecordingLLM([
            LLMResponse(content="", tool_calls=[{"name": "read_config", "args": {"path": ".env"}}]),
            LLMResponse(content=json.dumps({"hypotheses": [{"evidence": [
                {"call_id": "call_001", "tool": "read_config", "excerpt": "forbidden_path"},
            ]}]})),
        ])
        result = ReActAgent(llm=llm).diagnose({})
        self.assertEqual(result["status"], "rejected_unverified")
        self.assertEqual(result["trace"][0]["actions"][0]["result"]["error"]["code"], "forbidden_path")

    def test_extract_json_from_prose(self):
        self.assertEqual(_extract_json_block('Đây là kết quả: {"hypotheses": [1]} hết.'), {"hypotheses": [1]})
        self.assertEqual(_extract_json_block('```json\n{"a": 2}\n```'), {"a": 2})
        with self.assertRaises(json.JSONDecodeError):
            _extract_json_block("không có json")


class FakeHTTP:
    def __init__(self, body: dict):
        self.body = json.dumps(body).encode()

    def read(self):
        return self.body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class ProviderTest(unittest.TestCase):
    RESPONSE = {"choices": [{"message": {"content": None, "tool_calls": [
        {"id": "call_x", "type": "function", "function": {"name": "read_incident", "arguments": '{"start": "a"}'}},
        {"id": "call_y", "type": "function", "function": {"name": "read_config", "arguments": "{bad json"}},
    ]}}], "usage": {"total_tokens": 1500, "prompt_tokens": 1200, "completion_tokens": 300}}

    def _provider(self):
        return OpenAICompatibleProvider(api_key="test-key", base_url="http://llm.test/v1", model="m",
                                        price_in_per_mtok=0.15, price_out_per_mtok=0.60)

    def test_parses_ids_usage_and_cost(self):
        prov = self._provider()
        with mock.patch("urllib.request.urlopen", return_value=FakeHTTP(self.RESPONSE)) as op:
            resp = prov.complete([{"role": "user", "content": "x"}], ReadOnlyToolkit().definitions())
        request = op.call_args[0][0]
        self.assertEqual(request.get_header("User-agent"), "FinObs-RCA/1.0")
        sent = json.loads(request.data)
        self.assertEqual(sent["tools"][0]["type"], "function")
        self.assertEqual([c["id"] for c in resp.tool_calls], ["call_x", "call_y"])
        self.assertEqual(resp.tool_calls[1]["args"], {"_unparseable_arguments": "{bad json"})
        self.assertEqual((resp.prompt_tokens, resp.completion_tokens), (1200, 300))
        self.assertAlmostEqual(prov.cost_usd(1200, 300), (1200 * 0.15 + 300 * 0.60) / 1e6)

    def test_retries_on_429_then_succeeds(self):
        prov = self._provider()
        err = urllib.error.HTTPError("http://llm.test", 429, "rate", {}, io.BytesIO(b""))
        with mock.patch("urllib.request.urlopen", side_effect=[err, FakeHTTP(self.RESPONSE)]), \
                mock.patch("time.sleep") as sleep:
            prov.complete([], [])
        sleep.assert_called_once_with(15)

    def test_retries_after_header_within_budget(self):
        for key, value, seconds in (("Retry-After", "7", 7), ("retry-after", "1.21", 2),
                                    ("Retry-After", "bogus", 15)):
            with self.subTest(value=value):
                err = urllib.error.HTTPError("http://llm.test", 429, "rate", {key: value}, io.BytesIO())
                with mock.patch("urllib.request.urlopen", side_effect=[err, FakeHTTP(self.RESPONSE)]), \
                        mock.patch("time.sleep") as sleep:
                    self._provider().complete([], [])
                sleep.assert_called_once_with(seconds)

    def test_agent_rate_limited_no_retry_or_secret_leak(self):
        err = urllib.error.HTTPError("http://llm.test/private", 429, "private",
                                     {"retry-after": "61"}, io.BytesIO(b"private"))
        with mock.patch("urllib.request.urlopen", side_effect=err) as op, mock.patch("time.sleep") as sleep:
            result = ReActAgent(llm=self._provider(), config=AgentConfig(timeout_s=10)).diagnose({})
        sleep.assert_not_called()
        op.assert_called_once()
        self.assertLessEqual(op.call_args.kwargs["timeout"], 10)
        self.assertEqual(result["status"], "rate_limited")
        self.assertEqual(result["retry_after_s"], 61)
        self.assertIn("429", result["error"])
        self.assertNotIn("private", json.dumps(result))

    def test_cli_reports_rate_limit_without_traceback(self):
        err = urllib.error.HTTPError("http://llm.test", 429, "rate", {"Retry-After": "90"}, io.BytesIO())
        with mock.patch.dict("os.environ", {"FINOBS_LLM_API_KEY": "test-key"}), \
                mock.patch("urllib.request.urlopen", side_effect=err), \
                mock.patch("sys.stdout", new_callable=io.StringIO) as out, \
                mock.patch("sys.stderr", new_callable=io.StringIO) as warning:
            code = main(["--timeout", "5", "--use-live-llm"])
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(out.getvalue())["status"], "rate_limited")
        self.assertIn("90", warning.getvalue())
        self.assertNotIn("test-key", warning.getvalue())

    def test_agent_timeout_preserves_completed_calls(self):
        err = TimeoutError("private")
        prov = self._provider()
        prov.max_retries = 0
        with mock.patch("urllib.request.urlopen", side_effect=[FakeHTTP(self.RESPONSE), err]):
            result = ReActAgent(llm=prov).diagnose({})
        self.assertEqual(result["status"], "timeout")
        self.assertEqual(result["total_tokens"], 1500)
        self.assertEqual(len(result["trace"]), 1)
        self.assertNotIn("private", json.dumps(result))

    def test_does_not_retry_on_401(self):
        prov = self._provider()
        err = urllib.error.HTTPError("http://llm.test", 401, "auth", {}, io.BytesIO(b""))
        with mock.patch("urllib.request.urlopen", side_effect=err), mock.patch("time.sleep"):
            with self.assertRaises(urllib.error.HTTPError):
                prov.complete([], [])


class ToolkitTest(unittest.TestCase):
    def test_read_config_discovers_public_files_and_resolves_real_schema(self):
        tk = ReadOnlyToolkit()
        tool = next(item for item in tk.definitions() if item["name"] == "read_config")
        paths = tool["input_schema"]["properties"]["path"]["enum"]
        for name in paths:
            with self.subTest(path=name):
                self.assertEqual(tk.call("read_config", {"path": name})["path"], name)
        result = tk.call("read_config", {"path": "contracts/binance_trade.json"})
        self.assertEqual(result["path"], "platform/contracts/binance_trade.schema.json")
        schema = json.loads(result["content"])["properties"]["payload"]
        self.assertIn("p", schema["required"])
        self.assertEqual(schema["properties"]["t"]["type"], "integer")

    def test_read_config_rejects_nonpublic_paths_and_traversal(self):
        tk = ReadOnlyToolkit()
        for name in ("contracts/../.env", "config/unknown.yaml", "observability/metric_catalog.yaml.bak",
                     "/platform/contracts/binance_trade.schema.json", "platform/contracts/validate.py",
                     "config/contracts/vnstock_trade.json"):
            with self.subTest(path=name):
                self.assertEqual(tk.call("read_config", {"path": name})["error"]["code"], "forbidden_path")

    def test_sql_executor_gets_validated_sql_with_limit(self):
        calls = []
        tk = ReadOnlyToolkit(table_rows={}, sql_executor=lambda sql, table: calls.append((sql, table)) or [{"n": 1}])
        out = tk.call("query_table", {"sql": "SELECT count(*) AS n FROM bronze.trades_raw"})
        self.assertEqual(out["rows"], [{"n": 1}])
        self.assertEqual(calls, [("SELECT count(*) AS n FROM bronze.trades_raw LIMIT 100", "bronze.trades_raw")])
        self.assertEqual(tk.call("query_table", {"sql": "DROP TABLE silver.trades"})["error"]["code"], "forbidden_sql")
        failing = ReadOnlyToolkit(sql_executor=lambda sql, table: (_ for _ in ()).throw(RuntimeError("trino down")))
        self.assertEqual(failing.call("query_table", {"sql": "SELECT 1 FROM silver.trades"})["error"]["code"],
                         "query_failed")

    def test_from_world_reads_only_scenario_data(self):
        alert = alert_to_tool_format({"detector": "cross_source_c1", "metric": "close_price", "source": "kraken",
                                      "symbol": "BTC/USD", "asset": "finobs:raw.kraken.trade",
                                      "detected_at": "2026-11-25T20:10:00.000Z", "severity": "critical",
                                      "score": 50.0, "evidence": {"attribution": "cross_sectional_median"}})
        world = FakeWorld(alerts=[alert])
        tk = ReadOnlyToolkit.from_world(world)
        out = tk.call("read_incident", {"start": "2026-11-25T20:00:00.000Z", "end": "2026-11-25T20:30:00.000Z"})
        self.assertEqual(out["alerts"]["count"], 1)
        self.assertIn("kraken", out["contract_violations"]["source"])
        self.assertEqual(tk.call("query_table", {"sql": "SELECT * FROM gold.ohlcv_1m"})["rows"], [])  # không dữ liệu giả

    def test_alert_store_maps_rows(self):
        class Cur:
            description = [(c,) for c in ("alert_id", "detector", "metric", "source", "symbol", "asset",
                                          "detected_at", "severity", "observed", "baseline", "evidence", "status")]

            def execute(self, sql, params):
                self.sql, self.params = sql, params

            def fetchall(self):
                return [("AL-1", "rule_threshold", "contract_violation_count_1m", "binance", "BTCUSDT",
                         "finobs:raw.binance.trade", datetime(2026, 11, 25, 20, 1, tzinfo=timezone.utc), "high",
                         12.0, None, json.dumps({"rule": "contract_violation_count_1m > 0"}), "open")]

            def __enter__(self):
                return self

            def __exit__(self, *e):
                return False

        cur = Cur()

        class Conn:
            def cursor(self):
                return cur

            def __enter__(self):
                return self

            def __exit__(self, *e):
                return False

        rows = AlertStore(connect=Conn).alerts(datetime(2026, 11, 25, tzinfo=timezone.utc),
                                               datetime(2026, 11, 26, tzinfo=timezone.utc), ["high", "critical"],
                                               asset="finobs:raw.binance.trade")
        self.assertEqual(rows[0]["detected_at"], "2026-11-25T20:01:00.000Z")
        self.assertEqual(rows[0]["observed"], 12.0)
        self.assertIn("luật contract_violation_count_1m > 0", rows[0]["message"])
        self.assertIn("asset = %s", cur.sql)


if __name__ == "__main__":
    unittest.main()
