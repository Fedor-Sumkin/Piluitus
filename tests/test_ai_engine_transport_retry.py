"""Regression tests for bounded vLLM request retries and timeout classification."""
from __future__ import annotations

import asyncio
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from ai_engine import AIEngine, VLLMCircuitOpenError
from config import Settings


class AIEngineTransportRetryTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _response(content: str = '{"final_decision":"HOLD","confidence_score":0.8}') -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [{
                    "message": {"content": content},
                    "finish_reason": "stop",
                }],
                "usage": {"completion_tokens": 32},
            },
            request=httpx.Request("POST", "http://localhost/v1/chat/completions"),
        )

    @staticmethod
    def _engine(side_effect) -> AIEngine:
        engine = object.__new__(AIEngine)
        engine.api_path = "/v1/chat/completions"
        engine.model_name = "test-model"
        engine.client = type("FakeClient", (), {})()
        engine.client.post = AsyncMock(side_effect=side_effect)
        return engine

    async def test_read_timeout_retries_once_and_recovers(self) -> None:
        engine = self._engine([
            httpx.ReadTimeout("first attempt timed out"),
            self._response(),
        ])
        with patch("ai.ai_engine.asyncio.sleep", new_callable=AsyncMock):
            response = await engine._post_with_retry(
                engine.api_path,
                json={"model": "test-model"},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(engine.client.post.await_count, 2)

    async def test_timeout_error_retries_once_and_recovers(self) -> None:
        engine = self._engine([
            TimeoutError("first attempt timed out"),
            self._response(),
        ])
        with patch("ai.ai_engine.asyncio.sleep", new_callable=AsyncMock):
            response = await engine._post_with_retry(
                engine.api_path,
                json={"model": "test-model"},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(engine.client.post.await_count, 2)

    async def test_second_timeout_is_request_error_not_contract_violation(self) -> None:
        engine = self._engine([
            TimeoutError("first attempt timed out"),
            TimeoutError("second attempt timed out"),
        ])
        payload = {
            "ticker": "HYDR",
            "price": 0.53,
            "volume": 100,
            "candidate_direction": "SELL",
            "metrics": {
                "price_change_pct": -0.1,
                "price_vs_vwap_pct": -0.1,
                "volume_spike": 2.0,
                "spread_pct": 0.1,
                "spread_available": 1.0,
                "bid_ask_available": 1.0,
            },
        }
        with (
            patch.object(Settings, "VLLM_TIMEOUT", 1),
            patch("ai.ai_engine.asyncio.sleep", new_callable=AsyncMock),
        ):
            result = await engine.analyze_market_anomaly(payload)

        self.assertEqual(engine.client.post.await_count, 2)
        self.assertEqual(result["final_decision"], "HOLD")
        self.assertFalse(result["model_contract_violation"])
        self.assertTrue(result["request_error"])
        self.assertEqual(result["request_error_type"], "timeout")
        self.assertEqual(result["error_type"], "timeout")
        self.assertFalse(result["confidence_valid"])

    async def test_connect_failures_open_circuit_and_suppress_followup_posts(self) -> None:
        engine = self._engine([
            httpx.ConnectError("server unavailable"),
            httpx.ConnectError("server unavailable"),
            self._response(),
        ])
        with (
            patch.object(Settings, "VLLM_CONNECT_BACKOFF_BASE_SEC", 1.0),
            patch.object(Settings, "VLLM_CONNECT_BACKOFF_MAX_SEC", 1.0),
            patch("ai.ai_engine.asyncio.sleep", new_callable=AsyncMock),
        ):
            with self.assertRaises(httpx.ConnectError):
                await engine._post_with_retry(
                    engine.api_path,
                    json={"model": "test-model"},
                )

            self.assertEqual(engine.client.post.await_count, 2)
            with self.assertRaises(VLLMCircuitOpenError):
                await engine._post_with_retry(
                    engine.api_path,
                    json={"model": "test-model"},
                )
            # An open circuit must fail fast without making another network request.
            self.assertEqual(engine.client.post.await_count, 2)

            # A successful probe closes the circuit and clears the backoff state.
            await engine._record_transport_success()
            response = await engine._post_with_retry(
                engine.api_path,
                json={"model": "test-model"},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(engine.client.post.await_count, 3)
        self.assertEqual(engine._transport_failure_count, 0)
        self.assertEqual(engine._transport_open_until, 0.0)

    async def test_transport_metrics_are_bound_to_each_candidate_response(self) -> None:
        first = self._response()
        second = self._response()
        engine = self._engine([first, second])
        first_task, second_task = await asyncio.gather(
            engine._post_with_retry(
                engine.api_path, json={"model": "test-model"},
                request_context={
                    "candidate_id": "candidate-A", "ticker": "SBER",
                    "request_id": "request-A", "stage": "PRIMARY",
                },
            ),
            engine._post_with_retry(
                engine.api_path, json={"model": "test-model"},
                request_context={
                    "candidate_id": "candidate-B", "ticker": "GAZP",
                    "request_id": "request-B", "stage": "CONTRACT_RETRY",
                },
            ),
        )
        first_metrics = first_task.extensions["piluitus_transport_metrics"]
        second_metrics = second_task.extensions["piluitus_transport_metrics"]
        self.assertEqual(first_metrics["candidate_id"], "candidate-A")
        self.assertEqual(first_metrics["ticker"], "SBER")
        self.assertEqual(first_metrics["request_id"], "request-A")
        self.assertEqual(second_metrics["candidate_id"], "candidate-B")
        self.assertEqual(second_metrics["ticker"], "GAZP")
        self.assertEqual(second_metrics["request_id"], "request-B")
        self.assertEqual(second_metrics["stage"], "CONTRACT_RETRY")

    async def test_transport_concurrency_is_measured_without_throttling(self) -> None:
        engine = self._engine([])
        both_started = asyncio.Event()
        release = asyncio.Event()
        started = 0

        async def delayed_post(*args, **kwargs):
            nonlocal started
            started += 1
            if started == 2:
                both_started.set()
            await release.wait()
            return self._response()

        engine.client.post = AsyncMock(side_effect=delayed_post)
        first = asyncio.create_task(
            engine._post_with_retry(engine.api_path, json={"model": "test-model"}, retries=0)
        )
        second = asyncio.create_task(
            engine._post_with_retry(engine.api_path, json={"model": "test-model"}, retries=0)
        )
        await asyncio.wait_for(both_started.wait(), timeout=1.0)
        self.assertEqual(engine._transport_inflight_count, 2)
        release.set()
        responses = await asyncio.gather(first, second)

        self.assertEqual([response.status_code for response in responses], [200, 200])
        self.assertEqual(engine._transport_peak_inflight, 2)
        self.assertEqual(engine._transport_inflight_count, 0)
        self.assertEqual(engine.client.post.await_count, 2)

    async def test_transport_attempt_emits_info_level_timing_metrics(self) -> None:
        engine = self._engine([self._response()])
        with patch("ai.ai_engine.log.info") as info:
            response = await engine._post_with_retry(
                engine.api_path,
                json={"model": "test-model"},
                retries=0,
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(engine._transport_last_metrics["status_code"], 200)
        self.assertGreaterEqual(engine._transport_last_metrics["queue_wait_ms"], 0.0)
        self.assertGreaterEqual(engine._transport_last_metrics["elapsed_ms"], 0.0)
        self.assertTrue(any(
            call.args and "[vLLM TRANSPORT]" in str(call.args[0])
            for call in info.call_args_list
        ))

    async def test_transport_semaphore_caps_concurrency(self) -> None:
        engine = self._engine([])
        first_started = asyncio.Event()
        release = asyncio.Event()
        started = 0

        async def delayed_post(*args, **kwargs):
            nonlocal started
            started += 1
            first_started.set()
            await release.wait()
            return self._response()

        engine.client.post = AsyncMock(side_effect=delayed_post)
        with patch.object(Settings, "VLLM_MAX_CONCURRENCY", 1):
            first = asyncio.create_task(
                engine._post_with_retry(engine.api_path, json={"model": "test-model"}, retries=0)
            )
            second = asyncio.create_task(
                engine._post_with_retry(engine.api_path, json={"model": "test-model"}, retries=0)
            )
            await asyncio.wait_for(first_started.wait(), timeout=1.0)
            await asyncio.sleep(0.02)
            self.assertEqual(started, 1)
            self.assertEqual(engine._transport_inflight_count, 1)
            release.set()
            responses = await asyncio.gather(first, second)

        self.assertEqual([response.status_code for response in responses], [200, 200])
        self.assertEqual(started, 2)
        self.assertEqual(engine._transport_peak_inflight, 1)
        self.assertEqual(engine._transport_inflight_count, 0)

    async def test_caller_cancellation_is_not_retried_or_swallowed(self) -> None:
        engine = self._engine([asyncio.CancelledError()])
        with self.assertRaises(asyncio.CancelledError):
            await engine._post_with_retry(
                engine.api_path,
                json={"model": "test-model"},
            )
        self.assertEqual(engine.client.post.await_count, 1)
        self.assertEqual(engine._transport_inflight_count, 0)

    def test_effective_max_concurrency_is_bounded(self) -> None:
        with patch.object(Settings, "VLLM_MAX_CONCURRENCY", 0):
            self.assertEqual(AIEngine._effective_max_concurrency(), 1)
        with patch.object(Settings, "VLLM_MAX_CONCURRENCY", 6):
            self.assertEqual(AIEngine._effective_max_concurrency(), 6)
        with patch.object(Settings, "VLLM_MAX_CONCURRENCY", 99):
            self.assertEqual(AIEngine._effective_max_concurrency(), 16)

    def test_effective_generation_budget_respects_compact_json_contract(self) -> None:
        with patch.object(Settings, "VLLM_MAX_TOKENS", 512):
            self.assertEqual(AIEngine._effective_max_tokens(), 512)
        with patch.object(Settings, "VLLM_MAX_TOKENS", 128):
            self.assertEqual(AIEngine._effective_max_tokens(), 384)
        with patch.object(Settings, "VLLM_MAX_TOKENS", 1024):
            self.assertEqual(AIEngine._effective_max_tokens(), 768)

    async def test_contract_repair_and_compatibility_fallback_are_single_attempts(self) -> None:
        malformed = self._response("not-json")
        unsupported = httpx.Response(
            400,
            json={"error": {"message": "response_format json_schema is not supported"}},
            request=httpx.Request("POST", "http://localhost/v1/chat/completions"),
        )
        recovered = self._response(
            '{"final_decision":"HOLD","confidence_score":0.7,"reason_code":"HOLD_UNCLEAR"}'
        )
        engine = self._engine([])
        engine._post_with_retry = AsyncMock(side_effect=[malformed, unsupported, recovered])
        parsed = [
            {
                "error_type": "text_parsing",
                "contract_error_type": "invalid_json",
                "exc": "invalid JSON",
                "finish_reason": "stop",
            },
            {
                "final_decision": "HOLD",
                "model_decision": "HOLD",
                "model_reason_code": "HOLD_UNCLEAR",
                "confidence_score": 0.7,
            },
        ]
        with patch.object(engine, "_cpu_intensive_processing", side_effect=parsed):
            result = await engine.analyze_market_anomaly({
                "ticker": "SBER",
                "price": 100.0,
                "volume": 100,
                "candidate_direction": "BUY",
                "metrics": {},
            })

        self.assertEqual(engine._post_with_retry.await_count, 3)
        # Primary request keeps the default bounded retry. Repair and its
        # compatibility fallback must never multiply the recovery latency.
        self.assertNotIn("retries", engine._post_with_retry.await_args_list[0].kwargs)
        for call in engine._post_with_retry.await_args_list[1:]:
            self.assertEqual(call.kwargs["retries"], 0)
            self.assertFalse(call.kwargs["retry_timeouts"])
        self.assertEqual(result["final_decision"], "HOLD")
        self.assertTrue(result["contract_retry_recovered"])

    async def test_response_format_compatibility_retries_are_bounded(self) -> None:
        unsupported_schema = httpx.Response(
            400,
            json={"error": {"message": "response_format json_schema is not supported"}},
            request=httpx.Request("POST", "http://localhost/v1/chat/completions"),
        )
        unsupported_json_mode = httpx.Response(
            400,
            json={"error": {"message": "response_format json_object is not supported"}},
            request=httpx.Request("POST", "http://localhost/v1/chat/completions"),
        )
        engine = self._engine([])
        engine._post_with_retry = AsyncMock(
            side_effect=[unsupported_schema, unsupported_json_mode, self._response()]
        )
        payload = {
            "ticker": "SBER",
            "price": 100.0,
            "volume": 500,
            "candidate_direction": "BUY",
            "metrics": {},
        }

        result = await engine.analyze_market_anomaly(payload)

        self.assertEqual(engine._post_with_retry.await_count, 3)
        primary = engine._post_with_retry.await_args_list[0]
        json_mode = engine._post_with_retry.await_args_list[1]
        prompt_only = engine._post_with_retry.await_args_list[2]
        self.assertNotIn("retries", primary.kwargs)
        self.assertEqual(primary.kwargs["json"]["response_format"]["type"], "json_schema")
        self.assertEqual(json_mode.kwargs["retries"], 0)
        self.assertEqual(
            json_mode.kwargs["json"]["response_format"], {"type": "json_object"}
        )
        self.assertEqual(prompt_only.kwargs["retries"], 0)
        self.assertNotIn("response_format", prompt_only.kwargs["json"])
        self.assertFalse(prompt_only.kwargs["retry_timeouts"])
        self.assertEqual(engine.client.post.await_count, 0)
        self.assertEqual(result["final_decision"], "HOLD")
        self.assertFalse(result["model_contract_violation"])


if __name__ == "__main__":
    unittest.main()
