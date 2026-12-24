from __future__ import annotations

import asyncio
import unittest

from strategy.market_event_runtime import MarketEventRuntime


class MarketEventRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_build_preserves_priority_order_and_payload(self):
        runtime = MarketEventRuntime()
        normal_payload = {"ticker": "AAA"}
        normal = runtime.build(1, "MARKET_TICK", normal_payload)
        emergency = runtime.build(0, "CMD_CLOSE_ALL", {})
        runtime.queue.put_nowait(normal)
        runtime.queue.put_nowait(emergency)

        first = await runtime.queue.get()
        second = await runtime.queue.get()
        self.assertEqual(first[3], "CMD_CLOSE_ALL")
        self.assertEqual(second[3], "MARKET_TICK")
        self.assertIs(second[4], normal_payload)
        runtime.queue.task_done()
        runtime.queue.task_done()

    async def test_maintenance_drain_retains_only_emergency_commands(self):
        runtime = MarketEventRuntime()
        emergency_one = runtime.build(0, "CMD_CLOSE_ALL", {})
        market_event = runtime.build(1, "MARKET_TICK", {"ticker": "AAA"})
        emergency_two = runtime.build(0, "CMD_SET_RISK_LIMIT", {"value": 0.1})
        runtime.queue.put_nowait(market_event)
        runtime.queue.put_nowait(emergency_one)
        runtime.queue.put_nowait(emergency_two)

        discarded = runtime.discard_non_emergency()

        self.assertEqual(discarded, 1)
        self.assertEqual(runtime.queue.qsize(), 2)
        retained = [await runtime.queue.get(), await runtime.queue.get()]
        self.assertEqual({item[3] for item in retained}, {"CMD_CLOSE_ALL", "CMD_SET_RISK_LIMIT"})
        for _ in retained:
            runtime.queue.task_done()
        self.assertEqual(runtime.queue._unfinished_tasks, 0)

    async def test_drain_empty_queue_is_idempotent(self):
        runtime = MarketEventRuntime()
        self.assertEqual(runtime.discard_non_emergency(), 0)
        self.assertEqual(runtime.queue.qsize(), 0)


if __name__ == "__main__":
    unittest.main()
