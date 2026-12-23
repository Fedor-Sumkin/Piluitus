from __future__ import annotations

import asyncio
import logging
import unittest

from strategy.market_data_bridge_runtime import MarketDataBridgeRuntime


class MarketDataBridgeRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_dispatches_events_in_order_and_acknowledges_them(self):
        runtime = MarketDataBridgeRuntime(maxsize=4)
        received = []
        dispatched = asyncio.Event()

        async def handler(event):
            received.append(event)
            if len(received) == 2:
                dispatched.set()

        async def stream(queue):
            await queue.put({"id": 1})
            await queue.put({"id": 2})
            await dispatched.wait()
            await asyncio.Future()

        runtime_task = asyncio.create_task(
            runtime.run(stream, handler, logging.getLogger("test.bridge"))
        )
        await asyncio.wait_for(dispatched.wait(), timeout=1.0)
        runtime_task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await runtime_task

        self.assertEqual(received, [{"id": 1}, {"id": 2}])
        self.assertEqual(runtime.queue.qsize(), 0)
        self.assertEqual(runtime.queue._unfinished_tasks, 0)

    async def test_rejects_invalid_queue_capacity(self):
        with self.assertRaises(ValueError):
            MarketDataBridgeRuntime(maxsize=0)

    async def test_rejects_negative_error_delay(self):
        with self.assertRaises(ValueError):
            MarketDataBridgeRuntime(error_delay=-0.1)


if __name__ == "__main__":
    unittest.main()
