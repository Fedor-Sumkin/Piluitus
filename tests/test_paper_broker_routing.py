from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from execution.entry_execution import ExecutionEntryMixin


class PaperBrokerRoutingTests(unittest.IsolatedAsyncioTestCase):
    async def test_paper_mode_never_calls_broker(self):
        broker = SimpleNamespace(place_order=AsyncMock(return_value={"order_id": "unexpected"}))
        engine = object.__new__(ExecutionEntryMixin)
        engine.paper_mode = True
        engine.broker = broker

        result = await engine._route_order_to_broker("SBER", 1, "BUY", "paper-client")

        self.assertEqual(result, (None, None))
        broker.place_order.assert_not_awaited()

    async def test_paper_mode_does_not_require_a_broker_client(self):
        engine = object.__new__(ExecutionEntryMixin)
        engine.paper_mode = True
        engine.broker = None

        self.assertEqual(
            await engine._route_order_to_broker("SBER", 1, "BUY", "paper-client"),
            (None, None),
        )

    async def test_live_mode_routes_exact_order_to_broker(self):
        broker = SimpleNamespace(
            place_order=AsyncMock(return_value={"order_id": "FINAM-123"})
        )
        engine = object.__new__(ExecutionEntryMixin)
        engine.paper_mode = False
        engine.broker = broker

        result = await engine._route_order_to_broker("SBER", 2, "SELL", "live-client")

        self.assertEqual(result, ({"order_id": "FINAM-123"}, None))
        broker.place_order.assert_awaited_once_with(
            "SBER", 2, "SELL", 0.0, "live-client"
        )

    async def test_live_mode_without_broker_returns_explicit_error(self):
        engine = object.__new__(ExecutionEntryMixin)
        engine.paper_mode = False
        engine.broker = None

        self.assertEqual(
            await engine._route_order_to_broker("SBER", 1, "BUY", "live-client"),
            (None, "Broker client is None"),
        )


if __name__ == "__main__":
    unittest.main()
