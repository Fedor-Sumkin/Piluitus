from __future__ import annotations

import asyncio
import unittest

from strategy.market_event_queue import PriorityEventSequencer


class PriorityEventSequencerTests(unittest.IsolatedAsyncioTestCase):
    async def test_equal_priority_items_use_sequence_not_payload_comparison(self):
        sequencer = PriorityEventSequencer()
        first_payload = {"value": object()}
        second_payload = {"value": object()}

        first = sequencer.build(1, "MARKET_TICK", first_payload)
        second = sequencer.build(1, "MARKET_TICK", second_payload)

        self.assertLess(first[1], second[1])
        self.assertIs(first[4], first_payload)
        self.assertIs(second[4], second_payload)
        queue = asyncio.PriorityQueue()
        queue.put_nowait(second)
        queue.put_nowait(first)

        self.assertIs((await queue.get())[4], first_payload)
        self.assertIs((await queue.get())[4], second_payload)

    async def test_priority_precedes_sequence(self):
        sequencer = PriorityEventSequencer()
        normal = sequencer.build(1, "MARKET_TICK", {})
        urgent = sequencer.build(0, "CMD_CLOSE_ALL", {})
        queue = asyncio.PriorityQueue()
        queue.put_nowait(normal)
        queue.put_nowait(urgent)

        self.assertEqual((await queue.get())[3], "CMD_CLOSE_ALL")
        self.assertEqual((await queue.get())[3], "MARKET_TICK")


if __name__ == "__main__":
    unittest.main()
