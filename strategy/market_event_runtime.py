from __future__ import annotations

import asyncio
from typing import Any

from strategy.market_event_queue import PriorityEventSequencer, PriorityItem


class MarketEventRuntime:
    """Owns market-event queue creation, sequencing, and safe maintenance drains."""

    def __init__(self, *, maxsize: int = 1000) -> None:
        self.queue: asyncio.PriorityQueue[PriorityItem] = asyncio.PriorityQueue(maxsize=maxsize)
        self._sequencer = PriorityEventSequencer()

    def build(self, priority: int, event_type: str, payload: dict[str, Any]) -> PriorityItem:
        return self._sequencer.build(priority, event_type, payload)

    def discard_non_emergency(self) -> int:
        """Drop stale queued work while retaining priority-zero operator commands."""
        retained: list[PriorityItem] = []
        discarded = 0
        while True:
            try:
                item = self.queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            try:
                if item[0] == 0:
                    retained.append(item)
                else:
                    discarded += 1
            finally:
                self.queue.task_done()
        for item in retained:
            self.queue.put_nowait(item)
        return discarded
