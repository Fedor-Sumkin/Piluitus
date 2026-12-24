from __future__ import annotations

import asyncio
from itertools import count
from typing import Any, TypeAlias


PriorityItem: TypeAlias = tuple[int, int, float, str, dict[str, Any]]


class PriorityEventSequencer:
    """Build comparable priority-queue items without comparing event payloads.

    The sequence number is a deterministic tie-breaker for events with the same
    priority. The monotonic event timestamp is retained for queue diagnostics.
    """

    def __init__(self) -> None:
        self._sequence = count()

    def build(
        self,
        priority: int,
        event_type: str,
        payload: dict[str, Any],
    ) -> PriorityItem:
        loop = asyncio.get_running_loop()
        return (
            int(priority),
            next(self._sequence),
            loop.time(),
            str(event_type),
            payload,
        )
