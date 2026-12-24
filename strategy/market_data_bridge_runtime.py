from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any


MarketEventHandler = Callable[[Any], Awaitable[None]]
MarketStreamRunner = Callable[[asyncio.Queue[Any]], Awaitable[None]]


class MarketDataBridgeRuntime:
    """Owns the bounded provider-to-application event bridge lifecycle."""

    def __init__(self, *, maxsize: int = 50_000, error_delay: float = 0.1) -> None:
        if maxsize <= 0:
            raise ValueError("maxsize must be positive")
        if error_delay < 0:
            raise ValueError("error_delay must be non-negative")
        self.queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=maxsize)
        self.error_delay = float(error_delay)

    async def run(
        self,
        stream_runner: MarketStreamRunner,
        event_handler: MarketEventHandler,
        logger: Any,
    ) -> None:
        """Run provider stream and its single ordered consumer in one TaskGroup."""
        async def bridge_worker() -> None:
            while True:
                try:
                    event = await self.queue.get()
                    try:
                        await event_handler(event)
                    finally:
                        self.queue.task_done()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.error(
                        "Ошибка моста WebSocket-котировок: %s",
                        exc,
                        exc_info=True,
                    )
                    await asyncio.sleep(self.error_delay)

        async with asyncio.TaskGroup() as task_group:
            task_group.create_task(stream_runner(self.queue), name="finam-market-stream")
            task_group.create_task(bridge_worker(), name="finam-bridge-worker")
