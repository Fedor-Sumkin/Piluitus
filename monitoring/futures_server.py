"""Clean operator-driven shutdown for the dedicated Futures Uvicorn process."""
from __future__ import annotations

import logging
from typing import Any


def run_futures_uvicorn(app: Any, *, host: str, port: int) -> None:
    """Run Uvicorn and treat Ctrl+C as an ordinary operator shutdown."""
    import uvicorn

    try:
        uvicorn.run(
            app,
            host=host,
            port=port,
            reload=False,
            log_config=None,
        )
    except KeyboardInterrupt:
        # Uvicorn has already completed its graceful lifespan shutdown before
        # asyncio.run translates the SIGINT cancellation into KeyboardInterrupt.
        # Swallow only this top-level operator interrupt to avoid a noisy traceback.
        logging.getLogger("uvicorn.error").info(
            "Futures server stopped by operator."
        )
