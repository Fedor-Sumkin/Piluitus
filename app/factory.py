"""FastAPI factory for the Futures-only application."""
from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, Callable

from fastapi import FastAPI

from app.routes import router
from app.runtime import FuturesRuntime


def create_app(
    *,
    runtime_factory: Callable[[], FuturesRuntime] | None = None,
    runtime_options: dict[str, Any] | None = None,
) -> FastAPI:
    """Create an isolated app; configuration and network access are deferred to lifespan/actions."""
    options = dict(runtime_options or {})
    factory = runtime_factory or (lambda: FuturesRuntime(**options))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        runtime = factory()
        app.state.futures_runtime = runtime
        try:
            startup = getattr(runtime, "startup", None)
            if callable(startup):
                await startup()
            yield
        finally:
            await runtime.close()
            app.state.futures_runtime = None

    app = FastAPI(title="PILUITUS Futures", version="1.0", lifespan=lifespan)
    app.include_router(router)
    return app
