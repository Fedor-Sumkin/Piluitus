"""FastAPI factory for the Futures-only application."""
from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, Callable

from fastapi import FastAPI
from fastapi.responses import JSONResponse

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

    @app.middleware("http")
    async def reject_cross_site_mutations(request, call_next):
        if request.method.upper() in {"POST", "PUT", "PATCH", "DELETE"}:
            fetch_site = request.headers.get("sec-fetch-site", "").strip().lower()
            origin = request.headers.get("origin", "").strip().rstrip("/")
            host = request.headers.get("host", "").strip()
            expected_origin = f"{request.url.scheme}://{host}".rstrip("/")
            if fetch_site == "cross-site" or (origin and origin != expected_origin):
                return JSONResponse(
                    {"detail": "Cross-origin state-changing requests are not allowed"},
                    status_code=403,
                )
        return await call_next(request)

    app.include_router(router)
    return app
