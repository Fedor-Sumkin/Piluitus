"""HTTP routes for the isolated Futures operator application."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from starlette.concurrency import run_in_threadpool
from fastapi.responses import FileResponse

from monitoring.futures_log_publish import (
    FuturesLogPublishError,
    publish_futures_logs_to_git,
)

router = APIRouter()
TEMPLATE_PATH = Path(__file__).resolve().parents[1] / "interface" / "templates" / "futures_console.html"


def _runtime(request: Request) -> Any:
    runtime = getattr(request.app.state, "futures_runtime", None)
    if runtime is None:
        raise HTTPException(status_code=503, detail="Futures runtime is not initialized")
    return runtime


@router.get("/", include_in_schema=False)
async def futures_console() -> FileResponse:
    if not TEMPLATE_PATH.is_file():
        raise HTTPException(status_code=500, detail="Futures console template is missing")
    return FileResponse(TEMPLATE_PATH, media_type="text/html")


@router.get("/api/v1/futures/status")
async def futures_status(request: Request) -> dict[str, Any]:
    return _runtime(request).status()


@router.get("/api/v1/futures/diagnostics/volume")
async def futures_volume_diagnostics(request: Request) -> dict[str, Any]:
    return _runtime(request).volume_diagnostics.diagnostics()


@router.post("/api/v1/futures/connect")
async def futures_connect(request: Request) -> dict[str, Any]:
    return await _runtime(request).connect_finam()


@router.post("/api/v1/futures/contracts/refresh")
async def futures_contracts_refresh(request: Request) -> dict[str, Any]:
    try:
        return await _runtime(request).refresh_contracts()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/api/v1/futures/account/reconcile")
async def futures_account_reconcile(request: Request) -> dict[str, Any]:
    try:
        return await _runtime(request).reconcile_account()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/api/v1/futures/paper/start")
async def futures_paper_start(request: Request) -> dict[str, Any]:
    try:
        # Resume the same automatic gates instead of starting the worker directly.
        return _runtime(request).resume_paper_automation()
    except (RuntimeError, ValueError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/api/v1/futures/paper/pause")
async def futures_paper_pause(request: Request) -> dict[str, Any]:
    try:
        return _runtime(request).pause_paper_entries()
    except (RuntimeError, ValueError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/api/v1/futures/paper/stop")
async def futures_paper_stop(request: Request) -> dict[str, Any]:
    return _runtime(request).stop_paper()


@router.post("/api/v1/futures/logs/push")
async def futures_logs_push(request: Request) -> dict[str, Any]:
    _runtime(request)
    try:
        return await run_in_threadpool(publish_futures_logs_to_git)
    except FuturesLogPublishError as exc:
        status_code = 502 if exc.code == "GIT_PUSH_FAILED" else 409
        raise HTTPException(
            status_code=status_code,
            detail=exc.public_message,
        ) from exc


@router.post("/api/v1/futures/paper/soak/start")
async def futures_paper_soak_start(request: Request) -> dict[str, Any]:
    try:
        return await _runtime(request).start_paper_soak()
    except (RuntimeError, ValueError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/api/v1/futures/paper/soak/stop")
async def futures_paper_soak_stop(request: Request) -> dict[str, Any]:
    return await _runtime(request).stop_paper_soak()


@router.post("/api/v1/futures/market-data/start")
async def futures_market_data_start(request: Request) -> dict[str, Any]:
    try:
        return await _runtime(request).start_market_data()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/api/v1/futures/market-data/stop")
async def futures_market_data_stop(request: Request) -> dict[str, Any]:
    return await _runtime(request).stop_market_data()
