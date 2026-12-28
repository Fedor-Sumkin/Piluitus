"""Authenticated loopback request for graceful, identity-checked PAPER shutdown."""
from __future__ import annotations

import ipaddress
from typing import Any
from urllib.parse import urlsplit

import httpx


def _validate_loopback_url(base_url: str) -> str:
    parsed = urlsplit(str(base_url or "").strip())
    if parsed.scheme != "http" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("Guardian control URL must be a plain local HTTP URL")
    try:
        loopback = parsed.hostname.lower() == "localhost" or ipaddress.ip_address(parsed.hostname).is_loopback
    except ValueError:
        loopback = False
    if not loopback or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("Guardian control URL must target localhost/loopback without a path")
    return f"http://{parsed.netloc}"


def request_graceful_paper_stop(snapshot: dict[str, Any], *, base_url: str, token: str, timeout_seconds: float = 5.0) -> dict[str, Any]:
    """Ask the exact PAPER runtime to pause and stop itself; never signal a PID."""
    if not isinstance(snapshot, dict):
        raise ValueError("PAPER telemetry snapshot must be an object")
    process, trading = snapshot.get("process"), snapshot.get("trading")
    if not isinstance(process, dict) or not isinstance(trading, dict):
        raise ValueError("PAPER telemetry is missing process/trading identity")
    pid, run_id, session_id = process.get("pid"), process.get("run_id"), trading.get("session_id")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        raise ValueError("PAPER telemetry PID is invalid")
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("PAPER telemetry run_id is missing; refusing process control")
    if not isinstance(session_id, str) or not session_id.strip():
        raise ValueError("PAPER telemetry session_id is missing; refusing process control")
    if str(trading.get("mode", "")).upper() != "PAPER":
        raise ValueError("Guardian process control accepts PAPER telemetry only")
    if not isinstance(token, str) or not token.strip():
        raise ValueError("PILUITUS_GUARDIAN_CONTROL_TOKEN is not configured")
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")
    url = _validate_loopback_url(base_url) + "/api/v1/guardian/paper/stop"
    try:
        response = httpx.post(url, json={"pid": pid, "run_id": run_id, "session_id": session_id},
                              headers={"X-Guardian-Control-Token": token.strip()}, timeout=timeout_seconds)
    except httpx.RequestError as exc:
        raise RuntimeError(f"Guardian could not reach the local PAPER control endpoint: {type(exc).__name__}") from exc
    try:
        payload = response.json()
    except ValueError as exc:
        raise RuntimeError(f"PAPER control endpoint returned non-JSON response (HTTP {response.status_code})") from exc
    if not isinstance(payload, dict):
        raise RuntimeError("PAPER control endpoint returned an invalid response")
    if response.status_code not in (202, 409):
        detail = payload.get("detail") or payload.get("message") or f"HTTP {response.status_code}"
        raise RuntimeError(f"PAPER graceful stop was rejected: {detail}")
    if payload.get("state") not in {"draining", "stop_requested"}:
        raise RuntimeError("PAPER control endpoint did not confirm a recognized stop state")
    return payload
