"""Read-only Guardian watchdog for PAPER heartbeat and process liveness."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from .process import observe_process
from .state_store import GuardianStateStore
from .telemetry import DEFAULT_MAX_AGE_SECONDS, TelemetryError, read_snapshot


def run_watch_cycle(
    telemetry_path: str | Path,
    store: GuardianStateStore,
    *,
    max_age_seconds: float = DEFAULT_MAX_AGE_SECONDS,
) -> dict[str, Any]:
    """Observe one cycle and persist state; never signals or controls Piluitus."""
    try:
        snapshot = read_snapshot(telemetry_path, max_age_seconds=max_age_seconds)
    except TelemetryError as exc:
        status = {
            "state": "safe_halt",
            "reason": "telemetry_unavailable",
            "detail": str(exc),
            "pid": None,
        }
    else:
        pid = snapshot["process"]["pid"]
        observation = observe_process(pid)
        if observation.state.value != "running":
            status = {
                "state": "safe_halt",
                "reason": "process_not_running",
                "detail": observation.detail or observation.state.value,
                "pid": pid,
            }
        else:
            status = {
                "state": "observing",
                "reason": None,
                "detail": "fresh PAPER heartbeat and process are present",
                "pid": pid,
            }

    previous = store.get_value("watchdog.status")
    if previous != status:
        event_type = "watchdog.healthy" if status["state"] == "observing" else "watchdog.incident"
        store.append_event(event_type, status)
        store.set_value("watchdog.status", status)
    return status
