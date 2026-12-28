""""Bounded Guardian incident orchestration for a user-started PAPER run."""
from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
from typing import Any

from .config import GuardianConfig
from .control import request_graceful_paper_stop
from .incidents import build_incident_bundle, upload_incident_bundle
from .state_store import GuardianStateStore
from .telemetry import TelemetryError, read_snapshot
from .watchdog import run_watch_cycle


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_stamp(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else None


def _incident_key(snapshot: dict[str, Any] | None, reason: str) -> str:
    process = (snapshot or {}).get("process", {})
    identity = process.get("run_id") or process.get("pid") or "unknown-run"
    return f"{identity}:{reason}"


def run_service_cycle(
    telemetry_path: str | Path,
    store: GuardianStateStore,
    config: GuardianConfig,
    *,
    config_root: str | Path,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Observe, package and optionally hand off/stop; every control is separately gated."""
    current = (now or _utc_now()).astimezone(timezone.utc)
    status = run_watch_cycle(telemetry_path, store)
    snapshot: dict[str, Any] | None = None
    fresh = False
    try:
        snapshot = read_snapshot(telemetry_path)
        fresh = True
    except TelemetryError:
        pass

    reason: str | None = None
    if status.get("state") == "safe_halt":
        reason = str(status.get("reason") or "watchdog_safe_halt")
    elif fresh and snapshot is not None:
        market = snapshot.get("market", {})
        if isinstance(market, dict) and (market.get("feed_connected") is False or market.get("stream_running") is False):
            first_seen = store.get_value("watchdog.market_unhealthy_since")
            first_stamp = _parse_stamp(first_seen)
            if first_stamp is None:
                store.set_value("watchdog.market_unhealthy_since", current.isoformat())
            elif (current - first_stamp).total_seconds() >= config.automation.market_disconnect_grace_seconds:
                reason = "market_stream_disconnected"
        else:
            store.set_value("watchdog.market_unhealthy_since", None)

    if reason is None:
        active = store.get_value("watchdog.active_incident")
        if active is not None:
            store.set_value("watchdog.active_incident", None)
        return {**status, "incident": None, "control": None}

    key = _incident_key(snapshot, reason)
    active = store.get_value("watchdog.active_incident")
    if not isinstance(active, dict) or active.get("key") != key:
        active = {
            "key": key,
            "reason": reason,
            "opened_at_utc": current.isoformat(),
            "bundle_path": None,
            "upload_url": None,
            "control_state": None,
        }
        store.set_value("watchdog.active_incident", active)
        store.append_event("incident.opened", {"reason": reason, "key": key})

    root = Path(config_root).expanduser().resolve()
    if config.automation.incident_bundles_enabled and not active.get("bundle_path"):
        snapshot_file = Path(telemetry_path).expanduser().resolve()
        if snapshot_file.is_file():
            try:
                bundle = build_incident_bundle(
                    snapshot_path=snapshot_file,
                    reason=reason,
                    output_dir=root / "guardian_data" / "incidents",
                    project_root=root,
                )
                active["bundle_path"] = str(bundle)
                store.append_event("incident.bundle_created", {"reason": reason, "path": str(bundle)}, key)
            except (OSError, ValueError, RuntimeError) as exc:
                store.append_event("incident.bundle_failed", {"reason": reason, "error": type(exc).__name__}, key)

    if (
        config.automation.upload_incidents_enabled
        and active.get("bundle_path")
        and not active.get("upload_url")
    ):
        try:
            upload_url = upload_incident_bundle(active["bundle_path"])
            active["upload_url"] = upload_url
            store.append_event("incident.uploaded", {"url": upload_url}, key)
        except (OSError, ValueError, RuntimeError) as exc:
            store.append_event("incident.upload_failed", {"error": type(exc).__name__}, key)

    control: dict[str, Any] | None = None
    if (
        config.safety.process_control_enabled
        and status.get("state") == "observing"
        and fresh
        and snapshot is not None
    ):
        try:
            token = os.environ.get("PILUITUS_GUARDIAN_CONTROL_TOKEN", "").strip()
            if not token:
                raise ValueError("PILUITUS_GUARDIAN_CONTROL_TOKEN is not configured")
            control = request_graceful_paper_stop(snapshot, base_url=config.control_url, token=token)
            active["control_state"] = control.get("state")
            store.append_event("incident.paper_control", {"state": control.get("state")}, key)
        except (OSError, ValueError, RuntimeError) as exc:
            active["control_state"] = "rejected_or_unavailable"
            store.append_event("incident.paper_control_failed", {"error": type(exc).__name__}, key)

    store.set_value("watchdog.active_incident", active)
    response_control = control
    if response_control is None and config.safety.process_control_enabled:
        response_control = {"state": active.get("control_state")}
    return {
        **status,
        "state": "incident_open",
        "reason": reason,
        "incident": {
            "reason": reason,
            "bundle_path": active.get("bundle_path"),
            "upload_url": active.get("upload_url"),
        },
        "control": response_control,
    }
"