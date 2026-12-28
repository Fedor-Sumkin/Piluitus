"""Read-only, bounded Guardian telemetry projection for the Piluitus dashboard."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Mapping


MAX_SNAPSHOT_BYTES = 2 * 1024 * 1024
MAX_EVENT_BYTES = 256 * 1024
MAX_EVENTS = 100
MAX_SERVICE_STATUS_BYTES = 64 * 1024
MAX_SERVICE_STATUS_AGE_SECONDS = 30.0


def _read_service_status(snapshot_path: Path, current: datetime) -> dict[str, Any] | None:
    """Read only allow-listed incident fields; stale status is never presented as live."""
    target = snapshot_path.with_name("service_status.json")
    try:
        if target.stat().st_size > MAX_SERVICE_STATUS_BYTES:
            return {"state": "invalid", "message": "Статус обработки инцидента превышает лимит размера."}
        raw = json.loads(target.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError, json.JSONDecodeError, ValueError):
        return {"state": "invalid", "message": "Файл статуса обработки инцидента повреждён."}
    if not isinstance(raw, dict) or raw.get("schema_version") != 1:
        return {"state": "invalid", "message": "Неподдерживаемый формат статуса обработки инцидента."}
    try:
        stamp = datetime.fromisoformat(str(raw.get("updated_at_utc", "")).replace("Z", "+00:00"))
        if stamp.tzinfo is None:
            raise ValueError
        age = (current - stamp.astimezone(timezone.utc)).total_seconds()
    except (TypeError, ValueError, OverflowError):
        return {"state": "invalid", "message": "Некорректная временная метка статуса инцидента."}
    if age < -5:
        return {"state": "invalid", "message": "Временная метка статуса инцидента находится в будущем."}
    incident_raw = raw.get("incident")
    incident = None
    if isinstance(incident_raw, Mapping):
        incident = {
            "reason": str(incident_raw.get("reason") or "")[:160],
            "opened_at_utc": str(incident_raw.get("opened_at_utc") or "")[:64],
            "bundle_name": str(incident_raw.get("bundle_name") or "")[:255] or None,
            "upload_url": str(incident_raw.get("upload_url") or "")[:1000] or None,
        }
    control_raw = raw.get("control")
    control = {
        "state": str(control_raw.get("state") or "")[:80]
    } if isinstance(control_raw, Mapping) and control_raw.get("state") else None
    return {
        "state": "stale" if age > MAX_SERVICE_STATUS_AGE_SECONDS else "fresh",
        "updated_at_utc": stamp.astimezone(timezone.utc).isoformat(),
        "age_seconds": round(max(0.0, age), 1),
        "watchdog_state": str(raw.get("state") or "unknown")[:40],
        "reason": str(raw.get("reason") or "")[:160] or None,
        "incident": incident,
        "control": control,
    }


def read_guardian_dashboard(
    snapshot_path: str | Path,
    *,
    max_age_seconds: float = 15.0,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Return a safe dashboard view; never opens Guardian's database or controls trading."""
    target = Path(snapshot_path).expanduser().resolve()
    current = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    base: dict[str, Any] = {
        "state": "unavailable",
        "message": "Guardian ещё не опубликовал телеметрию.",
        "snapshot_age_seconds": None,
        "snapshot": None,
        "events": [],
        "service_status": _read_service_status(target, current),
    }
    try:
        if target.stat().st_size > MAX_SNAPSHOT_BYTES:
            raise ValueError("snapshot exceeds size limit")
        raw = json.loads(target.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return base
    except (OSError, UnicodeError, json.JSONDecodeError, ValueError):
        base["state"] = "invalid"
        base["message"] = "Файл телеметрии Guardian повреждён или превышает допустимый размер."
        return base

    if not isinstance(raw, dict):
        base["state"] = "invalid"
        base["message"] = "Некорректный формат телеметрии Guardian."
        return base
    if raw.get("schema_version") != 1:
        base["state"] = "unsupported"
        base["message"] = "Версия контракта телеметрии Guardian не поддерживается."
        return base
    trading = raw.get("trading")
    process = raw.get("process")
    stamp = raw.get("written_at_utc")
    if not isinstance(trading, Mapping) or str(trading.get("mode", "")).upper() != "PAPER":
        base["state"] = "rejected"
        base["message"] = "Панель принимает телеметрию только PAPER-режима."
        return base
    if not isinstance(process, Mapping) or isinstance(process.get("pid"), bool) or not isinstance(process.get("pid"), int) or process["pid"] <= 0:
        base["state"] = "invalid"
        base["message"] = "В телеметрии Guardian отсутствует корректный PID."
        return base
    try:
        parsed = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError
        age = (current - parsed.astimezone(timezone.utc)).total_seconds()
    except (TypeError, ValueError, OverflowError):
        base["state"] = "invalid"
        base["message"] = "Некорректная временная метка телеметрии Guardian."
        return base
    if age < -5:
        base["state"] = "invalid"
        base["message"] = "Временная метка телеметрии Guardian находится в будущем."
        return base
    if age > max_age_seconds:
        base["state"] = "stale"
        base["message"] = f"Телеметрия Guardian устарела ({age:.1f} с)."
        base["snapshot_age_seconds"] = round(age, 1)
        return base

    events: list[dict[str, Any]] = []
    event_path = target.with_name("events.jsonl")
    try:
        if event_path.is_file():
            with event_path.open("rb") as stream:
                stream.seek(max(0, event_path.stat().st_size - MAX_EVENT_BYTES))
                lines = stream.read(MAX_EVENT_BYTES).decode("utf-8", errors="replace").splitlines()
            for line in lines[-MAX_EVENTS:]:
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(event, dict) and isinstance(event.get("event_type"), str):
                    events.append(event)
    except OSError:
        events = []

    return {
        "state": "online",
        "message": "Получена актуальная телеметрия PAPER.",
        "snapshot_age_seconds": round(max(0.0, age), 1),
        "snapshot": raw,
        "events": list(reversed(events)),
        "service_status": base["service_status"],
    }
