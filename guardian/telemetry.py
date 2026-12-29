"""Read and validate the local telemetry snapshot emitted by Piluitus."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Mapping


DEFAULT_MAX_AGE_SECONDS = 30.0


class TelemetryError(ValueError):
    """Raised when a snapshot is malformed, unsupported, or stale."""


def read_snapshot(path: str | Path, *, max_age_seconds: float = DEFAULT_MAX_AGE_SECONDS) -> dict[str, Any]:
    target = Path(path).expanduser().resolve()
    try:
        raw = json.loads(target.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise TelemetryError(f"telemetry snapshot does not exist: {target}") from exc
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TelemetryError(f"telemetry snapshot cannot be read: {type(exc).__name__}") from exc

    if not isinstance(raw, dict):
        raise TelemetryError("telemetry root must be a JSON object")
    if raw.get("schema_version") != 1:
        raise TelemetryError(f"unsupported telemetry schema_version: {raw.get('schema_version')!r}")
    written_at = raw.get("written_at_utc")
    if not isinstance(written_at, str):
        raise TelemetryError("telemetry written_at_utc is missing")
    try:
        timestamp = datetime.fromisoformat(written_at.replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            raise ValueError("timezone missing")
        age = (datetime.now(timezone.utc) - timestamp.astimezone(timezone.utc)).total_seconds()
    except (TypeError, ValueError, OverflowError) as exc:
        raise TelemetryError("telemetry timestamp is invalid") from exc
    if age < -5.0:
        raise TelemetryError("telemetry timestamp is unexpectedly in the future")
    if age > max_age_seconds:
        raise TelemetryError(f"telemetry snapshot is stale ({age:.1f}s old)")
    process = raw.get("process")
    trading = raw.get("trading")
    if not isinstance(process, Mapping) or not isinstance(trading, Mapping):
        raise TelemetryError("telemetry process/trading sections are missing")
    if str(trading.get("mode", "")).upper() != "PAPER":
        raise TelemetryError("Guardian accepts telemetry only from PAPER mode")
    pid = process.get("pid")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        raise TelemetryError("telemetry process PID is invalid")
    return raw
