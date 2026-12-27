"""Read-only process observation. No signal, terminate, or restart operations exist here."""
from __future__ import annotations

from datetime import datetime, timezone
import os

from .models import ProcessObservation, ProcessState


def observe_process(pid: int) -> ProcessObservation:
    """Check whether a PID exists without modifying or taking ownership of it."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        raise ValueError("pid must be a positive integer")
    observed_at = datetime.now(timezone.utc).isoformat()
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return ProcessObservation(pid, ProcessState.STOPPED, observed_at, "process does not exist")
    except PermissionError:
        return ProcessObservation(pid, ProcessState.UNKNOWN, observed_at, "permission denied")
    except OSError as exc:
        # Platform-specific access errors must not be misclassified as process death.
        return ProcessObservation(pid, ProcessState.UNKNOWN, observed_at, f"{type(exc).__name__}: {exc}")
    return ProcessObservation(pid, ProcessState.RUNNING, observed_at)
