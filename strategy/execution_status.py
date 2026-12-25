"""Canonical monotonic state machine for asynchronous execution outcomes."""
from __future__ import annotations

from typing import Any

EXECUTION_STATUSES = frozenset({
    "NOT_REQUESTED", "PENDING", "OPENED", "ACCEPTED", "BLOCKED", "FAILED",
})

_EXECUTION_TRANSITIONS = {
    "NOT_REQUESTED": frozenset({"PENDING", "OPENED", "ACCEPTED", "BLOCKED", "FAILED"}),
    "PENDING": frozenset({"OPENED", "ACCEPTED", "BLOCKED", "FAILED"}),
    # Broker acceptance is not a fill; it may later be confirmed or rejected.
    "ACCEPTED": frozenset({"OPENED", "FAILED"}),
    "OPENED": frozenset(),
    "BLOCKED": frozenset(),
    "FAILED": frozenset(),
}


def normalize_execution_status(value: Any) -> str | None:
    """Normalize a supported execution status without coercing non-strings."""
    if not isinstance(value, str):
        return None
    status = value.strip().upper()
    return status if status in EXECUTION_STATUSES else None


def is_execution_status_transition_allowed(current: Any, proposed: Any) -> bool:
    """Return whether a transition is valid; same-state delivery is idempotent."""
    current_status = normalize_execution_status(current)
    proposed_status = normalize_execution_status(proposed)
    if current_status is None or proposed_status is None:
        return False
    return current_status == proposed_status or proposed_status in _EXECUTION_TRANSITIONS[current_status]
