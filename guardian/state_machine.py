"""Explicit Guardian lifecycle transitions; unsafe transitions fail closed."""
from __future__ import annotations

from .models import GuardianState


_ALLOWED: dict[GuardianState, frozenset[GuardianState]] = {
    GuardianState.INITIALIZING: frozenset({GuardianState.OBSERVING, GuardianState.SAFE_HALT, GuardianState.STOPPED}),
    GuardianState.OBSERVING: frozenset({GuardianState.INCIDENT_OPEN, GuardianState.SAFE_HALT, GuardianState.STOPPED}),
    GuardianState.INCIDENT_OPEN: frozenset({GuardianState.WAITING_FOR_REVIEW, GuardianState.SAFE_HALT, GuardianState.STOPPED}),
    GuardianState.WAITING_FOR_REVIEW: frozenset({GuardianState.WAITING_FOR_CI, GuardianState.SAFE_HALT, GuardianState.STOPPED}),
    GuardianState.WAITING_FOR_CI: frozenset({GuardianState.READY_FOR_RECOVERY, GuardianState.INCIDENT_OPEN, GuardianState.SAFE_HALT, GuardianState.STOPPED}),
    GuardianState.READY_FOR_RECOVERY: frozenset({GuardianState.OBSERVING, GuardianState.SAFE_HALT, GuardianState.STOPPED}),
    GuardianState.SAFE_HALT: frozenset({GuardianState.STOPPED}),
    GuardianState.STOPPED: frozenset(),
}


class InvalidTransition(ValueError):
    """Raised when a lifecycle transition is not explicitly permitted."""


class GuardianStateMachine:
    def __init__(self, initial: GuardianState = GuardianState.INITIALIZING) -> None:
        self._state = GuardianState(initial)

    @property
    def state(self) -> GuardianState:
        return self._state

    def transition(self, target: GuardianState) -> GuardianState:
        target = GuardianState(target)
        if target not in _ALLOWED[self._state]:
            raise InvalidTransition(f"Transition {self._state.value} -> {target.value} is not allowed")
        self._state = target
        return self._state
