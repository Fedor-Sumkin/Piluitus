"""Typed domain models shared by Guardian components."""
from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any


class GuardianState(StrEnum):
    INITIALIZING = "initializing"
    OBSERVING = "observing"
    INCIDENT_OPEN = "incident_open"
    WAITING_FOR_REVIEW = "waiting_for_review"
    WAITING_FOR_CI = "waiting_for_ci"
    READY_FOR_RECOVERY = "ready_for_recovery"
    STOPPED = "stopped"
    SAFE_HALT = "safe_halt"


class ProcessState(StrEnum):
    RUNNING = "running"
    STOPPED = "stopped"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class ProcessObservation:
    pid: int
    state: ProcessState
    observed_at: str
    detail: str | None = None


@dataclass(frozen=True, slots=True)
class GuardianEvent:
    event_type: str
    occurred_at: str
    payload: dict[str, Any]
    incident_id: str | None = None
