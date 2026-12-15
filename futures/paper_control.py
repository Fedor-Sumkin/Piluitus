"""Operator arming latch for futures PAPER. Arming is permission only; it never starts workers or routes orders."""
from __future__ import annotations
import threading
from typing import Any, Mapping

class FuturesPaperOperatorControl:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._armed = False
        self._changed_at: str | None = None

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {"armed": self._armed, "status": "ARMED_NOT_ROUTED" if self._armed else "DISARMED", "execution_started": False, "execution_routed": False, "changed_at": self._changed_at, "restart_behavior": "DISARMED"}

    def arm(self, readiness: Mapping[str, Any], *, changed_at: str) -> dict[str, Any]:
        if not isinstance(readiness, Mapping):
            raise ValueError("FUTURES_PAPER_READINESS_INVALID")
        if readiness.get("status") != "READY_FOR_EXPLICIT_START":
            raise ValueError("FUTURES_PAPER_READINESS_BLOCKED")
        if readiness.get("enabled") is not True:
            raise ValueError("FUTURES_PAPER_POLICY_DISABLED")
        ready_count = readiness.get("ready_contract_count")
        if type(ready_count) is not int or ready_count < 1:
            raise ValueError("NO_PAPER_READY_CONTRACTS")
        if not isinstance(changed_at, str) or not changed_at.strip():
            raise ValueError("PAPER_OPERATOR_TIMESTAMP_REQUIRED")
        with self._lock:
            self._armed = True
            self._changed_at = changed_at.strip()
            return self.status()

    def disarm(self, *, changed_at: str) -> dict[str, Any]:
        if not isinstance(changed_at, str) or not changed_at.strip():
            raise ValueError("PAPER_OPERATOR_TIMESTAMP_REQUIRED")
        with self._lock:
            self._armed = False
            self._changed_at = changed_at.strip()
            return self.status()
