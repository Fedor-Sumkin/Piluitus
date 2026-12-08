"""Event-driven isolated Futures PAPER worker lifecycle."""
from __future__ import annotations
import threading
from typing import Any, Callable, Mapping
from futures.research import FuturesResearchObservation

class FuturesPaperWorker:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._running = False
        self._processor = None
        self._position_manager = None
        self._started_at = None
        self._stopped_at = None
        self._counts = {"observations_seen": 0, "signals_processed": 0, "paper_filled": 0, "blocked": 0, "already_processed": 0, "errors": 0, "position_checks": 0, "position_exit_fills": 0, "position_management_errors": 0}
        self._last_result = None

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {"status": "RUNNING" if self._running else "STOPPED", "running": self._running,
                    "started_at": self._started_at, "stopped_at": self._stopped_at,
                    "counts": dict(self._counts), "last_result": dict(self._last_result) if self._last_result else None,
                    "execution_routed": False, "execution_mode": "LOCAL_PAPER_SIMULATOR_ONLY", "restart_behavior": "STOPPED",
                    "position_management": (self._position_manager.status() if callable(getattr(self._position_manager, "status", None)) else None)}

    def start(self, *, armed: bool, readiness: Mapping[str, Any], processor: Callable, started_at: str, position_manager: Callable | None = None) -> dict[str, Any]:
        if not callable(processor):
            raise ValueError("PAPER_PROCESSOR_NOT_AVAILABLE")
        with self._lock:
            if not armed:
                raise ValueError("PAPER_OPERATOR_PERMISSION_REQUIRED")
            if readiness.get("status") != "READY_FOR_EXPLICIT_START":
                raise ValueError("FUTURES_PAPER_READINESS_BLOCKED")
            if readiness.get("enabled") is not True or int(readiness.get("ready_contract_count", 0)) < 1:
                raise ValueError("NO_PAPER_READY_CONTRACTS")
            if self._running:
                return self.status()
            self._processor = processor
            self._position_manager = position_manager
            self._running = True
            self._started_at = started_at
            self._stopped_at = None
            return self.status()

    def stop(self, *, stopped_at: str) -> dict[str, Any]:
        with self._lock:
            self._running = False
            self._processor = None
            self._position_manager = None
            self._stopped_at = stopped_at
            return self.status()

    def process_observation(self, observation: FuturesResearchObservation) -> Any | None:
        if not isinstance(observation, FuturesResearchObservation):
            raise TypeError("observation must be FuturesResearchObservation")
        with self._lock:
            if not self._running or self._processor is None:
                return None
            self._counts["observations_seen"] += 1
            if self._position_manager is not None:
                try:
                    managed = self._position_manager(observation)
                    self._counts["position_checks"] += 1
                    if isinstance(managed, Mapping) and managed.get("status") in {"EXIT_FILLED", "EXIT_PARTIAL_OR_PENDING"} and int(managed.get("filled_quantity", 0)) > 0:
                        self._counts["position_exit_fills"] += 1
                except Exception:
                    self._counts["position_management_errors"] += 1
            if observation.status != "SHADOW_READY":
                return None
            self._counts["signals_processed"] += 1
            try:
                result = self._processor(observation)
                status = getattr(result, "status", None)
                reasons = getattr(result, "reasons", ())
                if isinstance(result, Mapping):
                    status = result.get("status", status)
                    reasons = result.get("reasons", reasons)
                status = str(status or "UNKNOWN")
                if status == "PAPER_FILLED":
                    self._counts["paper_filled"] += 1
                elif status == "ALREADY_PROCESSED":
                    self._counts["already_processed"] += 1
                elif status in {"BLOCKED", "SHADOW_ONLY"}:
                    self._counts["blocked"] += 1
                self._last_result = {"symbol": observation.symbol, "status": status, "reasons": [str(x) for x in (reasons or ())]}
                return result
            except Exception as exc:
                self._counts["errors"] += 1
                self._last_result = {"symbol": observation.symbol, "status": "ERROR", "reasons": [type(exc).__name__]}
                return None
