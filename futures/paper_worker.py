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
        self._ready_latch: set[str] = set()
        self._started_at = None
        self._stopped_at = None
        self._counts = {
            "observations_seen": 0, "signals_processed": 0, "paper_filled": 0,
            "blocked": 0, "already_processed": 0, "errors": 0,
            "position_checks": 0, "position_exit_fills": 0,
            "position_management_errors": 0, "entry_blocked_by_position_manager": 0,
            "ready_updates_deduplicated": 0,
        }
        self._last_result = None

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {"status": "RUNNING" if self._running else "STOPPED", "running": self._running,
                    "started_at": self._started_at, "stopped_at": self._stopped_at,
                    "counts": dict(self._counts), "ready_latch_symbols": sorted(self._ready_latch),
                    "last_result": dict(self._last_result) if self._last_result else None,
                    "execution_routed": False, "execution_mode": "LOCAL_PAPER_SIMULATOR_ONLY", "restart_behavior": "STOPPED",
                    "position_management": (self._position_manager.status() if callable(getattr(self._position_manager, "status", None)) else None)}

    def start(self, *, armed: bool, readiness: Mapping[str, Any], processor: Callable, started_at: str, position_manager: Callable | None = None) -> dict[str, Any]:
        if not callable(processor):
            raise ValueError("PAPER_PROCESSOR_NOT_AVAILABLE")
        if not callable(position_manager):
            raise ValueError("PAPER_POSITION_MANAGER_NOT_AVAILABLE")
        if not isinstance(readiness, Mapping):
            raise ValueError("FUTURES_PAPER_READINESS_INVALID")
        if armed is not True:
            raise ValueError("PAPER_OPERATOR_PERMISSION_REQUIRED")
        if readiness.get("status") != "READY_FOR_EXPLICIT_START":
            raise ValueError("FUTURES_PAPER_READINESS_NOT_READY")
        if readiness.get("enabled") is not True:
            raise ValueError("FUTURES_PAPER_DISABLED")
        ready_count = readiness.get("ready_contract_count")
        if (
            isinstance(ready_count, bool)
            or not isinstance(ready_count, int)
            or ready_count < 1
        ):
            raise ValueError("NO_PAPER_READY_CONTRACTS")
        if not isinstance(started_at, str) or not started_at.strip():
            raise ValueError("PAPER_START_TIMESTAMP_REQUIRED")
        with self._lock:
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
            symbol = str(observation.symbol or "").strip().upper()
            managed_status = None
            management_error = None
            try:
                managed = self._position_manager(observation)
                self._counts["position_checks"] += 1
                managed_status = (
                    managed.get("status")
                    if isinstance(managed, Mapping) else getattr(managed, "status", None)
                )
                if managed_status in {"EXIT_FILLED", "EXIT_PARTIAL_OR_PENDING"}:
                    filled = (
                        managed.get("filled_quantity", 0)
                        if isinstance(managed, Mapping)
                        else getattr(managed, "filled_quantity", 0)
                    )
                    if int(filled or 0) > 0:
                        self._counts["position_exit_fills"] += 1
            except Exception as exc:
                self._counts["position_management_errors"] += 1
                self._counts["entry_blocked_by_position_manager"] += 1
                management_error = type(exc).__name__

            # Position management runs for every observation. A non-ready
            # signal still carries fresh book updates needed to protect exits.
            if observation.status != "SHADOW_READY":
                self._ready_latch.discard(symbol)
                if management_error is not None:
                    self._last_result = {
                        "symbol": symbol, "status": "POSITION_MANAGEMENT_ERROR",
                        "reasons": [management_error],
                    }
                return None
            if symbol in self._ready_latch:
                self._counts["ready_updates_deduplicated"] += 1
                return None

            # One entry attempt is permitted per READY episode. A failed
            # position-management pass consumes this episode as well.
            self._ready_latch.add(symbol)
            if management_error is not None:
                self._last_result = {
                    "symbol": symbol, "status": "ENTRY_BLOCKED_POSITION_MANAGEMENT",
                    "reasons": [management_error],
                }
                return None
            if managed_status not in {"NO_OPEN_POSITION", "MANAGED"}:
                self._counts["entry_blocked_by_position_manager"] += 1
                self._last_result = {
                    "symbol": symbol, "status": "ENTRY_BLOCKED_POSITION_MANAGEMENT",
                    "reasons": [str(managed_status or "POSITION_MANAGER_STATUS_MISSING")],
                }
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
                elif status in {"BLOCKED", "SHADOW_ONLY", "RECOVERY_BLOCKED"}:
                    self._counts["blocked"] += 1
                self._last_result = {
                    "symbol": symbol, "status": status,
                    "reasons": [str(x) for x in (reasons or ())],
                }
                return result
            except Exception as exc:
                self._counts["errors"] += 1
                self._last_result = {
                    "symbol": symbol, "status": "ERROR",
                    "reasons": [type(exc).__name__],
                }
                return None
