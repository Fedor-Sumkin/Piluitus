"""Event-driven isolated Futures PAPER worker lifecycle."""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from math import isfinite
import threading
import time
from typing import Any, Callable, Mapping

from futures.research import FuturesResearchObservation


class FuturesPaperWorker:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._running = False
        self._entries_enabled = False
        self._processor = None
        self._position_manager = None
        self._ready_latch: set[str] = set()
        self._pending_entries: dict[str, dict[str, Any]] = {}
        self._execution_latency_ms_by_symbol: dict[str, Decimal] = {}
        self._started_at = None
        self._stopped_at = None
        self._counts = {
            "observations_seen": 0, "signals_processed": 0, "paper_filled": 0,
            "blocked": 0, "already_processed": 0, "errors": 0,
            "position_checks": 0, "position_exit_fills": 0,
            "position_management_errors": 0, "entry_blocked_by_position_manager": 0,
            "ready_updates_deduplicated": 0, "latency_pending": 0,
            "latency_executed": 0, "latency_cancelled": 0, "latency_expired": 0,
        }
        self._last_result = None

    @staticmethod
    def _clock(value: Any) -> float | None:
        if isinstance(value, bool):
            return None
        try:
            parsed = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return parsed if isfinite(parsed) and parsed > 0 else None

    @staticmethod
    def _scenario_signature(observation: FuturesResearchObservation) -> tuple[str, str] | None:
        scenario = observation.scenario
        if scenario is None:
            return None
        return (
            str(getattr(scenario, "setup", "") or "").strip().upper(),
            str(getattr(scenario, "direction", "") or "").strip().upper(),
        )

    @staticmethod
    def _latency_map(raw: Mapping[str, Any] | None) -> dict[str, Decimal]:
        if raw is None:
            return {}
        if not isinstance(raw, Mapping):
            raise ValueError("PAPER_EXECUTION_LATENCY_PROFILE_INVALID")
        result: dict[str, Decimal] = {}
        for raw_symbol, raw_value in raw.items():
            symbol = str(raw_symbol or "").strip().upper()
            if (
                not isinstance(raw_symbol, str)
                or symbol.count("@") != 1
                or any(ch.isspace() for ch in symbol)
                or isinstance(raw_value, bool)
            ):
                raise ValueError("PAPER_EXECUTION_LATENCY_PROFILE_INVALID")
            try:
                value = Decimal(str(raw_value))
            except (InvalidOperation, TypeError, ValueError):
                raise ValueError("PAPER_EXECUTION_LATENCY_PROFILE_INVALID") from None
            if not value.is_finite() or value < 0:
                raise ValueError("PAPER_EXECUTION_LATENCY_PROFILE_INVALID")
            result[symbol] = value
        return result

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "status": "RUNNING" if self._running else "STOPPED",
                "running": self._running,
                "entries_enabled": bool(self._running and self._entries_enabled),
                "entries_paused": bool(self._running and not self._entries_enabled),
                "position_management_active": bool(self._running and self._position_manager is not None),
                "started_at": self._started_at,
                "stopped_at": self._stopped_at,
                "counts": dict(self._counts),
                "ready_latch_symbols": sorted(self._ready_latch),
                "pending_entry_symbols": sorted(self._pending_entries),
                "pending_entries": [
                    {
                        "symbol": symbol,
                        "requested_latency_ms": str(entry["requested_latency_ms"]),
                        "deadline_monotonic": entry["deadline_monotonic"],
                    }
                    for symbol, entry in sorted(self._pending_entries.items())
                ],
                "last_result": dict(self._last_result) if self._last_result else None,
                "execution_routed": False,
                "execution_mode": "LOCAL_PAPER_SIMULATOR_ONLY",
                "restart_behavior": "STOPPED",
                "position_management": (
                    self._position_manager.status()
                    if callable(getattr(self._position_manager, "status", None))
                    else None
                ),
            }

    def start(
        self,
        *,
        armed: bool,
        readiness: Mapping[str, Any],
        processor: Callable,
        started_at: str,
        position_manager: Callable | None = None,
        execution_latency_ms_by_symbol: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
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
        latency_map = self._latency_map(execution_latency_ms_by_symbol)
        with self._lock:
            if self._running:
                return self.status()
            self._processor = processor
            self._position_manager = position_manager
            self._entries_enabled = True
            self._execution_latency_ms_by_symbol = latency_map
            self._pending_entries.clear()
            self._ready_latch.clear()
            self._running = True
            self._started_at = started_at
            self._stopped_at = None
            return self.status()

    def pause_entries(self) -> dict[str, Any]:
        """Disable new entries while continuing to manage every open position."""
        with self._lock:
            if not self._running:
                raise ValueError("PAPER_WORKER_NOT_RUNNING")
            self._entries_enabled = False
            cancelled = len(self._pending_entries)
            self._pending_entries.clear()
            self._ready_latch.clear()
            self._counts["latency_cancelled"] += cancelled
            self._last_result = {
                "status": "ENTRIES_PAUSED",
                "reasons": ["OPERATOR_PAUSED_NEW_ENTRIES"],
            }
            return self.status()

    def resume_entries(self) -> dict[str, Any]:
        """Allow new entries after the runtime has re-checked all safety gates."""
        with self._lock:
            if not self._running or self._processor is None or self._position_manager is None:
                raise ValueError("PAPER_WORKER_NOT_RUNNING")
            self._entries_enabled = True
            self._ready_latch.clear()
            self._pending_entries.clear()
            self._last_result = {
                "status": "ENTRIES_RESUMED",
                "reasons": [],
            }
            return self.status()

    def stop(self, *, stopped_at: str) -> dict[str, Any]:
        with self._lock:
            self._running = False
            self._entries_enabled = False
            self._processor = None
            self._position_manager = None
            self._pending_entries.clear()
            self._execution_latency_ms_by_symbol.clear()
            self._ready_latch.clear()
            self._stopped_at = stopped_at
            return self.status()

    def _run_processor(self, observation: FuturesResearchObservation) -> Any | None:
        symbol = str(observation.symbol or "").strip().upper()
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
                "symbol": symbol,
                "status": status,
                "reasons": [str(x) for x in (reasons or ())],
                "requested_latency_ms": (
                    str(observation.requested_execution_latency_ms)
                    if observation.requested_execution_latency_ms is not None else None
                ),
                "actual_latency_ms": (
                    str(observation.execution_latency_ms)
                    if observation.execution_latency_ms is not None else None
                ),
            }
            return result
        except Exception as exc:
            self._counts["errors"] += 1
            self._last_result = {
                "symbol": symbol, "status": "ERROR",
                "reasons": [type(exc).__name__],
            }
            return None

    def process_observation(self, observation: FuturesResearchObservation) -> Any | None:
        if not isinstance(observation, FuturesResearchObservation):
            raise TypeError("observation must be FuturesResearchObservation")
        with self._lock:
            if not self._running or self._processor is None:
                return None
            self._counts["observations_seen"] += 1
            symbol = str(observation.symbol or "").strip().upper()
            current_received = self._clock(observation.received_monotonic)
            if current_received is None:
                current_received = time.monotonic()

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

            pending = self._pending_entries.get(symbol)
            if (
                management_error is not None
                or managed_status not in {"NO_OPEN_POSITION", "MANAGED"}
            ):
                if management_error is None:
                    self._counts["entry_blocked_by_position_manager"] += 1
                if pending is not None:
                    self._pending_entries.pop(symbol, None)
                    self._counts["latency_cancelled"] += 1
                if observation.status != "SHADOW_READY":
                    self._ready_latch.discard(symbol)
                else:
                    self._ready_latch.add(symbol)
                self._last_result = {
                    "symbol": symbol,
                    "status": "ENTRY_BLOCKED_POSITION_MANAGEMENT",
                    "reasons": [
                        management_error
                        or str(managed_status or "POSITION_MANAGER_STATUS_MISSING")
                    ],
                }
                return None

            if not self._entries_enabled:
                if observation.status != "SHADOW_READY":
                    self._ready_latch.discard(symbol)
                self._last_result = {
                    "symbol": symbol,
                    "status": "ENTRIES_PAUSED",
                    "reasons": ["OPERATOR_PAUSED_NEW_ENTRIES"],
                }
                return None

            if observation.status != "SHADOW_READY":
                if pending is not None:
                    self._pending_entries.pop(symbol, None)
                    self._counts["latency_cancelled"] += 1
                    self._last_result = {
                        "symbol": symbol,
                        "status": "ENTRY_CANCELLED_AFTER_LATENCY_WAIT",
                        "reasons": ["RESEARCH_SIGNAL_NO_LONGER_READY"],
                    }
                self._ready_latch.discard(symbol)
                return None

            if (
                pending is not None
                and self._scenario_signature(observation) != pending["scenario_signature"]
            ):
                # A still-READY but materially changed setup is a new signal episode.
                # Cancel the old latency window, then let this observation stage a
                # fresh pending entry instead of leaving the symbol latched forever.
                self._pending_entries.pop(symbol, None)
                self._counts["latency_cancelled"] += 1
                self._ready_latch.discard(symbol)
                self._last_result = {
                    "symbol": symbol, "status": "ENTRY_CANCELLED_AFTER_LATENCY_WAIT",
                    "reasons": ["RESEARCH_SCENARIO_CHANGED_DURING_LATENCY_WAIT"],
                }
                pending = None

            if pending is not None:
                elapsed = current_received - pending["created_monotonic"]
                if not isfinite(elapsed) or elapsed < 0:
                    self._pending_entries.pop(symbol, None)
                    self._counts["latency_cancelled"] += 1
                    self._last_result = {
                        "symbol": symbol, "status": "ENTRY_LATENCY_CLOCK_INVALID",
                        "reasons": ["MONOTONIC_CLOCK_MOVED_BACKWARDS"],
                    }
                    return None
                if elapsed > pending["timeout_sec"]:
                    self._pending_entries.pop(symbol, None)
                    self._counts["latency_expired"] += 1
                    self._last_result = {
                        "symbol": symbol, "status": "ENTRY_LATENCY_EXPIRED",
                        "reasons": ["POST_LATENCY_BOOK_NOT_RECEIVED_IN_TIME"],
                    }
                    return None

                book_received = self._clock(observation.book_received_monotonic)
                if (
                    book_received is None
                    or book_received < pending["deadline_monotonic"]
                    or book_received > current_received
                ):
                    return None

                actual_latency_ms = Decimal(str(
                    max(0.0, book_received - pending["created_monotonic"]) * 1000.0
                ))
                self._pending_entries.pop(symbol, None)
                enriched = replace(
                    observation,
                    signal_time=pending["signal_time"],
                    execution_latency_ms=actual_latency_ms,
                    requested_execution_latency_ms=pending["requested_latency_ms"],
                )
                self._counts["latency_executed"] += 1
                return self._run_processor(enriched)

            if symbol in self._ready_latch:
                self._counts["ready_updates_deduplicated"] += 1
                return None

            self._ready_latch.add(symbol)
            requested_latency_ms = self._execution_latency_ms_by_symbol.get(
                symbol, Decimal("0")
            )
            signal_time = datetime.now(timezone.utc)
            if requested_latency_ms > 0:
                received = self._clock(observation.received_monotonic)
                book_received = self._clock(observation.book_received_monotonic)
                decision_monotonic = time.monotonic()
                if (
                    received is None or book_received is None
                    or book_received > received or received > decision_monotonic
                ):
                    self._counts["blocked"] += 1
                    self._last_result = {
                        "symbol": symbol, "status": "ENTRY_LATENCY_CLOCK_INVALID",
                        "reasons": ["SIGNAL_OR_BOOK_RECEIVE_TIMESTAMP_INVALID"],
                    }
                    return None
                timeout_sec = max(1.5, float(requested_latency_ms) * 0.003)
                self._pending_entries[symbol] = {
                    "created_monotonic": decision_monotonic,
                    "deadline_monotonic": decision_monotonic + float(requested_latency_ms) / 1000.0,
                    "timeout_sec": timeout_sec,
                    "requested_latency_ms": requested_latency_ms,
                    "signal_time": signal_time,
                    "scenario_signature": self._scenario_signature(observation),
                }
                self._counts["latency_pending"] += 1
                self._last_result = {
                    "symbol": symbol, "status": "ENTRY_PENDING_LATENCY",
                    "reasons": ["WAITING_FOR_POST_LATENCY_BOOK"],
                    "requested_latency_ms": str(requested_latency_ms),
                }
                return {
                    "status": "ENTRY_PENDING_LATENCY",
                    "reasons": ["WAITING_FOR_POST_LATENCY_BOOK"],
                }

            enriched = replace(
                observation,
                signal_time=signal_time,
                execution_latency_ms=Decimal("0"),
                requested_execution_latency_ms=Decimal("0"),
            )
            return self._run_processor(enriched)
