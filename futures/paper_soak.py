"""Operational acceptance monitor for a continuous real-data Futures PAPER run.

The monitor observes the local Finam WebSocket consumer and PAPER ledger. It
never places orders, changes risk policy, or claims visibility into provider-side
sequence gaps that the upstream protocol does not expose.
"""
from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from math import floor, isfinite
from typing import Any


class FuturesPaperSoakError(ValueError):
    """Raised when a soak run cannot be started or controlled safely."""


class FuturesPaperSoakMonitor:
    TERMINAL = frozenset({"PASSED", "FAILED", "STOPPED"})

    def __init__(
        self,
        *,
        duration_sec: float = 7200,
        sample_interval_sec: float = 5,
        max_sample_gap_sec: float = 15,
        min_contracts: int = 1,
        max_queue_depth: int = 100,
    ) -> None:
        self.duration_sec = self._positive_number(duration_sec, "duration_sec")
        self.sample_interval_sec = self._positive_number(sample_interval_sec, "sample_interval_sec")
        self.max_sample_gap_sec = self._positive_number(max_sample_gap_sec, "max_sample_gap_sec")
        if self.max_sample_gap_sec < self.sample_interval_sec:
            raise FuturesPaperSoakError("max_sample_gap_sec cannot be below sample_interval_sec")
        if isinstance(min_contracts, bool) or not isinstance(min_contracts, int) or min_contracts < 1:
            raise FuturesPaperSoakError("min_contracts must be an integer >= 1")
        if isinstance(max_queue_depth, bool) or not isinstance(max_queue_depth, int) or max_queue_depth < 1:
            raise FuturesPaperSoakError("max_queue_depth must be a positive integer")
        self.min_contracts = min_contracts
        self.max_queue_depth = max_queue_depth
        self._reset()

    @staticmethod
    def _positive_number(value: Any, name: str) -> float:
        if isinstance(value, bool):
            raise FuturesPaperSoakError(f"{name} must be finite and positive")
        try:
            parsed = float(value)
        except (TypeError, ValueError, OverflowError):
            raise FuturesPaperSoakError(f"{name} must be finite and positive") from None
        if not isfinite(parsed) or parsed <= 0:
            raise FuturesPaperSoakError(f"{name} must be finite and positive")
        return parsed

    @staticmethod
    def _aware(value: datetime, name: str) -> datetime:
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise FuturesPaperSoakError(f"{name} must be timezone-aware")
        return value.astimezone(timezone.utc)

    def _reset(self) -> None:
        self._state: dict[str, Any] = {
            "status": "IDLE",
            "started_at": None,
            "finished_at": None,
            "duration_sec": self.duration_sec,
            "elapsed_sec": 0.0,
            "sample_interval_sec": self.sample_interval_sec,
            "max_sample_gap_sec": self.max_sample_gap_sec,
            "minimum_contracts": self.min_contracts,
            "symbols": [],
            "sample_count": 0,
            "minimum_required_samples": 0,
            "last_sample_at": None,
            "max_observed_sample_gap_sec": 0.0,
            "max_queue_depth": 0,
            "delivery": {},
            "paper_activity": {},
            "reasons": [],
            "upstream_sequence_gap_detection": "UNAVAILABLE_WITHOUT_PROVIDER_SEQUENCE",
        }
        self._started_monotonic: float | None = None
        self._last_sample_monotonic: float | None = None
        self._last_delivery_counters: dict[str, tuple[int, int]] = {}

    def start(
        self,
        *,
        symbols: Any,
        now: float,
        started_at: datetime,
    ) -> dict[str, Any]:
        if self._state["status"] == "RUNNING":
            raise FuturesPaperSoakError("PAPER_SOAK_ALREADY_RUNNING")
        if isinstance(now, bool):
            raise FuturesPaperSoakError("soak monotonic clock must be finite and non-negative")
        try:
            clock = float(now)
        except (TypeError, ValueError, OverflowError):
            raise FuturesPaperSoakError("soak monotonic clock must be finite and non-negative") from None
        if not isfinite(clock) or clock < 0:
            raise FuturesPaperSoakError("soak monotonic clock must be finite and non-negative")
        stamp = self._aware(started_at, "started_at")
        if not isinstance(symbols, (tuple, list, set, frozenset)):
            raise FuturesPaperSoakError("soak symbols must be a collection")
        normalized = [str(item).strip().upper() for item in symbols]
        if any(not item or item.count("@") != 1 or any(ch.isspace() for ch in item) for item in normalized):
            raise FuturesPaperSoakError("soak requires exact SYMBOL@MIC contract identities")
        if len(normalized) != len(set(normalized)):
            raise FuturesPaperSoakError("soak symbols must be unique")
        if len(normalized) < self.min_contracts:
            raise FuturesPaperSoakError("PAPER_SOAK_MINIMUM_CONTRACTS_NOT_MET")
        self._reset()
        self._started_monotonic = clock
        self._state.update({
            "status": "RUNNING",
            "started_at": stamp.isoformat(),
            "symbols": sorted(normalized),
            "minimum_required_samples": max(
                2, int(floor(self.duration_sec / self.sample_interval_sec * 0.8))
            ),
        })
        return self.status()

    def fail(self, reason: str, *, finished_at: datetime | None = None) -> dict[str, Any]:
        if self._state["status"] == "RUNNING":
            clean = str(reason or "").strip()
            self._state["status"] = "FAILED"
            self._state["reasons"] = [clean or "PAPER_SOAK_FAILED"]
            if finished_at is not None:
                self._state["finished_at"] = self._aware(finished_at, "finished_at").isoformat()
        return self.status()

    def stop(self, *, finished_at: datetime) -> dict[str, Any]:
        if self._state["status"] == "RUNNING":
            self._state["status"] = "STOPPED"
            self._state["reasons"] = ["PAPER_SOAK_STOPPED_BEFORE_COMPLETION"]
            self._state["finished_at"] = self._aware(finished_at, "finished_at").isoformat()
        return self.status()

    def invalidate_pass(
        self, reason: str, *, finished_at: datetime
    ) -> dict[str, Any]:
        """Revoke PASSED when asynchronous diagnostic persistence fails its final audit."""
        if self._state["status"] == "PASSED":
            clean = str(reason or "").strip() or "PAPER_SOAK_FINAL_AUDIT_FAILED"
            self._state["status"] = "FAILED"
            self._state["reasons"] = [clean]
            self._state["finished_at"] = self._aware(
                finished_at, "finished_at"
            ).isoformat()
        return self.status()

    @staticmethod
    def _counter(report: Mapping[str, Any], key: str, feed: str) -> int:
        value = report.get(key)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise FuturesPaperSoakError(f"SOAK_DELIVERY_COUNTER_INVALID:{feed}:{key}")
        return value

    def observe(
        self,
        *,
        market_status: Mapping[str, Any],
        paper_status: Mapping[str, Any],
        ledger_audit: Mapping[str, Any],
        contract_readiness: Mapping[str, Any],
        paper_activity: Mapping[str, Any],
        now: float,
        observed_at: datetime,
    ) -> dict[str, Any]:
        if self._state["status"] != "RUNNING":
            return self.status()
        stamp = self._aware(observed_at, "observed_at")
        if isinstance(now, bool):
            return self.fail("SOAK_MONOTONIC_CLOCK_INVALID", finished_at=stamp)
        try:
            clock = float(now)
        except (TypeError, ValueError, OverflowError):
            return self.fail("SOAK_MONOTONIC_CLOCK_INVALID", finished_at=stamp)
        if not isfinite(clock) or clock < 0 or self._started_monotonic is None or clock < self._started_monotonic:
            return self.fail("SOAK_MONOTONIC_CLOCK_INVALID", finished_at=stamp)

        elapsed = clock - self._started_monotonic
        self._state["elapsed_sec"] = round(elapsed, 3)
        if self._last_sample_monotonic is not None:
            gap = clock - self._last_sample_monotonic
            self._state["max_observed_sample_gap_sec"] = round(
                max(self._state["max_observed_sample_gap_sec"], gap), 3
            )
            if gap > self.max_sample_gap_sec:
                return self.fail("SOAK_SAMPLE_GAP_EXCEEDED", finished_at=stamp)

        if not isinstance(market_status, Mapping) or not isinstance(paper_status, Mapping) or not isinstance(ledger_audit, Mapping):
            return self.fail("SOAK_STATUS_INPUT_INVALID", finished_at=stamp)
        if market_status.get("status") != "RUNNING" or market_status.get("connected") is not True:
            return self.fail("SOAK_MARKET_FEED_DISCONNECTED", finished_at=stamp)
        if paper_status.get("worker_started") is not True or paper_status.get("execution_routed") is not False:
            return self.fail("SOAK_PAPER_WORKER_NOT_RUNNING_OR_ROUTED", finished_at=stamp)
        if ledger_audit.get("consistent") is not True:
            return self.fail("SOAK_PAPER_LEDGER_INCONSISTENT", finished_at=stamp)
        if (
            not isinstance(contract_readiness, Mapping)
            or contract_readiness.get("status") != "READY_FOR_EXPLICIT_START"
            or contract_readiness.get("market_data_ready") is not True
        ):
            return self.fail("SOAK_CONTRACT_READINESS_NOT_READY", finished_at=stamp)
        contract_rows = contract_readiness.get("contracts")
        if not isinstance(contract_rows, (list, tuple)):
            return self.fail("SOAK_CONTRACT_READINESS_ROWS_MISSING", finished_at=stamp)
        selected_rows = {
            str(row.get("symbol") or "").strip().upper(): row
            for row in contract_rows if isinstance(row, Mapping)
        }
        for symbol in self._state["symbols"]:
            row = selected_rows.get(symbol)
            if (
                not isinstance(row, Mapping)
                or row.get("ready") is not True
                or row.get("selected_for_paper") is not True
            ):
                return self.fail(f"SOAK_CONTRACT_NOT_READY:{symbol}", finished_at=stamp)
        try:
            queue_depth = self._counter(market_status, "queue_depth", "queue")
        except FuturesPaperSoakError as exc:
            return self.fail(str(exc), finished_at=stamp)
        self._state["max_queue_depth"] = max(self._state["max_queue_depth"], queue_depth)
        if queue_depth > self.max_queue_depth:
            return self.fail("SOAK_MARKET_QUEUE_BACKLOG", finished_at=stamp)

        health = market_status.get("symbol_health")
        if not isinstance(health, Mapping):
            return self.fail("SOAK_SYMBOL_HEALTH_UNAVAILABLE", finished_at=stamp)
        for symbol in self._state["symbols"]:
            row = health.get(symbol)
            if not isinstance(row, Mapping) or row.get("ready_for_paper") is not True:
                return self.fail(f"SOAK_SYMBOL_NOT_READY:{symbol}", finished_at=stamp)

        integrity = market_status.get("delivery_integrity")
        if not isinstance(integrity, Mapping) or integrity.get("status") != "CLEAN":
            return self.fail("SOAK_DELIVERY_INTEGRITY_NOT_CLEAN", finished_at=stamp)
        delivery_totals: dict[str, dict[str, int]] = {}
        for feed in ("order_book", "trades"):
            report = integrity.get(feed)
            if not isinstance(report, Mapping):
                return self.fail(f"SOAK_DELIVERY_REPORT_MISSING:{feed}", finished_at=stamp)
            try:
                counters = {
                    key: self._counter(report, key, feed)
                    for key in ("received", "enqueued", "processed", "not_enqueued",
                                "stale_dropped", "session_dropped", "processing_rejected",
                                "processing_errors", "queue_saturated", "pending", "loss_events")
                }
            except FuturesPaperSoakError as exc:
                return self.fail(str(exc), finished_at=stamp)
            previous = self._last_delivery_counters.get(feed)
            current = (counters["received"], counters["processed"])
            if previous is not None and (current[0] < previous[0] or current[1] < previous[1]):
                return self.fail(f"SOAK_DELIVERY_COUNTER_RESET:{feed}", finished_at=stamp)
            self._last_delivery_counters[feed] = current
            if counters["received"] <= 0 or counters["processed"] <= 0:
                return self.fail(f"SOAK_FEED_NO_EVENTS:{feed}", finished_at=stamp)
            if (
                any(counters[key] != 0 for key in (
                    "not_enqueued", "stale_dropped", "session_dropped",
                    "processing_rejected", "processing_errors", "queue_saturated",
                    "pending", "loss_events",
                ))
                or report.get("delivery_complete") is not True
            ):
                return self.fail(f"SOAK_DELIVERY_LOSS_OR_BACKLOG:{feed}", finished_at=stamp)
            delivery_totals[feed] = counters

        worker = paper_status.get("worker")
        worker_counts = worker.get("counts") if isinstance(worker, Mapping) else None
        if not isinstance(worker_counts, Mapping):
            return self.fail("SOAK_PAPER_WORKER_DIAGNOSTICS_MISSING", finished_at=stamp)
        for key in ("errors", "position_management_errors"):
            value = worker_counts.get(key, 0)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                return self.fail(f"SOAK_PAPER_WORKER_COUNTER_INVALID:{key}", finished_at=stamp)
            if value:
                return self.fail(f"SOAK_PAPER_WORKER_ERRORS:{key}", finished_at=stamp)

        self._last_sample_monotonic = clock
        self._state["sample_count"] += 1
        self._state["last_sample_at"] = stamp.isoformat()
        self._state["delivery"] = delivery_totals
        if isinstance(paper_activity, Mapping):
            self._state["paper_activity"] = dict(paper_activity)
        if elapsed >= self.duration_sec:
            if self._state["sample_count"] < self._state["minimum_required_samples"]:
                return self.fail("SOAK_SAMPLE_COUNT_INSUFFICIENT", finished_at=stamp)
            self._state["status"] = "PASSED"
            self._state["finished_at"] = stamp.isoformat()
        return self.status()

    def status(self) -> dict[str, Any]:
        return {
            **self._state,
            "symbols": list(self._state["symbols"]),
            "reasons": list(self._state["reasons"]),
            "delivery": {key: dict(value) for key, value in self._state["delivery"].items()},
            "paper_activity": dict(self._state["paper_activity"]),
        }
