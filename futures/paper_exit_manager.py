"""Deterministic local Futures PAPER position exits.

All exits are simulated against fresh normalized order-book depth and committed
to the isolated SQLite PAPER ledger. This module has no broker/router access.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_CEILING, ROUND_FLOOR
from math import isfinite
from pathlib import Path
from typing import Any, Mapping

from futures.adaptive_exit import FuturesAdaptiveExitPolicy, evaluate_adaptive_exit
from futures.contracts import FuturesContractSpec
from futures.order_flow import OrderBookState
from futures.paper_execution import simulate_futures_market_order
from futures.paper_policy import FuturesPaperRiskConfig
from futures.paper_service import FuturesPaperExecutionService
from futures.portfolio_state import FuturesPaperStateStore
from futures.research import FuturesResearchShadow
from futures.session_calendar import FuturesSessionCalendar


class FuturesPaperExitError(ValueError):
    """Raised for invalid exit policy or persisted exit state."""


def _decimal(value: Any, name: str, *, positive: bool = False) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise FuturesPaperExitError(f"{name} must be numeric") from None
    if not result.is_finite() or (result <= 0 if positive else result < 0):
        raise FuturesPaperExitError(f"{name} is outside its permitted range")
    return result


def _positive_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise FuturesPaperExitError(f"{name} must be a positive integer")
    return value


def _round_price_to_tick(
    spec: FuturesContractSpec, price: Decimal, rounding: str,
) -> Decimal | None:
    """Round to a verified tick, rechecking when rounding crosses a tick band."""
    candidate = Decimal(str(price))
    for _ in range(8):
        tick = spec.price_tick_for(candidate)
        if tick is None:
            return None
        rounded = (candidate / tick).to_integral_value(rounding=rounding) * tick
        rounded_tick = spec.price_tick_for(rounded)
        if rounded_tick is None:
            return None
        if rounded % rounded_tick == 0:
            return rounded
        candidate = rounded
    return None


@dataclass(frozen=True, slots=True)
class FuturesPaperExitProfile:
    symbol: str
    stop_distance_ticks: int
    take_profit_r: Decimal
    breakeven_arm_r: Decimal
    breakeven_buffer_ticks: int
    trailing_arm_r: Decimal
    trailing_distance_r: Decimal
    partial_profit_arm_r: Decimal
    partial_profit_fraction: Decimal
    retry_interval_sec: Decimal
    source: str
    verified: bool
    provisional: bool
    adaptive_policy: FuturesAdaptiveExitPolicy

    @classmethod
    def from_mapping(
        cls, symbol: str, raw: Mapping[str, Any], *, allow_provisional: bool = False,
    ) -> "FuturesPaperExitProfile":
        if not isinstance(raw, Mapping):
            raise FuturesPaperExitError(f"{symbol}: exit profile must be an object")
        source = str(raw.get("source") or "").strip()
        source_valid = bool(source) and source.lower() not in {"unknown", "unconfirmed"}
        verified = raw.get("verified") is True and raw.get("provisional") is not True
        provisional = (
            allow_provisional
            and raw.get("verified") is False
            and raw.get("provisional") is True
        )
        if not source_valid or not (verified or provisional):
            raise FuturesPaperExitError(f"{symbol}: exit profile is neither verified nor explicitly provisional")
        stop_ticks = _positive_int(raw.get("stop_distance_ticks"), "stop_distance_ticks")
        buffer_ticks = raw.get("breakeven_buffer_ticks")
        if isinstance(buffer_ticks, bool) or not isinstance(buffer_ticks, int) or buffer_ticks < 0:
            raise FuturesPaperExitError("breakeven_buffer_ticks must be a non-negative integer")
        fraction = _decimal(raw.get("partial_profit_fraction"), "partial_profit_fraction")
        if fraction >= 1:
            raise FuturesPaperExitError("partial_profit_fraction must be below 1")
        return cls(
            symbol=str(symbol).strip().upper(),
            stop_distance_ticks=stop_ticks,
            take_profit_r=_decimal(raw.get("take_profit_r"), "take_profit_r", positive=True),
            breakeven_arm_r=_decimal(raw.get("breakeven_arm_r"), "breakeven_arm_r", positive=True),
            breakeven_buffer_ticks=buffer_ticks,
            trailing_arm_r=_decimal(raw.get("trailing_arm_r"), "trailing_arm_r", positive=True),
            trailing_distance_r=_decimal(raw.get("trailing_distance_r"), "trailing_distance_r", positive=True),
            partial_profit_arm_r=_decimal(raw.get("partial_profit_arm_r"), "partial_profit_arm_r", positive=True),
            partial_profit_fraction=fraction,
            retry_interval_sec=_decimal(raw.get("retry_interval_sec"), "retry_interval_sec", positive=True),
            source=source,
            verified=verified,
            provisional=provisional,
            adaptive_policy=FuturesAdaptiveExitPolicy.from_mapping(raw.get("adaptive")),
        )


class FuturesPaperExitStateStore:
    """Small durable sidecar table for per-position stop/trailing state."""

    def __init__(self, database_path: str | Path) -> None:
        self.path = str(database_path)
        self._lock = threading.RLock()
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS futures_paper_exit_state (
                    symbol TEXT PRIMARY KEY,
                    payload_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    state_version INTEGER NOT NULL DEFAULT 1 CHECK(state_version > 0)
                );
                CREATE TABLE IF NOT EXISTS futures_paper_exit_outcomes (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)
            columns = {row["name"] for row in db.execute("PRAGMA table_info(futures_paper_exit_state)")}
            if "state_version" not in columns:
                db.execute("ALTER TABLE futures_paper_exit_state ADD COLUMN state_version INTEGER NOT NULL DEFAULT 1")

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA busy_timeout=10000")
        return db

    def get(self, symbol: str) -> dict[str, Any] | None:
        with self._lock, self._connect() as db:
            row = db.execute(
                "SELECT payload_json, state_version FROM futures_paper_exit_state WHERE symbol=?",
                (str(symbol).strip().upper(),),
            ).fetchone()
        if row is None:
            return None
        try:
            value = json.loads(row["payload_json"])
        except (TypeError, ValueError):
            raise FuturesPaperExitError("persisted exit state is malformed") from None
        if not isinstance(value, dict):
            raise FuturesPaperExitError("persisted exit state is malformed")
        value["_store_version"] = int(row["state_version"])
        return value

    def save(self, symbol: str, state: Mapping[str, Any]) -> None:
        key = str(symbol or "").strip().upper()
        if not key or not isinstance(state, Mapping):
            raise FuturesPaperExitError("symbol and exit state are required")
        expected_version = state.get("_store_version")
        if expected_version is not None and (
            isinstance(expected_version, bool) or not isinstance(expected_version, int) or expected_version <= 0
        ):
            raise FuturesPaperExitError("EXIT_STATE_VERSION_INVALID")
        payload_state = dict(state)
        payload_state.pop("_store_version", None)
        payload = json.dumps(payload_state, sort_keys=True, separators=(",", ":"), allow_nan=False)
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT state_version FROM futures_paper_exit_state WHERE symbol=?", (key,)
            ).fetchone()
            if row is None:
                if expected_version is not None:
                    raise FuturesPaperExitError("EXIT_STATE_CONCURRENT_UPDATE")
                next_version = 1
                db.execute(
                    "INSERT INTO futures_paper_exit_state(symbol,payload_json,updated_at,state_version) VALUES(?,?,?,?)",
                    (key, payload, now, next_version),
                )
            else:
                current_version = int(row["state_version"])
                if expected_version != current_version:
                    raise FuturesPaperExitError("EXIT_STATE_CONCURRENT_UPDATE")
                next_version = current_version + 1
                updated = db.execute(
                    "UPDATE futures_paper_exit_state SET payload_json=?, updated_at=?, state_version=? "
                    "WHERE symbol=? AND state_version=?",
                    (payload, now, next_version, key, current_version),
                )
                if updated.rowcount != 1:
                    raise FuturesPaperExitError("EXIT_STATE_CONCURRENT_UPDATE")
            db.commit()
        if isinstance(state, dict):
            state["_store_version"] = next_version

    def delete(self, symbol: str, *, expected_version: int | None = None) -> None:
        key = str(symbol).strip().upper()
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if expected_version is None:
                db.execute("DELETE FROM futures_paper_exit_state WHERE symbol=?", (key,))
            else:
                row = db.execute(
                    "SELECT state_version FROM futures_paper_exit_state WHERE symbol=?", (key,)
                ).fetchone()
                if row is not None and int(row["state_version"]) != expected_version:
                    raise FuturesPaperExitError("EXIT_STATE_CONCURRENT_UPDATE")
                db.execute(
                    "DELETE FROM futures_paper_exit_state WHERE symbol=? AND state_version=?",
                    (key, expected_version),
                )
            db.commit()

    def record_outcome(self, symbol: str, outcome: Mapping[str, Any]) -> None:
        key = str(symbol or "").strip().upper()
        if not key or not isinstance(outcome, Mapping):
            raise FuturesPaperExitError("symbol and exit outcome are required")
        normalized = dict(outcome)
        order_id = normalized.get("paper_order_id")
        if order_id is not None and (not isinstance(order_id, str) or not order_id.strip()):
            raise FuturesPaperExitError("paper_order_id must be non-empty text")
        payload = json.dumps(normalized, sort_keys=True, separators=(",", ":"), allow_nan=False)
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if order_id is not None:
                # The order ID is the global idempotency key. Scan the full
                # outcome journal while holding the write transaction so two
                # independent processes cannot persist it under different
                # symbols concurrently.
                rows = db.execute(
                    "SELECT symbol,payload_json FROM futures_paper_exit_outcomes"
                ).fetchall()
                for row in rows:
                    try:
                        existing = json.loads(row["payload_json"])
                    except (TypeError, ValueError):
                        raise FuturesPaperExitError("persisted exit outcome is malformed") from None
                    if not isinstance(existing, dict):
                        raise FuturesPaperExitError("persisted exit outcome is malformed")
                    if existing.get("paper_order_id") == order_id:
                        if row["symbol"] != key or existing != normalized:
                            raise FuturesPaperExitError(
                                "paper_order_id already has a different exit outcome"
                            )
                        db.commit()
                        return
            db.execute(
                "INSERT INTO futures_paper_exit_outcomes(symbol,payload_json,created_at) VALUES(?,?,?)",
                (key, payload, datetime.now(timezone.utc).isoformat()),
            )

    def list_outcomes(self, limit: int = 20) -> list[dict[str, Any]]:
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 200:
            raise FuturesPaperExitError("outcome limit must be between 1 and 200")
        with self._lock, self._connect() as db:
            rows = db.execute(
                "SELECT symbol,payload_json,created_at FROM futures_paper_exit_outcomes ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [
            {"symbol": row["symbol"], "created_at": row["created_at"], **json.loads(row["payload_json"])}
            for row in rows
        ]

    def list_states(self) -> dict[str, dict[str, Any]]:
        with self._lock, self._connect() as db:
            rows = db.execute("SELECT symbol,payload_json FROM futures_paper_exit_state ORDER BY symbol").fetchall()
        result = {}
        for row in rows:
            value = json.loads(row["payload_json"])
            if isinstance(value, dict):
                result[row["symbol"]] = value
        return result


class FuturesPaperExitManager:
    """Apply SL/TP, breakeven, trailing and partial profit to local PAPER positions."""

    def __init__(
        self, *, store: FuturesPaperStateStore, research: FuturesResearchShadow,
        contracts: Mapping[str, FuturesContractSpec], paper_policy: FuturesPaperRiskConfig,
        exit_profiles: Mapping[str, Mapping[str, Any]], session_calendar: FuturesSessionCalendar,
        max_book_age_sec: float = 1.5,
        execution_profiles: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        try:
            max_book_age = float(max_book_age_sec)
        except (TypeError, ValueError, OverflowError):
            max_book_age = float("nan")
        if not isfinite(max_book_age) or max_book_age <= 0:
            raise ValueError("max_book_age_sec must be finite and positive")
        if not paper_policy.enabled:
            raise FuturesPaperExitError("FUTURES_PAPER_POLICY_DISABLED")
        self.store = store
        self.research = research
        self.contracts = {str(k).strip().upper(): v for k, v in contracts.items()}
        self.paper_policy = paper_policy
        self.session_calendar = session_calendar
        self.max_book_age_sec = max_book_age
        self._runtime_generation = uuid.uuid4().hex
        self._require_execution_profiles = execution_profiles is not None
        self.execution_profiles: dict[str, dict[str, Decimal]] = {}
        if execution_profiles is not None:
            if not isinstance(execution_profiles, Mapping):
                raise FuturesPaperExitError("PAPER_EXECUTION_PROFILES_INVALID")
            for raw_symbol, raw_profile in execution_profiles.items():
                symbol_key = str(raw_symbol or "").strip().upper()
                if not symbol_key or not isinstance(raw_profile, Mapping):
                    raise FuturesPaperExitError("PAPER_EXECUTION_PROFILE_INVALID")
                parsed = {}
                for field in ("latency_ms", "adverse_selection_ticks", "slippage_ticks_per_side"):
                    try:
                        parsed_value = Decimal(str(raw_profile.get(field)))
                    except (InvalidOperation, TypeError, ValueError):
                        raise FuturesPaperExitError(f"{symbol_key}.{field} must be numeric") from None
                    if not parsed_value.is_finite() or parsed_value < 0:
                        raise FuturesPaperExitError(f"{symbol_key}.{field} must be finite and non-negative")
                    if field == "adverse_selection_ticks" and parsed_value != parsed_value.to_integral_value():
                        raise FuturesPaperExitError(f"{symbol_key}.{field} must be a whole number of ticks")
                    parsed[field] = parsed_value
                self.execution_profiles[symbol_key] = parsed
        self.execution = FuturesPaperExecutionService(store)
        self.states = FuturesPaperExitStateStore(store.database_path)
        self.profiles: dict[str, FuturesPaperExitProfile] = {}
        for symbol, raw in exit_profiles.items():
            profile = FuturesPaperExitProfile.from_mapping(
                symbol, raw,
                allow_provisional=paper_policy.allow_provisional_profiles,
            )
            self.profiles[profile.symbol] = profile
        self._counts = {"positions_checked": 0, "exit_attempts": 0, "exit_fills": 0, "blocked": 0, "errors": 0, "latency_pending": 0, "latency_executed": 0, "latency_rebased_after_restart": 0}
        self._last_result: dict[str, Any] | None = None
        self._lock = threading.RLock()
        # Serialize recovery, decision and commit per contract. Different
        # contracts remain independently manageable.
        self._symbol_locks = {symbol: threading.RLock() for symbol in self.contracts}

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "counts": dict(self._counts),
                "open_exit_states": len(self.states.list_states()),
                "recent_outcomes": self.states.list_outcomes(10),
                "stuck_exits": self._stuck_exit_diagnostics(),
                "pending_latency_exits": self._pending_latency_diagnostics(),
                "last_result": dict(self._last_result) if self._last_result else None,
                "execution_mode": "LOCAL_PAPER_SIMULATOR_ONLY",
                "execution_routed": False,
            }

    def _pending_latency_diagnostics(self) -> list[dict[str, Any]]:
        now = time.monotonic()
        pending = []
        for symbol, state in self.states.list_states().items():
            item = state.get("pending_latency_exit") if isinstance(state, Mapping) else None
            if not isinstance(item, Mapping):
                continue
            try:
                deadline = float(item.get("deadline_monotonic"))
                requested = Decimal(str(item.get("requested_latency_ms")))
            except (TypeError, ValueError, InvalidOperation, OverflowError):
                deadline = now
                requested = Decimal("0")
            pending.append({
                "symbol": symbol,
                "reason": item.get("reason"),
                "requested_latency_ms": str(requested),
                "remaining_latency_ms": round(max(0.0, deadline - now) * 1000.0, 3),
                "diagnostic": "EXIT_WAITING_FOR_POST_LATENCY_BOOK",
            })
        return pending

    def _stuck_exit_diagnostics(self) -> list[dict[str, Any]]:
        now = datetime.now(timezone.utc)
        stuck = []
        for symbol, state in self.states.list_states().items():
            policy = self.profiles.get(symbol)
            if policy is None:
                continue
            adaptive = policy.adaptive_policy
            attempts = int(state.get("consecutive_unfilled_attempts", 0))
            since = state.get("exit_pending_since")
            if not since:
                continue
            try:
                age = max(0.0, (now - datetime.fromisoformat(since)).total_seconds())
            except (TypeError, ValueError):
                age = 0.0
            if attempts >= adaptive.stuck_exit_attempt_threshold or age >= adaptive.stuck_exit_age_sec:
                stuck.append({
                    "symbol": symbol, "attempts": attempts,
                    "pending_age_sec": round(age, 2),
                    "last_reason": state.get("last_reason"),
                    "last_status": state.get("last_status"),
                    "liquidity_limited": bool(state.get("liquidity_limited", False)),
                    "unfilled_quantity": int(state.get("last_unfilled_quantity", 0)),
                    "diagnostic": "EXIT_REQUIRES_ATTENTION",
                })
        return stuck

    def _initial_state(self, position, profile: FuturesPaperExitProfile, spec: FuturesContractSpec, cycle_id: str) -> dict[str, Any]:
        entry = position.average_entry_price
        entry_tick = spec.price_tick_for(entry)
        if entry_tick is None:
            raise FuturesPaperExitError("ENTRY_PRICE_OUTSIDE_VERIFIED_TICK_BANDS")
        planned_risk = entry_tick * profile.stop_distance_ticks
        if position.side == "BUY":
            stop = _round_price_to_tick(spec, entry - planned_risk, ROUND_FLOOR)
        else:
            stop = _round_price_to_tick(spec, entry + planned_risk, ROUND_CEILING)
        if stop is None or stop <= 0:
            raise FuturesPaperExitError("INITIAL_STOP_OUTSIDE_VERIFIED_TICK_BANDS")
        risk = abs(entry - stop)
        if position.side == "BUY":
            target = _round_price_to_tick(
                spec, entry + risk * profile.take_profit_r, ROUND_CEILING,
            )
        else:
            target = _round_price_to_tick(
                spec, entry - risk * profile.take_profit_r, ROUND_FLOOR,
            )
        if target is None or target <= 0:
            raise FuturesPaperExitError("INITIAL_TARGET_OUTSIDE_VERIFIED_TICK_BANDS")
        if (position.side == "BUY" and not stop < entry < target
                or position.side == "SELL" and not target < entry < stop):
            raise FuturesPaperExitError("INITIAL_EXIT_LEVEL_NOT_PROTECTIVE")
        return {
            "side": position.side, "position_cycle_id": cycle_id, "entry_price": str(entry), "entry_tick": str(entry_tick),
            "initial_risk": str(risk), "stop_price": str(stop), "target_price": str(target),
            "high_water": str(entry), "low_water": str(entry),
            "breakeven_armed": False, "trailing_armed": False, "partial_taken": False,
            "revision": 0, "attempts": 0, "last_attempt_at": None,
            "last_reason": "INITIALIZED", "last_status": "READY",
        }

    def process_symbol(self, symbol: str, *, now: datetime, now_monotonic: float, observation: Any = None) -> dict[str, Any]:
        key = str(symbol or "").strip().upper()
        symbol_lock = self._symbol_locks.get(key)
        if symbol_lock is None:
            return self._process_symbol_unlocked(
                key, now=now, now_monotonic=now_monotonic, observation=observation,
            )
        with symbol_lock:
            try:
                return self._process_symbol_unlocked(
                    key, now=now, now_monotonic=now_monotonic, observation=observation,
                )
            except FuturesPaperExitError as exc:
                if str(exc) == "EXIT_STATE_CONCURRENT_UPDATE":
                    return self._blocked(key, "EXIT_STATE_CONCURRENT_UPDATE")
                raise

    def _process_symbol_unlocked(self, symbol: str, *, now: datetime, now_monotonic: float, observation: Any = None) -> dict[str, Any]:
        key = str(symbol or "").strip().upper()
        if now.tzinfo is None or now.utcoffset() is None:
            raise FuturesPaperExitError("now must be timezone-aware")
        try:
            now_monotonic = float(now_monotonic)
        except (TypeError, ValueError, OverflowError):
            return self._blocked(key, "EXIT_MONOTONIC_CLOCK_INVALID")
        if not isfinite(now_monotonic) or now_monotonic < 0:
            return self._blocked(key, "EXIT_MONOTONIC_CLOCK_INVALID")
        if (
            key.count("@") != 1
            or not key.split("@", 1)[0]
            or not key.split("@", 1)[1]
            or any(ch.isspace() for ch in key)
        ):
            return self._blocked(key, "EXIT_CONTRACT_SYMBOL_NOT_EXACT")
        position = self.store.get_position(key)
        persisted_state = self.states.get(key)
        if isinstance(persisted_state, dict) and isinstance(persisted_state.get("pending_exit"), dict):
            recovery_spec = self.contracts.get(key)
            if recovery_spec is None:
                return self._blocked(key, "EXIT_RECOVERY_CONTRACT_MISSING")
            recovered = self._recover_pending_exit(key, recovery_spec, persisted_state)
            if recovered is not None:
                return recovered
            position = self.store.get_position(key)
            persisted_state = self.states.get(key)
        if position is None:
            # Exit sidecar state is keyed by the exact contract, not its ticker
            # root. Never delete another venue/expiry's state as a side effect.
            self.states.delete(
                key, expected_version=persisted_state.get("_store_version")
                if isinstance(persisted_state, dict) else None,
            )
            return {"symbol": key, "status": "NO_OPEN_POSITION"}
        with self._lock:
            self._counts["positions_checked"] += 1
        spec = self.contracts.get(position.symbol)
        profile = self.profiles.get(position.symbol)
        if spec is None or profile is None:
            return self._blocked(key, "EXIT_CONTRACT_OR_PROFILE_MISSING")
        if self._require_execution_profiles and key not in self.execution_profiles:
            return self._blocked(key, "EXIT_EXECUTION_PROFILE_MISSING")
        try:
            cycle_id = self.store.get_position_cycle_id(key)
        except Exception:
            return self._blocked(key, "EXIT_POSITION_CYCLE_UNVERIFIED")
        if not cycle_id:
            return self._blocked(key, "EXIT_POSITION_CYCLE_UNVERIFIED")
        if isinstance(persisted_state, dict) and "position_cycle_id" not in persisted_state:
            return self._blocked(key, "EXIT_STATE_LEGACY_CYCLE_ID_MISSING")
        book = self.research.latest_book(position.symbol)
        if book is None:
            return self._blocked(position.symbol, "EXIT_BOOK_MISSING")
        if book.symbol.strip().upper() != position.symbol:
            return self._blocked(position.symbol, "EXIT_BOOK_SYMBOL_MISMATCH")
        if book.quantity_unit != "CONTRACTS" or not book.is_snapshot or not book.valid:
            return self._blocked(position.symbol, "EXIT_BOOK_INVALID")
        try:
            book_received = float(book.received_monotonic)
        except (TypeError, ValueError, OverflowError):
            book_received = float("nan")
        if not isfinite(book_received) or book_received <= 0:
            return self._blocked(key, "EXIT_BOOK_RECEIVE_TIMESTAMP_INVALID")
        book_age = now_monotonic - book_received
        if not isfinite(book_age):
            return self._blocked(key, "EXIT_BOOK_RECEIVE_TIMESTAMP_INVALID")
        if book_age < 0:
            return self._blocked(key, "EXIT_BOOK_RECEIVE_TIMESTAMP_IN_FUTURE")
        if book_age > self.max_book_age_sec:
            return self._blocked(key, "EXIT_BOOK_STALE")
        for level in (*book.bids, *book.asks):
            level_tick = spec.price_tick_for(level.price)
            if level_tick is None or level.price % level_tick:
                return self._blocked(key, "EXIT_BOOK_OFF_TICK")
        session = self.session_calendar.resolve(spec.symbol, now)
        if session.get("status") != "OPEN":
            return self._blocked(key, str(session.get("reason") or "EXIT_SESSION_NOT_OPEN"))

        paper_book = book
        mark = paper_book.bids[0].price if position.side == "BUY" else paper_book.asks[0].price
        state = self.states.get(spec.symbol)
        if (state is None or state.get("side") != position.side
                or state.get("position_cycle_id") != cycle_id):
            try:
                state = self._initial_state(position, profile, spec, cycle_id)
                # Rebase a new position cycle against the existing sidecar row.
                # Without carrying its store version, CAS correctly rejects the
                # first save as an unversioned overwrite of a stale cycle.
                if isinstance(persisted_state, dict) and persisted_state.get("_store_version") is not None:
                    state["_store_version"] = persisted_state["_store_version"]
            except FuturesPaperExitError as exc:
                return self._blocked(key, str(exc))
        else:
            try:
                stored_entry = Decimal(str(state.get("entry_price")))
            except (InvalidOperation, TypeError, ValueError):
                return self._blocked(key, "EXIT_STATE_ENTRY_PRICE_INVALID")
            if stored_entry != position.average_entry_price:
                # A same-direction add changed the weighted average entry. Rebase
                # risk/target but never loosen an already-protective stop.
                new_entry = position.average_entry_price
                entry_tick = spec.price_tick_for(new_entry)
                if entry_tick is None:
                    return self._blocked(key, "EXIT_REBASE_ENTRY_OUTSIDE_TICK_BANDS")
                planned_risk = entry_tick * profile.stop_distance_ticks
                old_stop = Decimal(str(state.get("stop_price")))
                old_target = Decimal(str(state.get("target_price")))
                if position.side == "BUY":
                    candidate_stop = _round_price_to_tick(spec, new_entry - planned_risk, ROUND_FLOOR)
                    if candidate_stop is None:
                        return self._blocked(key, "EXIT_STATE_REBASE_LEVEL_INVALID")
                    new_stop = max(old_stop, candidate_stop)
                    new_risk = abs(new_entry - new_stop)
                    candidate_target = _round_price_to_tick(
                        spec, new_entry + new_risk * profile.take_profit_r, ROUND_CEILING,
                    )
                    if candidate_target is None:
                        return self._blocked(key, "EXIT_STATE_REBASE_LEVEL_INVALID")
                    new_target = min(old_target, candidate_target)
                else:
                    candidate_stop = _round_price_to_tick(spec, new_entry + planned_risk, ROUND_CEILING)
                    if candidate_stop is None:
                        return self._blocked(key, "EXIT_STATE_REBASE_LEVEL_INVALID")
                    new_stop = min(old_stop, candidate_stop)
                    new_risk = abs(new_stop - new_entry)
                    candidate_target = _round_price_to_tick(
                        spec, new_entry - new_risk * profile.take_profit_r, ROUND_FLOOR,
                    )
                    if candidate_target is None:
                        return self._blocked(key, "EXIT_STATE_REBASE_LEVEL_INVALID")
                    new_target = max(old_target, candidate_target)
                # A weighted-average entry can cross an existing protective
                # level. Never persist an inverted/degenerate SL-TP bracket.
                if (position.side == "BUY" and not new_stop < new_entry < new_target
                        or position.side == "SELL" and not new_target < new_entry < new_stop):
                    return self._blocked(key, "EXIT_STATE_REBASE_LEVEL_INVALID")
                stop_tick = spec.price_tick_for(new_stop)
                target_tick = spec.price_tick_for(new_target)
                if (new_stop <= 0 or new_target <= 0 or stop_tick is None or target_tick is None
                        or new_stop % stop_tick or new_target % target_tick):
                    return self._blocked(key, "EXIT_STATE_REBASE_LEVEL_INVALID")
                state["entry_price"] = str(new_entry)
                state["entry_tick"] = str(entry_tick)
                state["initial_risk"] = str(abs(new_entry - new_stop))
                state["stop_price"] = str(new_stop)
                state["target_price"] = str(new_target)
                state["high_water"] = str(max(Decimal(str(state["high_water"])), new_entry))
                state["low_water"] = str(min(Decimal(str(state["low_water"])), new_entry))
        entry = Decimal(state["entry_price"])
        entry_tick = spec.price_tick_for(entry)
        if entry_tick is None:
            return self._blocked(key, "EXIT_STATE_ENTRY_OUTSIDE_TICK_BANDS")
        risk = Decimal(state["initial_risk"])
        stop = Decimal(state["stop_price"])
        target = Decimal(state["target_price"])
        stop_tick = spec.price_tick_for(stop)
        target_tick = spec.price_tick_for(target)
        if (stop_tick is None or target_tick is None or stop % stop_tick or target % target_tick):
            return self._blocked(key, "EXIT_STATE_PRICE_NOT_TICK_ALIGNED")
        high = max(Decimal(state["high_water"]), mark)
        low = min(Decimal(state["low_water"]), mark)
        favorable = (mark - entry) if position.side == "BUY" else (entry - mark)
        r_multiple = favorable / risk
        trailing_distance = risk * profile.trailing_distance_r
        if profile.adaptive_policy.enabled and observation is not None:
            structure = getattr(observation, "structure", None)
            atr = getattr(structure, "atr", None) if structure is not None else None
            if atr is not None:
                try:
                    atr_value = Decimal(str(atr))
                    if atr_value.is_finite() and atr_value > 0:
                        adaptive_distance = atr_value * Decimal(str(profile.adaptive_policy.atr_trailing_multiplier))
                        mark_tick = spec.price_tick_for(mark)
                        if mark_tick is None:
                            return self._blocked(key, "EXIT_MARK_OUTSIDE_TICK_BANDS")
                        trailing_distance = max(mark_tick, min(trailing_distance, adaptive_distance))
                except (InvalidOperation, TypeError, ValueError):
                    pass
        if position.side == "BUY":
            if r_multiple >= profile.breakeven_arm_r:
                stop = max(stop, entry + entry_tick * profile.breakeven_buffer_ticks)
                state["breakeven_armed"] = True
            if r_multiple >= profile.trailing_arm_r:
                stop = max(stop, high - trailing_distance)
                state["trailing_armed"] = True
        else:
            if r_multiple >= profile.breakeven_arm_r:
                stop = min(stop, entry - entry_tick * profile.breakeven_buffer_ticks)
                state["breakeven_armed"] = True
            if r_multiple >= profile.trailing_arm_r:
                stop = min(stop, low + trailing_distance)
                state["trailing_armed"] = True
        stop_rounding = ROUND_CEILING if position.side == "BUY" else ROUND_FLOOR
        rounded_stop = _round_price_to_tick(spec, stop, stop_rounding)
        if rounded_stop is None or rounded_stop <= 0:
            return self._blocked(key, "EXIT_STOP_OUTSIDE_VERIFIED_TICK_BANDS")
        stop = rounded_stop
        favorable_price = max(Decimal(0), high - entry) if position.side == "BUY" else max(Decimal(0), entry - low)
        adverse_price = max(Decimal(0), entry - low) if position.side == "BUY" else max(Decimal(0), high - entry)
        favorable_ticks = favorable_price / entry_tick
        adverse_ticks = adverse_price / entry_tick
        entry_fee_per_contract = position.entry_fees_remaining / Decimal(position.quantity)
        fee_schedule = self.paper_policy.fee_for(
            spec.symbol, as_of_date=session.get("exchange_date")
        )
        exit_fee_per_contract = fee_schedule.exit_per_contract
        broker_rate = self.paper_policy.broker_commission_rate
        if broker_rate:
            if not spec.has_verified_price_cost or spec.price_cost is None:
                return self._blocked(key, "EXIT_BROKER_TURNOVER_PRICE_COST_UNVERIFIED")
            executable_exit_mark = paper_book.bids[0].price if position.side == "BUY" else paper_book.asks[0].price
            exit_fee_per_contract += executable_exit_mark * spec.price_cost * broker_rate
        # Monetary MFE is only published when its conversion is verified.
        best_mfe_net = None
        if spec.has_verified_price_cost:
            mfe_gross_per_contract = favorable_price * spec.price_cost
        elif not spec.price_tick_bands and spec.tick_value is not None:
            mfe_gross_per_contract = favorable_ticks * spec.tick_value
        else:
            mfe_gross_per_contract = None
        if mfe_gross_per_contract is not None:
            current_mfe_net = mfe_gross_per_contract - entry_fee_per_contract - exit_fee_per_contract
            prior_mfe_net = state.get("mfe_net_per_contract")
            best_mfe_net = current_mfe_net if prior_mfe_net is None else max(Decimal(str(prior_mfe_net)), current_mfe_net)
        exit_depth = sum(
            (level.quantity for level in (paper_book.bids if position.side == "BUY" else paper_book.asks)),
            Decimal(0),
        )
        state.update({
            "liquidity_coverage_ratio": str(exit_depth / Decimal(position.quantity)),
            "liquidity_limited": exit_depth < Decimal(position.quantity),
            "high_water": str(high), "low_water": str(low), "stop_price": str(stop),
            "target_price": str(target),
            "mfe_ticks": str(max(Decimal(str(state.get("mfe_ticks", "0"))), favorable_ticks)),
            "mfe_r": str(max(Decimal(str(state.get("mfe_r", "0"))), favorable_price / risk)),
            "mae_ticks": str(max(Decimal(str(state.get("mae_ticks", "0"))), adverse_ticks)),
        })
        if best_mfe_net is not None:
            state["mfe_net_per_contract"] = str(best_mfe_net)
        else:
            state.pop("mfe_net_per_contract", None)
        pending_latency = state.get("pending_latency_exit")
        if pending_latency is not None:
            if not isinstance(pending_latency, dict):
                return self._blocked(key, "EXIT_LATENCY_INTENT_INVALID")
            reason = pending_latency.get("reason")
            quantity = pending_latency.get("requested_quantity")
            if (
                not isinstance(reason, str) or not reason.strip()
                or isinstance(quantity, bool) or not isinstance(quantity, int)
                or quantity <= 0 or quantity > position.quantity
            ):
                return self._blocked(key, "EXIT_LATENCY_INTENT_INVALID")
            execution_profile = self.execution_profiles.get(key, {
                "latency_ms": Decimal("0"),
                "adverse_selection_ticks": Decimal("0"),
                "slippage_ticks_per_side": Decimal("0"),
            })
            configured_latency = execution_profile["latency_ms"]
            if pending_latency.get("runtime_generation") != self._runtime_generation:
                # Monotonic clocks do not survive a process restart. Re-arm the
                # delay from this process and wait for a book received afterwards.
                pending_latency.update({
                    "runtime_generation": self._runtime_generation,
                    "created_monotonic": now_monotonic,
                    "deadline_monotonic": now_monotonic + float(configured_latency) / 1000.0,
                    "created_at": now.isoformat(),
                    "requested_latency_ms": str(configured_latency),
                })
                self.states.save(key, state)
                with self._lock:
                    self._counts["latency_rebased_after_restart"] += 1
                self._record("EXIT_PENDING_LATENCY", key, "EXIT_LATENCY_REBASED_AFTER_RESTART")
                return {
                    "symbol": key, "status": "EXIT_PENDING_LATENCY", "reason": reason,
                    "requested_latency_ms": str(configured_latency),
                    "restart_rebased": True,
                }
            try:
                created_monotonic = float(pending_latency.get("created_monotonic"))
                deadline_monotonic = float(pending_latency.get("deadline_monotonic"))
            except (TypeError, ValueError, OverflowError):
                return self._blocked(key, "EXIT_LATENCY_CLOCK_INVALID")
            if (
                not isfinite(created_monotonic) or not isfinite(deadline_monotonic)
                or deadline_monotonic < created_monotonic
            ):
                return self._blocked(key, "EXIT_LATENCY_CLOCK_INVALID")
            if (
                now_monotonic < deadline_monotonic
                or (configured_latency > 0 and book_received < deadline_monotonic)
            ):
                self.states.save(key, state)
                self._record("EXIT_PENDING_LATENCY", key, "WAITING_FOR_POST_LATENCY_BOOK")
                return {
                    "symbol": key, "status": "EXIT_PENDING_LATENCY", "reason": reason,
                    "requested_latency_ms": str(configured_latency),
                    "remaining_latency_ms": round(max(0.0, deadline_monotonic - now_monotonic) * 1000.0, 3),
                }
            observed_latency = Decimal(str(round(max(0.0, book_received - created_monotonic) * 1000.0, 3)))
            return self._execute_exit(
                position, spec, paper_book, state, reason, quantity, profile, now, now_monotonic,
                latency_elapsed=True, observed_latency_ms=observed_latency,
            )
        stop_hit = mark <= stop if position.side == "BUY" else mark >= stop
        target_hit = mark >= target if position.side == "BUY" else mark <= target
        if stop_hit:
            return self._execute_exit(position, spec, paper_book, state, "STOP_LOSS", position.quantity, profile, now, now_monotonic)
        if target_hit:
            return self._execute_exit(position, spec, paper_book, state, "TAKE_PROFIT", position.quantity, profile, now, now_monotonic)
        adaptive = evaluate_adaptive_exit(
            observation, position_side=position.side, state=state,
            policy=profile.adaptive_policy,
        )
        if adaptive is not None:
            state["adaptive_exit"] = dict(adaptive)
            return self._execute_exit(
                position, spec, paper_book, state, adaptive["reason"],
                position.quantity, profile, now, now_monotonic,
            )
        if not state["partial_taken"] and profile.partial_profit_fraction > 0 and r_multiple >= profile.partial_profit_arm_r:
            raw_qty = int((Decimal(position.quantity) * profile.partial_profit_fraction).to_integral_value(rounding=ROUND_DOWN))
            qty = (raw_qty // spec.quantity_step) * spec.quantity_step
            if qty >= spec.minimum_quantity and position.quantity - qty >= spec.minimum_quantity:
                return self._execute_exit(position, spec, paper_book, state, "PARTIAL_PROFIT", qty, profile, now, now_monotonic)
            state["partial_taken"] = True
            state["last_reason"] = "PARTIAL_SKIPPED_BELOW_MINIMUM"
        self.states.save(spec.symbol, state)
        self._record("MANAGED", key, "EXIT_LEVELS_UPDATED")
        return {"symbol": key, "status": "MANAGED", "stop_price": str(stop), "target_price": str(target), "r_multiple": str(r_multiple)}

    def _recover_pending_exit(self, symbol: str, spec: FuturesContractSpec,
                              state: dict[str, Any]) -> dict[str, Any] | None:
        pending = state.get("pending_exit")
        if not isinstance(pending, dict):
            return None
        order_id = pending.get("order_id")
        created_at = pending.get("created_at")
        reason = pending.get("reason")
        revision = pending.get("revision")
        if (
            not isinstance(order_id, str) or not order_id.strip()
            or not isinstance(reason, str) or not reason.strip()
            or isinstance(revision, bool) or not isinstance(revision, int) or revision < 0
            or not isinstance(created_at, str) or not created_at.strip()
        ):
            return self._blocked(symbol, "EXIT_RECOVERY_INTENT_INVALID")
        order_id = order_id.strip()
        try:
            intent_time = datetime.fromisoformat(created_at)
        except (TypeError, ValueError, OverflowError):
            return self._blocked(symbol, "EXIT_RECOVERY_INTENT_INVALID")
        if intent_time.tzinfo is None or intent_time.utcoffset() is None:
            return self._blocked(symbol, "EXIT_RECOVERY_INTENT_INVALID")

        # Version 1 binds the immutable execution report to the exact position
        # cycle that existed before simulation. Never infer missing identity
        # fields: an incomplete intent could otherwise be replayed against a
        # different or smaller position.
        position_cycle_id = pending.get("position_cycle_id")
        position_side = pending.get("position_side")
        position_quantity = pending.get("position_quantity")
        exit_side = pending.get("exit_side")
        requested_quantity = pending.get("requested_quantity")
        if (
            type(pending.get("schema_version")) is not int
            or pending.get("schema_version") != 1
            or not isinstance(position_cycle_id, str)
            or not position_cycle_id.strip()
            or position_side not in {"BUY", "SELL"}
            or exit_side not in {"BUY", "SELL"}
            or exit_side == position_side
            or type(position_quantity) is not int
            or position_quantity <= 0
            or type(requested_quantity) is not int
            or requested_quantity <= 0
            or requested_quantity > position_quantity
        ):
            return self._blocked(symbol, "EXIT_RECOVERY_INTENT_INVALID")
        try:
            spec.validate_quantity(position_quantity)
            spec.validate_quantity(requested_quantity)
        except (TypeError, ValueError):
            return self._blocked(symbol, "EXIT_RECOVERY_INTENT_INVALID")

        order = self.store.get_order(order_id)
        payload = self.store.get_execution_report(order_id)
        if payload is None:
            # A report and its NEW order are inserted atomically. An order
            # without its immutable report is therefore inconsistent state;
            # never clear the intent or attempt a fresh simulation over it.
            if order is not None:
                return self._blocked(symbol, "EXIT_RECOVERY_ORDER_WITHOUT_REPORT")
            # No order/report means the crash happened before simulator commit.
            # If the position is already gone, preserve evidence for review.
            try:
                current_position, current_cycle = self.store.get_position_and_cycle_id(symbol)
            except Exception:
                return self._blocked(symbol, "EXIT_RECOVERY_POSITION_CYCLE_UNVERIFIED")
            if current_position is None:
                return self._blocked(symbol, "EXIT_RECOVERY_REPORT_MISSING_POSITION_CLOSED")
            if current_cycle != position_cycle_id:
                return self._blocked(symbol, "EXIT_RECOVERY_POSITION_CYCLE_MISMATCH")
            if (
                current_position.side != position_side
                or current_position.quantity != position_quantity
            ):
                return self._blocked(symbol, "EXIT_RECOVERY_POSITION_IDENTITY_MISMATCH")
            state.pop("pending_exit", None)
            self.states.save(symbol, state)
            return None
        try:
            report_data = json.loads(payload)
            if not isinstance(report_data, dict):
                raise ValueError("execution report must be an object")
            if order is None:
                raise ValueError("execution report has no corresponding order")
            if (
                order.symbol != symbol
                or report_data.get("symbol") != symbol
                or order.side != report_data.get("side")
                or order.quantity != report_data.get("requested_quantity")
                or order.quantity <= 0
            ):
                return self._blocked(symbol, "EXIT_RECOVERY_ORDER_REPORT_MISMATCH")
            if order.side != exit_side or order.quantity != requested_quantity:
                return self._blocked(symbol, "EXIT_RECOVERY_INTENT_ORDER_MISMATCH")
            report_filled = report_data.get("filled_quantity")
            if type(report_filled) is not int or not 0 <= report_filled <= requested_quantity:
                return self._blocked(symbol, "EXIT_RECOVERY_ORDER_REPORT_MISMATCH")
            current_position, current_cycle = self.store.get_position_and_cycle_id(symbol)
            minimum_remaining = position_quantity - report_filled
            if current_position is None:
                if minimum_remaining != 0:
                    return self._blocked(symbol, "EXIT_RECOVERY_POSITION_IDENTITY_MISMATCH")
            else:
                if current_cycle is None:
                    return self._blocked(symbol, "EXIT_RECOVERY_POSITION_CYCLE_UNVERIFIED")
                if current_cycle != position_cycle_id:
                    return self._blocked(symbol, "EXIT_RECOVERY_POSITION_CYCLE_MISMATCH")
                # The report may be only partly applied when the process died.
                # Current quantity must be between the original amount and the
                # final remainder implied by all report fills.
                if (
                    current_position.side != position_side
                    or current_position.quantity < minimum_remaining
                    or current_position.quantity > position_quantity
                ):
                    return self._blocked(symbol, "EXIT_RECOVERY_POSITION_IDENTITY_MISMATCH")
            committed = self.execution.recover_report(spec=spec, order_id=order_id)
        except Exception as exc:
            with self._lock:
                self._counts["errors"] += 1
            return self._blocked(symbol, f"EXIT_RECOVERY_ERROR:{type(exc).__name__}")
        report = committed.report
        remaining = self.store.get_position(symbol)
        state["revision"] = revision + 1
        state["attempts"] = int(state.get("attempts", 0)) + 1
        state["last_attempt_at"] = intent_time.isoformat()
        state["last_reason"] = reason
        state["last_status"] = report.status
        state["last_unfilled_quantity"] = max(0, report.requested_quantity - report.filled_quantity)
        state["liquidity_limited"] = report.filled_quantity < report.requested_quantity
        if report.filled_quantity < report.requested_quantity:
            state["consecutive_unfilled_attempts"] = (
                int(state.get("consecutive_unfilled_attempts", 0)) + 1
                if report.filled_quantity == 0 else 0
            )
            state.setdefault("exit_pending_since", intent_time.isoformat())
        else:
            state["consecutive_unfilled_attempts"] = 0
            state.pop("exit_pending_since", None)
        state.pop("pending_exit", None)
        if remaining is None:
            try:
                completed_cycle_pnl = self.store.completed_trade_pnl_for_order(
                    order_id, symbol,
                )
            except Exception:
                with self._lock:
                    self._counts["errors"] += 1
                return self._blocked(
                    symbol, "EXIT_RECOVERY_COMPLETED_TRADE_PNL_UNAVAILABLE"
                )
            self.states.record_outcome(symbol, {
                "paper_order_id": order_id,
                "exit_reason": reason,
                "realized_net_pnl": str(completed_cycle_pnl),
                "mfe_ticks": str(state.get("mfe_ticks", "0")),
                "mfe_r": str(state.get("mfe_r", "0")),
                "mfe_net_per_contract": state.get("mfe_net_per_contract"),
                "mae_ticks": str(state.get("mae_ticks", "0")),
                "filled_quantity": report.filled_quantity,
                "average_exit_price": str(report.average_price) if report.average_price is not None else None,
            })
            self.states.delete(symbol, expected_version=state.get("_store_version"))
        else:
            if reason == "PARTIAL_PROFIT" and report.filled_quantity > 0:
                state["partial_taken"] = True
            self.states.save(symbol, state)
        result = {
            "symbol": symbol,
            "status": "EXIT_RECOVERED" if remaining is None else "EXIT_RECOVERED_PARTIAL",
            "reason": reason,
            "filled_quantity": report.filled_quantity,
            "requested_quantity": report.requested_quantity,
            "remaining_position_quantity": remaining.quantity if remaining else 0,
            "average_price": str(report.average_price) if report.average_price is not None else None,
            "paper_order_id": order_id,
        }
        with self._lock:
            self._last_result = dict(result)
            self._counts["exit_attempts"] += 1
            if report.filled_quantity:
                self._counts["exit_fills"] += 1
        return result

    def _blocked(self, symbol: str, reason: str) -> dict[str, Any]:
        with self._lock:
            self._counts["blocked"] += 1
            self._last_result = {"symbol": symbol, "status": "BLOCKED", "reason": reason}
        return dict(self._last_result)

    def _record(self, status: str, symbol: str, reason: str) -> None:
        with self._lock:
            self._last_result = {"symbol": symbol, "status": status, "reason": reason}

    def _execute_exit(self, position, spec, book: OrderBookState, state: dict[str, Any], reason: str,
                      quantity: int, profile: FuturesPaperExitProfile, now: datetime, now_monotonic: float,
                      *, latency_elapsed: bool = False, observed_latency_ms: Decimal | None = None) -> dict[str, Any]:
        last_attempt = state.get("last_attempt_at")
        # Throttle only a retry of the same liquidity-limited exit. A newly
        # triggered stop/target (or another distinct protective reason) must
        # not be delayed by the cooldown of an earlier completed partial exit.
        unfilled_quantity = state.get("last_unfilled_quantity", 0)
        prior_status = state.get("last_status")
        retry_same_incomplete_exit = (
            state.get("last_reason") == reason
            and prior_status in {"PARTIAL", "UNFILLED"}
            and type(unfilled_quantity) is int
            and unfilled_quantity > 0
        )
        if last_attempt and retry_same_incomplete_exit:
            try:
                elapsed = (now - datetime.fromisoformat(last_attempt)).total_seconds()
            except (TypeError, ValueError, OverflowError):
                return self._blocked(position.symbol, "EXIT_RETRY_TIMESTAMP_INVALID")
            if elapsed < float(profile.retry_interval_sec):
                return self._blocked(position.symbol, "EXIT_RETRY_COOLDOWN")
        execution_profile = self.execution_profiles.get(spec.symbol, {
            "latency_ms": Decimal("0"),
            "adverse_selection_ticks": Decimal("0"),
            "slippage_ticks_per_side": Decimal("0"),
        })
        configured_latency = execution_profile["latency_ms"]
        if configured_latency > 0 and not latency_elapsed:
            state["pending_latency_exit"] = {
                "reason": reason,
                "requested_quantity": quantity,
                "requested_latency_ms": str(configured_latency),
                "created_monotonic": now_monotonic,
                "deadline_monotonic": now_monotonic + float(configured_latency) / 1000.0,
                "created_at": now.isoformat(),
                "runtime_generation": self._runtime_generation,
            }
            self.states.save(spec.symbol, state)
            with self._lock:
                self._counts["latency_pending"] += 1
            self._record("EXIT_PENDING_LATENCY", spec.symbol, "WAITING_FOR_POST_LATENCY_BOOK")
            return {
                "symbol": spec.symbol, "status": "EXIT_PENDING_LATENCY", "reason": reason,
                "requested_latency_ms": str(configured_latency),
                "remaining_latency_ms": round(float(configured_latency), 3),
            }
        state.pop("pending_latency_exit", None)
        close_side = "SELL" if position.side == "BUY" else "BUY"
        revision = int(state.get("revision", 0))
        # The ledger commit and the exit-state sidecar are separate durable
        # writes. If the process crashes after an UNFILLED report is committed
        # but before the sidecar revision is saved, the same deterministic ID
        # already belongs to a terminal CANCELLED order. Advance to the next
        # unused revision instead of trying to apply a late fill to that order.
        for _ in range(1000):
            material = f"{position.symbol}|{revision}|{reason}|{quantity}|{position.quantity}"
            order_id = "paper-exit-" + hashlib.sha256(material.encode("utf-8")).hexdigest()[:32]
            prior_order = self.store.get_order(order_id)
            if prior_order is None or prior_order.status not in self.store.TERMINAL_ORDER_STATUSES:
                break
            revision += 1
        else:
            return self._blocked(position.symbol, "EXIT_ORDER_ID_REVISION_EXHAUSTED")
        state["pending_exit"] = {
            "schema_version": 1,
            "order_id": order_id,
            "reason": reason,
            "revision": revision,
            "created_at": now.isoformat(),
            "position_cycle_id": state.get("position_cycle_id"),
            "position_side": position.side,
            "position_quantity": position.quantity,
            "exit_side": close_side,
            "requested_quantity": quantity,
        }
        self.states.save(spec.symbol, state)
        try:
            exit_session = self.session_calendar.resolve(spec.symbol, now)
            if exit_session.get("status") != "OPEN":
                raise FuturesPaperExitError(
                    str(exit_session.get("reason") or "EXIT_SESSION_NOT_OPEN")
                )
            fee = self.paper_policy.fee_for(
                spec.symbol, as_of_date=exit_session.get("exchange_date")
            ).exit_per_contract
            report = simulate_futures_market_order(
                spec=spec, book=book, side=close_side, quantity=quantity,
                fee_per_contract=fee, now_monotonic=now_monotonic,
                latency_ms=observed_latency_ms if observed_latency_ms is not None else Decimal("0"),
                configured_latency_ms=configured_latency,
                adverse_selection_ticks=execution_profile["adverse_selection_ticks"],
                slippage_ticks=execution_profile["slippage_ticks_per_side"],
                max_book_age_sec=self.max_book_age_sec,
                broker_commission_rate=self.paper_policy.broker_commission_rate,
            )
            committed = self.execution.commit_report(spec=spec, order_id=order_id, report=report)
        except Exception as exc:
            # Keep the durable intent. If the immutable report was written before
            # the failure, the next cycle replays it; otherwise recovery clears it.
            with self._lock:
                self._counts["errors"] += 1
            return self._blocked(position.symbol, f"EXIT_EXECUTION_ERROR:{type(exc).__name__}")
        state.pop("pending_exit", None)
        state["revision"] = revision + 1
        state["attempts"] = int(state.get("attempts", 0)) + 1
        state["last_attempt_at"] = now.isoformat()
        state["last_reason"] = reason
        state["last_status"] = report.status
        remaining = self.store.get_position(spec.symbol)
        state["last_unfilled_quantity"] = max(0, report.requested_quantity - report.filled_quantity)
        state["liquidity_limited"] = report.filled_quantity < report.requested_quantity
        if report.filled_quantity < report.requested_quantity:
            state["consecutive_unfilled_attempts"] = (
                int(state.get("consecutive_unfilled_attempts", 0)) + 1
                if report.filled_quantity == 0 else 0
            )
            state.setdefault("exit_pending_since", now.isoformat())
        else:
            state["consecutive_unfilled_attempts"] = 0
            state.pop("exit_pending_since", None)
        if remaining is None:
            try:
                completed_cycle_pnl = self.store.completed_trade_pnl_for_order(
                    order_id, spec.symbol,
                )
            except Exception:
                with self._lock:
                    self._counts["errors"] += 1
                # Preserve the committed pending intent. Recovery can retry this
                # exact ledger lookup without re-simulating the exit.
                return self._blocked(
                    spec.symbol, "EXIT_COMPLETED_TRADE_PNL_UNAVAILABLE"
                )
            self.states.record_outcome(spec.symbol, {
                "paper_order_id": order_id,
                "exit_reason": reason,
                "realized_net_pnl": str(completed_cycle_pnl),
                "mfe_ticks": str(state.get("mfe_ticks", "0")),
                "mfe_r": str(state.get("mfe_r", "0")),
                "mfe_net_per_contract": state.get("mfe_net_per_contract"),
                "mae_ticks": str(state.get("mae_ticks", "0")),
                "filled_quantity": report.filled_quantity,
                "average_exit_price": str(report.average_price) if report.average_price is not None else None,
            })
            self.states.delete(spec.symbol, expected_version=state.get("_store_version"))
        else:
            if reason == "PARTIAL_PROFIT" and report.filled_quantity > 0:
                state["partial_taken"] = True
            self.states.save(spec.symbol, state)
        with self._lock:
            self._counts["exit_attempts"] += 1
            if report.filled_quantity:
                self._counts["exit_fills"] += 1
            if latency_elapsed and observed_latency_ms is not None:
                self._counts["latency_executed"] += 1
            self._last_result = {
                "symbol": position.symbol, "status": "EXIT_FILLED" if remaining is None else "EXIT_PARTIAL_OR_PENDING",
                "reason": reason, "filled_quantity": report.filled_quantity,
                "requested_quantity": report.requested_quantity,
                "remaining_position_quantity": remaining.quantity if remaining else 0,
                "average_price": str(report.average_price) if report.average_price is not None else None,
                "paper_order_id": committed.order.order_id,
                "configured_latency_ms": str(configured_latency),
                "observed_latency_ms": str(report.latency_ms),
                "adverse_selection_ticks": str(report.adverse_selection_ticks),
                "slippage_ticks": str(report.slippage_ticks),
            }
        return dict(self._last_result)
