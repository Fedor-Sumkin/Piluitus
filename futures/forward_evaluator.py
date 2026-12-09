"""Forward markout and conservative net-edge research; never executes orders."""
from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from math import isfinite
from typing import Any, Mapping


def _decimal(value: Any, field: str, *, positive: bool = False) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"{field} must be numeric") from None
    if not result.is_finite() or (result <= 0 if positive else result < 0):
        raise ValueError(f"{field} is outside the permitted range")
    return result


def _event_time(value: Any) -> datetime:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, Mapping) and value.get("seconds") is not None:
        epoch = float(value["seconds"]) + float(value.get("nanos", 0) or 0) / 1e9
        result = datetime.fromtimestamp(epoch, tz=timezone.utc)
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        epoch = float(value)
        if epoch >= 1e18:
            epoch /= 1e9
        elif epoch >= 1e15:
            epoch /= 1e6
        elif epoch >= 1e12:
            epoch /= 1e3
        result = datetime.fromtimestamp(epoch, tz=timezone.utc)
    elif isinstance(value, str) and value.strip():
        result = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    else:
        raise ValueError("event timestamp is missing")
    if result.tzinfo is None:
        result = result.replace(tzinfo=timezone.utc)
    return result.astimezone(timezone.utc)


@dataclass(frozen=True, slots=True)
class FuturesEconomics:
    price_tick: Decimal
    tick_value: Decimal
    fee_round_trip: Decimal
    slippage_ticks_per_side: Decimal

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "FuturesEconomics":
        required = ("price_tick", "tick_value", "fee_round_trip", "slippage_ticks_per_side")
        missing = [key for key in required if key not in value or value[key] in (None, "")]
        if missing:
            raise ValueError("missing explicit economics: " + ",".join(missing))
        return cls(
            price_tick=_decimal(value["price_tick"], "price_tick", positive=True),
            tick_value=_decimal(value["tick_value"], "tick_value", positive=True),
            fee_round_trip=_decimal(value["fee_round_trip"], "fee_round_trip"),
            slippage_ticks_per_side=_decimal(value["slippage_ticks_per_side"], "slippage_ticks_per_side"),
        )


@dataclass(frozen=True, slots=True)
class ForwardOutcome:
    symbol: str
    setup: str
    direction: str
    horizon_seconds: int
    elapsed_seconds: float
    entry_price: Decimal
    mark_price: Decimal
    gross_markout_ticks: Decimal
    mfe_ticks: Decimal
    mae_ticks: Decimal
    entry_spread_ticks: Decimal
    exit_spread_ticks: Decimal
    spread_cost_ticks: Decimal
    slippage_cost_ticks: Decimal
    fee_cost_ticks: Decimal
    net_markout_ticks: Decimal
    net_markout_value: Decimal


@dataclass(slots=True)
class _ActiveScenario:
    symbol: str
    setup: str
    direction: str
    entry_time: datetime
    last_event_time: datetime
    entry_monotonic: float
    entry_price: Decimal
    spread_ticks: Decimal
    economics: FuturesEconomics
    mfe_ticks: Decimal = Decimal("0")
    mae_ticks: Decimal = Decimal("0")
    completed_horizons: set[int] | None = None
    last_monotonic: float = 0.0


class FuturesForwardEvaluator:
    """One sample per SHADOW_READY episode; horizon marks use real subsequent prints."""

    def __init__(
        self,
        economics: Mapping[str, Mapping[str, Any]],
        *,
        horizons_seconds: tuple[int, ...] = (60, 180, 300, 600),
        max_records: int = 5000,
        max_horizon_lateness_sec: float = 10.0,
    ) -> None:
        horizons = tuple(sorted(set(int(x) for x in horizons_seconds)))
        if (
            not horizons or horizons[0] <= 0 or max_records < len(horizons)
            or not isfinite(float(max_horizon_lateness_sec))
            or float(max_horizon_lateness_sec) < 0
        ):
            raise ValueError("invalid forward evaluator limits")
        self.horizons = horizons
        self.max_records = max_records
        self.max_horizon_lateness_sec = float(max_horizon_lateness_sec)
        self._economics: dict[str, FuturesEconomics] = {}
        self._config_errors: dict[str, str] = {}
        for raw_symbol, config in economics.items():
            symbol = str(raw_symbol).strip().upper().split("@", 1)[0]
            try:
                self._economics[symbol] = FuturesEconomics.from_mapping(config)
            except (TypeError, ValueError) as exc:
                self._config_errors[symbol] = str(exc)
        self._active: dict[tuple[str, str, str, int], _ActiveScenario] = {}
        self._ready_latch: dict[tuple[str, str, str], bool] = defaultdict(bool)
        self._pending: dict[str, tuple[str, str, datetime]] = {}
        self._sample_sequence = 0
        self._records: deque[ForwardOutcome] = deque(maxlen=max_records)
        self._counts: dict[str, int] = defaultdict(int)

    def observe(
        self,
        *,
        symbol: str,
        scenario: Any,
        price: Any,
        timestamp: Any,
        received_monotonic: float,
        spread_ticks: Any,
        is_trade: bool = True,
    ) -> tuple[ForwardOutcome, ...]:
        symbol_key = str(symbol or "").strip().upper().split("@", 1)[0]
        if not symbol_key:
            self._counts["missing_symbol"] += 1
            return ()
        try:
            mark = _decimal(price, "price", positive=True) if is_trade else None
            spread = _decimal(spread_ticks, "spread_ticks")
            event_at = _event_time(timestamp)
            received = float(received_monotonic)
            if not isfinite(received) or received <= 0:
                raise ValueError("receive monotonic timestamp is invalid")
        except (TypeError, ValueError, OverflowError):
            self._counts["invalid_market_event"] += 1
            return ()

        setup = str(getattr(scenario, "setup", "") or "")
        direction = str(getattr(scenario, "direction", "") or "").upper()
        ready = (
            str(getattr(scenario, "status", "")).upper() == "SHADOW_READY"
            and setup and direction in {"BUY", "SELL"}
        )
        key = (symbol_key, setup, direction) if ready else None
        completed: list[ForwardOutcome] = []

        # Update existing samples before opening a new episode; this prevents
        # the confirming print from being counted as forward performance.
        for active_key, active in list(self._active.items()):
            if active.symbol != symbol_key or not is_trade or mark is None:
                continue
            if received <= active.last_monotonic or event_at <= active.last_event_time:
                self._counts["out_of_order_mark"] += 1
                continue
            active.last_monotonic = received
            active.last_event_time = event_at
            signed_ticks = (
                (mark - active.entry_price) / active.economics.price_tick
                * (Decimal("1") if active.direction == "BUY" else Decimal("-1"))
            )
            active.mfe_ticks = max(active.mfe_ticks, signed_ticks)
            active.mae_ticks = min(active.mae_ticks, signed_ticks)
            elapsed = (event_at - active.entry_time).total_seconds()
            for horizon in self.horizons:
                if horizon in (active.completed_horizons or set()) or elapsed < horizon:
                    continue
                if elapsed > horizon + self.max_horizon_lateness_sec:
                    if active.completed_horizons is None:
                        active.completed_horizons = set()
                    active.completed_horizons.add(horizon)
                    self._counts[f"horizon_{horizon}_missed"] += 1
                    continue
                gross = signed_ticks
                # A round trip crosses the spread on entry and again on exit.
                entry_spread = active.spread_ticks
                exit_spread = spread
                spread_cost = entry_spread + exit_spread
                slippage_cost = active.economics.slippage_ticks_per_side * 2
                fee_cost = active.economics.fee_round_trip / active.economics.tick_value
                net = gross - spread_cost - slippage_cost - fee_cost
                outcome = ForwardOutcome(
                    symbol=active.symbol, setup=active.setup, direction=active.direction,
                    horizon_seconds=horizon, elapsed_seconds=elapsed,
                    entry_price=active.entry_price, mark_price=mark,
                    gross_markout_ticks=gross, mfe_ticks=active.mfe_ticks,
                    mae_ticks=abs(active.mae_ticks), entry_spread_ticks=entry_spread,
                    exit_spread_ticks=exit_spread, spread_cost_ticks=spread_cost,
                    slippage_cost_ticks=slippage_cost, fee_cost_ticks=fee_cost,
                    net_markout_ticks=net,
                    net_markout_value=net * active.economics.tick_value,
                )
                completed.append(outcome)
                self._records.append(outcome)
                if active.completed_horizons is None:
                    active.completed_horizons = set()
                active.completed_horizons.add(horizon)
                self._counts[f"horizon_{horizon}_completed"] += 1
            if len(active.completed_horizons or ()) == len(self.horizons):
                self._active.pop(active_key, None)

        if key is not None:
            for latch_key in list(self._ready_latch):
                if latch_key[0] == symbol_key and latch_key != key:
                    self._ready_latch[latch_key] = False
            pending = self._pending.get(symbol_key)
            if not self._ready_latch[key]:
                # Confirmation is latched at the current event. A trade print
                # that contributed to the signal is never reused as the entry.
                self._pending[symbol_key] = (setup, direction, event_at)
                if symbol_key not in self._economics:
                    self._counts["missing_economics_config"] += 1
                self._ready_latch[key] = True
            elif pending is not None and pending[:2] == (setup, direction) and is_trade and mark is not None:
                confirmed_at = pending[2]
                if event_at > confirmed_at:
                    economics = self._economics.get(symbol_key)
                    if economics is not None and len(self._active) < self.max_records:
                        self._sample_sequence += 1
                        active_key = (*key, self._sample_sequence)
                        self._active[active_key] = _ActiveScenario(
                            symbol=symbol_key, setup=setup, direction=direction,
                            entry_time=event_at, last_event_time=event_at,
                            entry_monotonic=received, entry_price=mark,
                            spread_ticks=spread, economics=economics,
                            completed_horizons=set(), last_monotonic=received,
                        )
                        self._counts["scenario_samples_started"] += 1
                    elif len(self._active) >= self.max_records:
                        self._counts["active_sample_capacity_reached"] += 1
                    self._pending.pop(symbol_key, None)
        else:
            self._pending.pop(symbol_key, None)
            for latch_key in list(self._ready_latch):
                if latch_key[0] == symbol_key:
                    self._ready_latch[latch_key] = False
        return tuple(completed)

    def invalidate(self, symbol: str) -> None:
        """Cancel an unentered setup after an invalid/stale market-data event."""
        symbol_key = str(symbol or "").strip().upper().split("@", 1)[0]
        self._pending.pop(symbol_key, None)
        for latch_key in list(self._ready_latch):
            if latch_key[0] == symbol_key:
                self._ready_latch[latch_key] = False
        self._counts["invalidated_pending_setups"] += 1

    def diagnostics(self) -> dict[str, Any]:
        return {
            "counts": dict(self._counts),
            "active_samples": len(self._active),
            "pending_setups": len(self._pending),
            "configured_symbols": sorted(self._economics),
            "economics_config_errors": dict(self._config_errors),
            "records_retained": len(self._records),
            "horizons_seconds": list(self.horizons),
            "max_horizon_lateness_sec": self.max_horizon_lateness_sec,
        }

    def records(self) -> tuple[ForwardOutcome, ...]:
        return tuple(self._records)
