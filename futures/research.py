"""End-to-end, research-only futures signal assembly.

Completed one-minute bars are built from exchange trade prints. Structure and
order-flow are combined only in shadow mode; this module never routes orders.
"""
from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from math import floor, isfinite
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping

from futures.finam_order_flow import FinamOrderFlowShadow
from futures.forward_evaluator import FuturesForwardEvaluator, ForwardOutcome
from futures.market_structure import (
    FuturesBar,
    MarketStructurePolicy,
    MarketStructureResult,
    analyze_market_structure,
)
from futures.order_flow import OrderBookState, OrderFlowSnapshot
from futures.scenarios import (
    FuturesScenario,
    ScenarioPolicy,
    assess_futures_scenario,
)


def _epoch_datetime(epoch: float) -> datetime:
    """Convert a normalized Unix epoch and reject non-finite/out-of-range values."""
    if not isfinite(epoch):
        raise ValueError("trade timestamp is not finite")
    if epoch >= 1e18:
        epoch /= 1e9
    elif epoch >= 1e15:
        epoch /= 1e6
    elif epoch >= 1e12:
        epoch /= 1e3
    try:
        return datetime.fromtimestamp(epoch, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        raise ValueError("trade timestamp is outside supported range") from None


def _event_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, Mapping) and value.get("seconds") is not None:
        try:
            seconds = Decimal(str(value["seconds"]))
            nanos = Decimal(str(value.get("nanos", 0) or 0))
            if (
                not seconds.is_finite()
                or not nanos.is_finite()
                or nanos != nanos.to_integral_value()
                or nanos < 0
                or nanos >= Decimal("1000000000")
            ):
                raise ValueError("trade timestamp protobuf fields are invalid")
            result = _epoch_datetime(float(seconds + nanos / Decimal("1000000000")))
        except (ArithmeticError, TypeError, ValueError, OverflowError, OSError):
            raise ValueError("trade timestamp protobuf fields are invalid") from None
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            result = _epoch_datetime(float(value))
        except (TypeError, ValueError, OverflowError):
            raise ValueError("trade timestamp is invalid") from None
    elif isinstance(value, str) and value.strip():
        raw = value.strip()
        try:
            epoch = float(raw)
        except ValueError:
            try:
                result = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            except (TypeError, ValueError, OverflowError):
                raise ValueError("trade timestamp is invalid") from None
        else:
            result = _epoch_datetime(epoch)
    else:
        raise ValueError("trade timestamp is missing")
    if result.tzinfo is None:
        result = result.replace(tzinfo=timezone.utc)
    return result.astimezone(timezone.utc)


@dataclass(frozen=True, slots=True)
class FuturesResearchObservation:
    symbol: str
    status: str
    reason: str
    closed_bar_count: int
    structure: MarketStructureResult | None
    order_flow: OrderFlowSnapshot | None
    scenario: FuturesScenario | None
    forward_outcomes: tuple[ForwardOutcome, ...] = ()
    received_monotonic: float | None = None
    book_received_monotonic: float | None = None
    signal_time: datetime | None = None
    execution_latency_ms: Decimal | None = None
    requested_execution_latency_ms: Decimal | None = None


class DuplicateTradeEvent(ValueError):
    """A valid but already-seen provider trade; not a malformed market event."""


class FuturesTradeBarBuilder:
    """Build sparse, completed bars from prints; never synthesize empty minutes."""

    def __init__(
        self, *, bar_seconds: int = 60, history_bars: int = 180,
        min_trades_per_bar: int = 2,
        trade_id_history: int = 200,
    ) -> None:
        try:
            raw_trade_id_history = Decimal(str(trade_id_history))
        except (InvalidOperation, TypeError, ValueError):
            raise ValueError("invalid bar builder configuration") from None
        if (
            bar_seconds < 10 or history_bars < 8 or min_trades_per_bar < 1
            or isinstance(trade_id_history, bool)
            or not raw_trade_id_history.is_finite()
            or raw_trade_id_history <= 0
            or raw_trade_id_history != raw_trade_id_history.to_integral_value()
        ):
            raise ValueError("invalid bar builder configuration")
        self.bar_seconds = int(bar_seconds)
        self.history_bars = int(history_bars)
        self.min_trades_per_bar = int(min_trades_per_bar)
        self.trade_id_history = int(raw_trade_id_history)
        self._active: dict[str, dict[str, Any]] = {}
        self._closed: dict[str, deque[FuturesBar]] = defaultdict(
            lambda: deque(maxlen=self.history_bars)
        )
        self._last_received: dict[str, float] = {}
        self._last_receive_sequence: dict[str, int] = {}
        self._last_event_time: dict[str, datetime] = {}
        self._trade_ids: dict[str, deque[str]] = defaultdict(deque)
        self._trade_id_sets: dict[str, set[str]] = defaultdict(set)

    def _remember_trade_id(self, symbol: str, trade_id: str | None) -> None:
        if not trade_id:
            return
        ids = self._trade_ids[symbol]
        known = self._trade_id_sets[symbol]
        if len(ids) >= self.trade_id_history:
            known.discard(ids.popleft())
        ids.append(trade_id)
        known.add(trade_id)

    def ingest(self, event: Mapping[str, Any]) -> FuturesBar | None:
        symbol = str(event.get("symbol") or event.get("ticker") or event.get("security_code") or "").strip().upper()
        if not symbol:
            raise ValueError("trade symbol is missing")
        try:
            price = Decimal(str(event.get("price")))
            received = float(event.get("received_monotonic") or 0.0)
        except (InvalidOperation, TypeError, ValueError):
            raise ValueError("trade price or receive timestamp is invalid") from None
        raw_receive_sequence = event.get("receive_sequence")
        if raw_receive_sequence is None:
            receive_sequence = 0
        elif (
            isinstance(raw_receive_sequence, bool)
            or not isinstance(raw_receive_sequence, int)
            or raw_receive_sequence < 1
        ):
            raise ValueError("trade receive sequence must be a positive integer")
        else:
            receive_sequence = raw_receive_sequence
        if not price.is_finite() or price <= 0 or not isfinite(received) or received <= 0:
            raise ValueError("trade price or receive timestamp is invalid")
        raw_trade_id = event.get("trade_id")
        if raw_trade_id is not None and not isinstance(raw_trade_id, str):
            raise ValueError("trade id must be a string")
        trade_id = raw_trade_id.strip() if isinstance(raw_trade_id, str) else None
        trade_id = trade_id or None
        if trade_id is not None and trade_id in self._trade_id_sets[symbol]:
            raise DuplicateTradeEvent("duplicate trade id")
        previous_received = self._last_received.get(symbol)
        previous_receive_sequence = self._last_receive_sequence.get(symbol, 0)
        if previous_received is not None:
            if received < previous_received:
                raise ValueError("trade receive timestamps must not move backwards")
            if received == previous_received and not (
                receive_sequence > 0
                and previous_receive_sequence > 0
                and receive_sequence > previous_receive_sequence
            ):
                raise ValueError(
                    "repeated trade receive timestamp requires an increasing receive_sequence"
                )
            if (
                receive_sequence > 0 and previous_receive_sequence > 0
                and receive_sequence <= previous_receive_sequence
            ):
                raise ValueError("trade receive sequence must increase")
        event_time = _event_datetime(event.get("timestamp"))
        previous_event_time = self._last_event_time.get(symbol)
        # Exchange feeds may timestamp multiple distinct prints at the same
        # clock resolution. Receive-monotonic ordering and trade_id deduplication
        # provide the sequence guards; only a genuinely older exchange time is
        # rejected here.
        if previous_event_time is not None and event_time < previous_event_time:
            raise ValueError("exchange trade timestamps must not move backwards")
        bucket = floor(event_time.timestamp() / self.bar_seconds)
        active = self._active.get(symbol)
        if active is not None and bucket < active["bucket"]:
            raise ValueError("out-of-order exchange trade timestamp")
        self._last_received[symbol] = received
        self._last_receive_sequence[symbol] = receive_sequence
        self._last_event_time[symbol] = event_time
        if active is None:
            self._active[symbol] = {
                "bucket": bucket, "open": price, "high": price, "low": price,
                "close": price, "event_time": event_time, "received": received,
                "ticks": 1,
            }
            self._remember_trade_id(symbol, trade_id)
            return None
        if bucket == active["bucket"]:
            active["high"] = max(active["high"], price)
            active["low"] = min(active["low"], price)
            active["close"] = price
            active["ticks"] += 1
            active["event_time"] = event_time
            active["received"] = received
            self._remember_trade_id(symbol, trade_id)
            return None

        closed: FuturesBar | None = None
        if active["ticks"] >= self.min_trades_per_bar:
            closed = FuturesBar(
                symbol=symbol,
                open=active["open"],
                high=active["high"],
                low=active["low"],
                close=active["close"],
                volume=Decimal("0"),
                # The bar is confirmed closed only when the first print of the next
                # bucket arrives; timestamp/receive time reflect that confirmation.
                event_time=datetime.fromtimestamp(
                    (active["bucket"] + 1) * self.bar_seconds, tz=timezone.utc
                ),
                received_monotonic=received,
                is_closed=True,
            )
        # A missing minute or an underfilled bar breaks continuity; never bridge it.
        gap_detected = bucket - active["bucket"] > 1
        if gap_detected or closed is None:
            self._closed[symbol].clear()
        elif closed is not None:
            self._closed[symbol].append(closed)
        self._active[symbol] = {
            "bucket": bucket, "open": price, "high": price, "low": price,
            "close": price, "event_time": event_time, "received": received,
            "ticks": 1,
        }
        self._remember_trade_id(symbol, trade_id)
        return closed

    def closed_bars(self, symbol: str) -> tuple[FuturesBar, ...]:
        key = str(symbol or "").strip().upper()
        return tuple(self._closed.get(key, ()))

    def reset(self, *, preserve_trade_ids: bool = False) -> None:
        """Break bar continuity, optionally retaining bounded provider-ID deduplication.

        On a WebSocket reconnect, Finam may replay recent prints. Keep the bounded
        ID window across that boundary so replayed trades cannot be ingested twice;
        ordinary explicit resets retain the historical full-reset behavior.
        """
        self._active.clear()
        self._closed.clear()
        self._last_received.clear()
        self._last_receive_sequence.clear()
        self._last_event_time.clear()
        if not preserve_trade_ids:
            self._trade_ids.clear()
            self._trade_id_sets.clear()


class FuturesResearchShadow:
    """Combine Finam order-flow and trade-built OHLC structure without execution."""

    def __init__(
        self,
        units: Mapping[str, Mapping[str, Any]],
        *,
        bar_seconds: int = 60,
        history_bars: int = 180,
        min_bars: int = 8,
        trade_window: int = 200,
        structure_policy: MarketStructurePolicy | None = None,
        scenario_policy: ScenarioPolicy | None = None,
    ) -> None:
        self.order_flow = FinamOrderFlowShadow(units, trade_window=trade_window)
        self.forward = FuturesForwardEvaluator(units)
        self._configured_symbols = set(self.order_flow.configured_symbols)
        self.bars = FuturesTradeBarBuilder(
            bar_seconds=bar_seconds, history_bars=history_bars,
            trade_id_history=max(10, int(trade_window)),
        )
        self.structure_policy = structure_policy or MarketStructurePolicy(
            lookback_bars=min(history_bars, 20),
            min_bars=min_bars,
            max_bar_age_sec=max(90.0, float(bar_seconds) * 2.0),
        )
        # Structure freshness is measured against the completed bar's receive
        # time. Keep the scenario gate aligned with the analyzer's hard bar-age
        # limit; a 5-second default here incorrectly discarded valid 1-minute
        # structures that the analyzer itself considers fresh for up to 120s.
        self.scenario_policy = scenario_policy or ScenarioPolicy(
            max_structure_age_sec=self.structure_policy.max_bar_age_sec
        )
        self._latest_structure: dict[str, MarketStructureResult] = {}
        self._counts: dict[str, int] = defaultdict(int)
        self._last_ingest_accepted = False
        self._last_ingest_rejection_reason: str | None = None

    @property
    def last_ingest_accepted(self) -> bool:
        """Whether the most recent event passed Research data validation."""
        return self._last_ingest_accepted

    @property
    def last_ingest_rejection_reason(self) -> str | None:
        """Specific validation reason for the last rejected market event."""
        return self._last_ingest_rejection_reason

    def ingest(self, event: Mapping[str, Any]) -> FuturesResearchObservation | None:
        self._last_ingest_accepted = False
        self._last_ingest_rejection_reason = None
        kind = str(event.get("event_type") or "").strip().upper()
        symbol = str(event.get("symbol") or event.get("ticker") or event.get("security_code") or "").strip().upper()
        if not symbol:
            self._counts["missing_symbol"] += 1
            self._last_ingest_rejection_reason = "MISSING_SYMBOL"
            return None
        if symbol not in self._configured_symbols:
            self._counts["unconfigured_symbol"] += 1
            self._last_ingest_rejection_reason = "UNCONFIGURED_SYMBOL"
            return None
        try:
            if kind == "ORDER_BOOK":
                snapshot = self.order_flow.ingest_order_book(event)
                if snapshot is None:
                    self._last_ingest_rejection_reason = (
                        self.order_flow.last_rejection_reason or "ORDER_FLOW_BOOK_REJECTED"
                    )
                    return None
            elif kind == "INSTRUMENT_TRADE":
                raw_size = event.get("size")
                if raw_size is None:
                    raw_size = event.get("quantity")
                quantity = Decimal(str(raw_size))
                if (
                    not quantity.is_finite() or quantity <= 0
                    or quantity != quantity.to_integral_value()
                ):
                    raise ValueError("Finam futures trade size must be a positive whole number")
                raw_side = event.get("side")
                raw_trade_id = event.get("trade_id")
                if raw_side is not None and not isinstance(raw_side, str):
                    raise ValueError("Finam trade side must be a string")
                if raw_trade_id is not None and not isinstance(raw_trade_id, str):
                    raise ValueError("Finam trade id must be a string")
                # Validate all optional typed fields before the OHLC builder
                # mutates its watermarks. The order-flow fallback may otherwise
                # hide a malformed print when a previous book snapshot exists.
                self.bars.ingest(event)
                self._last_ingest_accepted = True
                snapshot = self.order_flow.ingest_trade(event)
                if snapshot is None:
                    # Trade price/time may still build OHLC bars when trade-size
                    # units are unverified; order-flow delta remains unavailable.
                    snapshot = self.order_flow.snapshot(
                        symbol,
                        now_monotonic=float(event.get("received_monotonic") or 0.0),
                    )
            else:
                self._counts["unsupported_event"] += 1
                self._last_ingest_rejection_reason = "UNSUPPORTED_EVENT_TYPE"
                return None

            history = self.bars.closed_bars(symbol)
            if len(history) < self.structure_policy.min_bars:
                self._latest_structure.pop(symbol, None)
            else:
                try:
                    self._latest_structure[symbol] = analyze_market_structure(
                        history,
                        now_monotonic=float(event.get("received_monotonic") or 0.0),
                        policy=self.structure_policy,
                    )
                except (ValueError, ArithmeticError):
                    self._latest_structure.pop(symbol, None)
                    self._counts["structure_rejected"] += 1
        except DuplicateTradeEvent:
            # Duplicate provider prints are an expected idempotency condition,
            # not a malformed payload. Keep them separately measurable.
            self._last_ingest_accepted = False
            self._last_ingest_rejection_reason = "DUPLICATE_TRADE_ID"
            self._counts["duplicate_trade_id"] += 1
            return None
        except (ValueError, TypeError, ArithmeticError) as exc:
            # A failure anywhere in normalized ingestion must never leave a
            # stale success marker from an earlier stage of this event.
            self._last_ingest_accepted = False
            detail = " ".join(str(exc).split())[:96]
            self._last_ingest_rejection_reason = (
                f"MALFORMED_EVENT:{type(exc).__name__}:{detail}"
                if detail else f"MALFORMED_EVENT:{type(exc).__name__}"
            )
            self._counts["malformed_event"] += 1
            return None

        if snapshot is None:
            if not self._last_ingest_accepted:
                self._last_ingest_rejection_reason = "ORDER_FLOW_SNAPSHOT_UNAVAILABLE"
            self.forward.invalidate(symbol)
            self._counts["unconfigured_or_incomplete"] += 1
            return None
        self._last_ingest_accepted = True
        self._last_ingest_rejection_reason = None
        try:
            received_monotonic = float(event.get("received_monotonic") or 0.0)
        except (TypeError, ValueError, OverflowError):
            received_monotonic = None
        latest_book = self.order_flow.latest_book(symbol)
        book_received_monotonic = (
            latest_book.received_monotonic if latest_book is not None else None
        )
        structure = self._latest_structure.get(symbol)
        if structure is None:
            self._counts["waiting_for_closed_bars"] += 1
            forward_outcomes = self._observe_forward(event, symbol, None, snapshot, kind)
            return FuturesResearchObservation(
                symbol, "OBSERVE", "WAITING_FOR_CLOSED_BARS",
                len(self.bars.closed_bars(symbol)), None, snapshot, None, forward_outcomes,
                received_monotonic=received_monotonic,
                book_received_monotonic=book_received_monotonic,
            )
        if len(self.bars.closed_bars(symbol)) < self.structure_policy.min_bars:
            self._counts["insufficient_bars"] += 1
            forward_outcomes = self._observe_forward(event, symbol, None, snapshot, kind)
            return FuturesResearchObservation(
                symbol, "OBSERVE", "INSUFFICIENT_CLOSED_BARS",
                len(self.bars.closed_bars(symbol)), structure, snapshot, None, forward_outcomes,
                received_monotonic=received_monotonic,
                book_received_monotonic=book_received_monotonic,
            )
        scenario = assess_futures_scenario(
            snapshot, structure.context, self.scenario_policy
        )
        self._counts[scenario.status.lower()] += 1
        forward_outcomes = self._observe_forward(event, symbol, scenario, snapshot, kind)
        return FuturesResearchObservation(
            symbol, scenario.status, scenario.reason,
            len(self.bars.closed_bars(symbol)), structure, snapshot, scenario, forward_outcomes,
            received_monotonic=received_monotonic,
            book_received_monotonic=book_received_monotonic,
        )

    def _observe_forward(
        self, event: Mapping[str, Any], symbol: str, scenario: FuturesScenario | None,
        snapshot: OrderFlowSnapshot, kind: str,
    ) -> tuple[ForwardOutcome, ...]:
        if not snapshot.valid or snapshot.spread is None:
            self.forward.invalidate(symbol)
            return ()
        try:
            return self.forward.observe(
                symbol=symbol,
                scenario=scenario,
                price=event.get("price"),
                timestamp=(event.get("timestamp") or event.get("order_book_timestamp")),
                received_monotonic=event.get("received_monotonic") or 0.0,
                spread_ticks=snapshot.spread_ticks,
                spread=snapshot.spread,
                is_trade=(kind == "INSTRUMENT_TRADE"),
            )
        except (TypeError, ValueError, ArithmeticError):
            self._counts["forward_observation_rejected"] += 1
            return ()

    def latest_book(self, symbol: str) -> OrderBookState | None:
        """Expose the latest normalized immutable book without creating a signal."""
        return self.order_flow.latest_book(symbol)

    def invalidate_book(self, symbol: str) -> None:
        key = str(symbol or "").strip().upper()
        self.order_flow.invalidate_book(key)
        self.forward.invalidate(key)

    def reset_market_state(self) -> None:
        """Clear feed-derived snapshots when the WebSocket disconnects."""
        self.order_flow.reset_books()
        # Preserve the bounded exchange trade-ID window across reconnects:
        # recent Finam replay frames must not be counted as new market prints.
        self.bars.reset(preserve_trade_ids=True)
        self._latest_structure.clear()
        for symbol in tuple(self._configured_symbols):
            self.forward.invalidate(symbol)

    def diagnostics(self) -> dict[str, Any]:
        return {
            "counts": dict(self._counts),
            "order_flow": self.order_flow.diagnostics(),
            "forward_evaluator": self.forward.diagnostics(),
            "symbols_with_structure": sorted(self._latest_structure),
            "closed_bar_counts": {
                symbol: len(self.bars.closed_bars(symbol))
                for symbol in sorted(self._latest_structure)
            },
        }
