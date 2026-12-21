"""Strict bridge from Finam market events to the futures order-flow shadow model.

Verified unit mappings are converted to contracts. Provisional mappings are
kept in RAW_FEED_UNITS for dimensionless Research features only; they are never
valid inputs to PAPER execution or monetary calculations.
"""
from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime
from decimal import Decimal
from math import isfinite
import time
from typing import Any, Mapping

from futures.contracts import PriceTickBand
from futures.order_flow import (
    OrderBookState,
    TradePrint,
    OrderFlowDataError,
    OrderFlowSnapshot,
    build_order_flow_snapshot,
)

# Keep aligned with the Finam parser's provider timestamp reorder tolerance.
_BOOK_EVENT_REORDER_TOLERANCE_SEC = 0.020


class FinamOrderFlowShadow:
    """In-memory per-contract shadow aggregator; never emits trading signals."""

    def __init__(
        self,
        contract_units: Mapping[str, Mapping[str, Any]],
        *,
        trade_window: int = 200,
        max_book_age_sec: float = 1.5,
        max_trade_age_sec: float = 3.0,
    ) -> None:
        self._units: dict[str, dict[str, Any]] = {}
        self._rejected: dict[str, int] = defaultdict(int)
        self._last_rejection_reason: str | None = None
        for raw_symbol, raw_spec in contract_units.items():
            if not isinstance(raw_spec, Mapping):
                continue
            symbol = str(raw_spec.get("finam_symbol") or raw_symbol or "").strip().upper()
            if not symbol:
                continue
            unit = str(raw_spec.get("quantity_unit") or "").strip().upper()
            trade_unit = str(
                raw_spec.get("trade_quantity_unit")
                or ("CONTRACTS" if unit == "CONTRACTS" else "RAW_FEED_UNITS")
            ).strip().upper()
            book_multiplier = self._positive_decimal(raw_spec.get("book_lot_size"))
            trade_multiplier = self._positive_decimal(raw_spec.get("trade_size_multiplier"))
            if unit not in {"CONTRACTS", "RAW_FEED_UNITS"} or book_multiplier is None:
                continue
            if trade_multiplier is not None and trade_unit not in {"CONTRACTS", "RAW_FEED_UNITS"}:
                self._rejected["invalid_trade_quantity_unit"] += 1
                continue
            try:
                raw_bands = raw_spec.get("price_tick_bands") or ()
                bands = tuple(
                    band if isinstance(band, PriceTickBand) else PriceTickBand(
                        min_price=band.get("min_price"),
                        max_price=band.get("max_price"),
                        tick=band.get("tick"),
                    )
                    for band in raw_bands
                )
                if any(not isinstance(band, PriceTickBand) for band in bands):
                    raise ValueError("tick band must be a PriceTickBand or mapping")
                bands = tuple(sorted(
                    bands,
                    key=lambda band: band.min_price
                    if band.min_price is not None else Decimal("-Infinity"),
                ))
                for previous, current in zip(bands, bands[1:]):
                    if previous.max_price is None or current.min_price is None:
                        raise ValueError("unbounded tick bands overlap")
                    if previous.max_price > current.min_price:
                        raise ValueError("tick bands overlap")
            except (AttributeError, TypeError, ValueError):
                self._rejected["invalid_price_tick_bands"] += 1
                continue
            self._units[symbol] = {
                "quantity_unit": unit,
                "trade_quantity_unit": trade_unit if trade_multiplier is not None else "UNKNOWN",
                "book_lot_size": book_multiplier,
                "trade_size_multiplier": trade_multiplier,
                "price_tick": raw_spec.get("price_tick"),
                "price_tick_bands": bands,
            }
        self._books: dict[str, OrderBookState] = {}
        self._previous_books: dict[str, OrderBookState] = {}
        self._last_book_order: dict[str, tuple[float, int]] = {}
        try:
            window_value = Decimal(str(trade_window))
            book_age = Decimal(str(max_book_age_sec))
            trade_age = Decimal(str(max_trade_age_sec))
        except (ArithmeticError, TypeError, ValueError):
            raise ValueError("order-flow windows must be finite positive values") from None
        if (
            isinstance(trade_window, bool)
            or not window_value.is_finite()
            or window_value <= 0
            or window_value != window_value.to_integral_value()
        ):
            raise ValueError("trade_window must be a positive integer")
        if (
            isinstance(max_book_age_sec, bool)
            or not book_age.is_finite()
            or book_age <= 0
        ):
            raise ValueError("max_book_age_sec must be finite and positive")
        if (
            isinstance(max_trade_age_sec, bool)
            or not trade_age.is_finite()
            or trade_age <= 0
        ):
            raise ValueError("max_trade_age_sec must be finite and positive")
        self._trade_window = max(10, int(window_value))
        self._trades: dict[str, deque[TradePrint]] = defaultdict(
            lambda: deque(maxlen=self._trade_window)
        )
        self._trade_ids: dict[str, deque[str]] = defaultdict(
            lambda: deque(maxlen=self._trade_window)
        )
        self._trade_id_sets: dict[str, set[str]] = defaultdict(set)
        self._last_trade_received: dict[str, float] = {}
        self._last_trade_sequence: dict[str, int] = {}
        self._last_trade_event_time: dict[str, datetime] = {}
        self._max_book_age = float(book_age)
        self._max_trade_age = float(trade_age)

    @property
    def last_rejection_reason(self) -> str | None:
        """Specific reason why the most recent order-book event was rejected."""
        return self._last_rejection_reason

    def _reject_book(self, counter: str, reason: str) -> None:
        self._last_rejection_reason = reason
        self._rejected[counter] += 1
        return None

    @staticmethod
    def _positive_decimal(value: Any) -> Decimal | None:
        try:
            number = Decimal(str(value))
            if not number.is_finite() or number <= 0:
                return None
            return number
        except (ArithmeticError, TypeError, ValueError):
            return None

    @staticmethod
    def _event_time(value: Any) -> Any:
        """Normalize an exchange timestamp; never replace missing time with local now."""
        if value in (None, ""):
            raise ValueError("exchange event timestamp is missing")
        if isinstance(value, Mapping):
            if value.get("seconds") is None:
                raise ValueError("exchange timestamp seconds are missing")
            seconds = Decimal(str(value["seconds"]))
            nanos = Decimal(str(value.get("nanos", 0)))
            if (
                not seconds.is_finite()
                or not nanos.is_finite()
                or nanos != nanos.to_integral_value()
                or nanos < 0
                or nanos >= Decimal("1000000000")
            ):
                raise ValueError("exchange timestamp is invalid")
            value = float(seconds + nanos / Decimal("1000000000"))
        return value

    @staticmethod
    def _receive_sequence(event: Mapping[str, Any]) -> int:
        raw = event.get("receive_sequence")
        if raw is None:
            return 0
        if isinstance(raw, bool) or not isinstance(raw, int) or raw < 1:
            raise ValueError("receive_sequence must be a positive integer")
        return raw

    @property
    def configured_symbols(self) -> frozenset[str]:
        return frozenset(self._units)

    def invalidate_book(self, symbol: str) -> None:
        """Drop a contract book after invalid data or a feed interruption."""
        key = str(symbol or "").strip().upper()
        if key:
            self._books.pop(key, None)
            self._previous_books.pop(key, None)
            self._last_book_order.pop(key, None)
            # A broken book invalidates the combined order-flow context too.
            self._trades.pop(key, None)
            self._trade_ids.pop(key, None)
            self._trade_id_sets.pop(key, None)
            self._last_trade_received.pop(key, None)
            self._last_trade_sequence.pop(key, None)
            self._last_trade_event_time.pop(key, None)

    def reset_books(self) -> None:
        """Invalidate all book and trade state after a feed interruption."""
        self._books.clear()
        self._previous_books.clear()
        self._last_book_order.clear()
        self._trades.clear()
        self._trade_ids.clear()
        self._trade_id_sets.clear()
        self._last_trade_received.clear()
        self._last_trade_sequence.clear()
        self._last_trade_event_time.clear()

    def ingest_order_book(self, event: Mapping[str, Any]) -> OrderFlowSnapshot | None:
        self._last_rejection_reason = None
        if not isinstance(event, Mapping):
            return self._reject_book("malformed_book", "MALFORMED_BOOK_EVENT")
        symbol = str(event.get("symbol") or event.get("ticker") or event.get("security_code") or "").strip().upper()
        spec = self._units.get(symbol)
        if spec is None:
            return self._reject_book("unconfigured_book_unit", "UNCONFIGURED_BOOK_UNIT")
        if not bool(event.get("book_valid", True)):
            self.invalidate_book(symbol)
            provider_reason = str(event.get("book_reason") or "INVALID_PROVIDER_BOOK").strip().upper()
            return self._reject_book(
                "invalid_provider_book",
                f"INVALID_PROVIDER_BOOK:{provider_reason[:80]}",
            )
        bid_raw, ask_raw = event.get("bid_levels"), event.get("ask_levels")
        if not isinstance(bid_raw, list) or not isinstance(ask_raw, list):
            self.invalidate_book(symbol)
            return self._reject_book("missing_depth_levels", "MISSING_DEPTH_LEVELS")

        def levels(rows: list[Any]) -> list[dict[str, Any]]:
            result = []
            for row in rows:
                if isinstance(row, Mapping):
                    price, size = row.get("price"), row.get("size", row.get("quantity"))
                elif isinstance(row, (list, tuple)) and len(row) >= 2:
                    price, size = row[0], row[1]
                else:
                    raise ValueError("malformed Finam depth row")
                try:
                    raw_quantity = Decimal(str(size))
                    if not raw_quantity.is_finite() or raw_quantity <= 0 or raw_quantity != raw_quantity.to_integral_value():
                        raise ValueError("Finam book size is not a positive whole exchange lot")
                    quantity = raw_quantity * spec["book_lot_size"]
                    if (
                        spec["quantity_unit"] == "CONTRACTS"
                        and quantity != quantity.to_integral_value()
                    ):
                        raise ValueError("calibrated book size does not produce whole contracts")
                    result.append({"price": price, "quantity": str(quantity)})
                except (ArithmeticError, TypeError, ValueError):
                    raise ValueError("malformed Finam depth quantity") from None
            return result

        try:
            bids = levels(bid_raw)
            asks = levels(ask_raw)
        except (TypeError, ValueError):
            self.invalidate_book(symbol)
            return self._reject_book("malformed_book", "MALFORMED_BOOK_DEPTH")

        try:
            received = float(event.get("received_monotonic"))
        except (TypeError, ValueError, OverflowError):
            received = float("nan")
        if not isfinite(received) or received <= 0:
            self.invalidate_book(symbol)
            return self._reject_book("invalid_receive_timestamp", "INVALID_RECEIVE_TIMESTAMP")
        try:
            receive_sequence = self._receive_sequence(event)
        except ValueError:
            self.invalidate_book(symbol)
            return self._reject_book("invalid_receive_sequence", "INVALID_RECEIVE_SEQUENCE")
        try:
            event_time = self._event_time(
                event.get("order_book_timestamp") or event.get("bid_timestamp") or event.get("ask_timestamp")
            )
        except (ArithmeticError, TypeError, ValueError, OverflowError):
            self.invalidate_book(symbol)
            return self._reject_book(
                "invalid_event_timestamp", "INVALID_EXCHANGE_EVENT_TIMESTAMP"
            )

        previous = self._books.get(symbol)
        previous_order = self._last_book_order.get(symbol)
        if previous_order is not None:
            previous_received, previous_sequence = previous_order
            receive_clock_regressed = received < previous_received
            duplicate_receive_clock = received == previous_received and not (
                receive_sequence > 0 and previous_sequence > 0
                and receive_sequence > previous_sequence
            )
            sequence_regressed = (
                receive_sequence > 0 and previous_sequence > 0
                and receive_sequence <= previous_sequence
            )
            if receive_clock_regressed or duplicate_receive_clock or sequence_regressed:
                self.invalidate_book(symbol)
                return self._reject_book(
                    "out_of_order_book", "NON_INCREASING_RECEIVE_TIMESTAMP_OR_SEQUENCE"
                )

        book = {
            "symbol": symbol,
            "bids": bids,
            "asks": asks,
            "timestamp": event_time,
            "received_monotonic": received,
            "quantity_unit": spec["quantity_unit"],
            "is_snapshot": True,
            "source": "FINAM_ORDER_BOOK",
        }
        try:
            state = OrderBookState.from_mapping(book)
        except (OrderFlowDataError, TypeError, ValueError):
            self.invalidate_book(symbol)
            return self._reject_book("malformed_book", "MALFORMED_NORMALIZED_BOOK")

        if previous is not None:
            regression_sec = (previous.event_time - state.event_time).total_seconds()
            if regression_sec > _BOOK_EVENT_REORDER_TOLERANCE_SEC:
                self.invalidate_book(symbol)
                return self._reject_book(
                    "out_of_order_book", "OUT_OF_ORDER_EXCHANGE_TIMESTAMP"
                )
            if regression_sec > 0:
                # The transport parser already accepted this sub-20ms jitter.
                # Clamp the normalized shadow timestamp to preserve monotonicity.
                self._rejected["tolerated_book_timestamp_regression"] += 1
                book["timestamp"] = previous.event_time
                try:
                    state = OrderBookState.from_mapping(book)
                except (OrderFlowDataError, TypeError, ValueError):
                    self.invalidate_book(symbol)
                    return self._reject_book("malformed_book", "MALFORMED_CLAMPED_BOOK")

        if not state.valid:
            self.invalidate_book(symbol)
            return self._reject_book("malformed_book", "EMPTY_OR_CROSSED_NORMALIZED_BOOK")
        self._last_book_order[symbol] = (received, receive_sequence)
        if previous is not None:
            self._previous_books[symbol] = previous
        self._books[symbol] = state
        result = self.snapshot(symbol, now_monotonic=received)
        if result is None:
            self._last_rejection_reason = "ORDER_FLOW_SNAPSHOT_UNAVAILABLE"
        return result

    def ingest_trade(self, event: Mapping[str, Any]) -> OrderFlowSnapshot | None:
        if not isinstance(event, Mapping):
            self._rejected["malformed_trade"] += 1
            return None
        symbol = str(event.get("symbol") or event.get("ticker") or event.get("security_code") or "").strip().upper()
        spec = self._units.get(symbol)
        if spec is None or spec.get("trade_size_multiplier") is None:
            self._rejected["unconfigured_trade_unit"] += 1
            return None
        try:
            received = float(event.get("received_monotonic"))
        except (TypeError, ValueError, OverflowError):
            received = float("nan")
        if not isfinite(received) or received <= 0:
            self._rejected["invalid_receive_timestamp"] += 1
            return None
        try:
            receive_sequence = self._receive_sequence(event)
        except ValueError:
            self._rejected["invalid_receive_sequence"] += 1
            return None
        try:
            event_time = self._event_time(event.get("timestamp"))
            raw_size = event.get("size")
            if raw_size is None:
                raw_size = event.get("quantity")
            raw_quantity = Decimal(str(raw_size))
            if not raw_quantity.is_finite() or raw_quantity <= 0 or raw_quantity != raw_quantity.to_integral_value():
                raise ValueError("Finam futures trade size must be a positive whole number")
            quantity = raw_quantity * spec["trade_size_multiplier"]
            if (
                spec["trade_quantity_unit"] == "CONTRACTS"
                and quantity != quantity.to_integral_value()
            ):
                raise ValueError("calibrated trade size does not produce whole contracts")
            trade = TradePrint.from_mapping({
                "symbol": symbol,
                "price": event.get("price"),
                "quantity": str(quantity),
                "side": event.get("side"),
                "trade_id": event.get("trade_id"),
                "timestamp": event_time,
                "received_monotonic": received,
                "source": "FINAM_INSTRUMENT_TRADES",
            })
        except (OrderFlowDataError, TypeError, ValueError, ArithmeticError):
            self._rejected["malformed_trade"] += 1
            return None
        recent_trades = self._trades[symbol]
        last_received = self._last_trade_received.get(symbol)
        last_event_time = self._last_trade_event_time.get(symbol)
        seen_ids = self._trade_id_sets[symbol]
        # Compare against a durable in-memory watermark, not only the current
        # rolling buffer: clearing a broken tape must not erase sequence history.
        previous_receive_sequence = self._last_trade_sequence.get(symbol, 0)
        receive_clock_regressed = (
            last_received is not None and trade.received_monotonic < last_received
        )
        duplicate_receive_clock = (
            last_received is not None
            and trade.received_monotonic == last_received
            and not (
                receive_sequence > 0 and previous_receive_sequence > 0
                and receive_sequence > previous_receive_sequence
            )
        )
        sequence_regressed = (
            receive_sequence > 0 and previous_receive_sequence > 0
            and receive_sequence <= previous_receive_sequence
        )
        # A repeated provider trade ID is a duplicate delivery, not proof that
        # the accepted tape is out of order. Reject only that print and preserve
        # the valid rolling window used by Order Flow.
        if trade.trade_id is not None and trade.trade_id in seen_ids:
            self._rejected["duplicate_trade_id"] += 1
            self._rejected["out_of_order_or_duplicate_trade"] += 1
            return None
        if (
            receive_clock_regressed or duplicate_receive_clock or sequence_regressed
            or (last_event_time is not None and trade.event_time < last_event_time)
        ):
            recent_trades.clear()
            self._rejected["out_of_order_trade"] += 1
            self._rejected["out_of_order_or_duplicate_trade"] += 1
            return None
        recent_trades.append(trade)
        self._last_trade_received[symbol] = trade.received_monotonic
        self._last_trade_sequence[symbol] = receive_sequence
        self._last_trade_event_time[symbol] = trade.event_time
        if trade.trade_id is not None:
            id_buffer = self._trade_ids[symbol]
            id_set = self._trade_id_sets[symbol]
            if len(id_buffer) == id_buffer.maxlen:
                expired_id = id_buffer[0]
                id_buffer.popleft()
                id_set.discard(expired_id)
            id_buffer.append(trade.trade_id)
            id_set.add(trade.trade_id)
        return self.snapshot(symbol, now_monotonic=received)

    def latest_book(self, symbol: str) -> OrderBookState | None:
        """Return the latest normalized immutable book for diagnostics/PAPER checks."""
        key = str(symbol or "").strip().upper()
        return self._books.get(key)

    def snapshot(self, symbol: str, *, now_monotonic: float | None = None) -> OrderFlowSnapshot | None:
        key = str(symbol or "").strip().upper()
        book = self._books.get(key)
        spec = self._units.get(key)
        if book is None or spec is None:
            return None
        now = time.monotonic() if now_monotonic is None else now_monotonic
        try:
            now = float(now)
        except (TypeError, ValueError, OverflowError):
            self._rejected["invalid_snapshot_clock"] += 1
            return None
        if not isfinite(now) or now <= 0:
            self._rejected["invalid_snapshot_clock"] += 1
            return None
        return build_order_flow_snapshot(
            book,
            tuple(self._trades[key]),
            previous_book=self._previous_books.get(key),
            price_tick=spec.get("price_tick"),
            price_tick_bands=spec.get("price_tick_bands"),
            now_monotonic=now,
            max_book_age_sec=self._max_book_age,
            max_trade_age_sec=self._max_trade_age,
            trade_quantity_unit=spec.get("trade_quantity_unit", "UNKNOWN"),
        )

    def diagnostics(self) -> dict[str, Any]:
        return {
            "configured_symbols": len(self._units),
            "unit_profiles": {
                symbol: {
                    "book_quantity_unit": spec["quantity_unit"],
                    "trade_quantity_unit": spec["trade_quantity_unit"],
                }
                for symbol, spec in self._units.items()
            },
            "active_books": len(self._books),
            "buffered_trades": sum(len(items) for items in self._trades.values()),
            "last_rejection_reason": self._last_rejection_reason,
            "rejected": dict(self._rejected),
        }
