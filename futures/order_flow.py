"""Provider-neutral futures order-flow calculations.

This module is deliberately pure: it consumes normalized market events and does
not subscribe to feeds, make trading decisions, or route orders. Quantities keep
their provider-declared unit; callers must not mix lots and contracts.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from math import isfinite
from typing import Any, Iterable, Mapping

from futures.contracts import PriceTickBand


class OrderFlowDataError(ValueError):
    """Raised when market data cannot be interpreted without guessing."""


def _dec(value: Any, field: str, *, allow_zero: bool = True) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise OrderFlowDataError(f"{field} is not numeric") from None
    if not result.is_finite() or result < 0 or (not allow_zero and result == 0):
        raise OrderFlowDataError(f"{field} must be finite and {'non-negative' if allow_zero else 'positive'}")
    return result


def _time(value: Any) -> datetime:
    try:
        if isinstance(value, datetime):
            result = value
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            result = datetime.fromtimestamp(float(value), tz=timezone.utc)
        elif isinstance(value, str) and value.strip():
            result = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        else:
            raise OrderFlowDataError("event timestamp is missing")
    except (OverflowError, OSError, TypeError, ValueError):
        raise OrderFlowDataError("event timestamp is invalid") from None
    if result.tzinfo is None:
        result = result.replace(tzinfo=timezone.utc)
    return result.astimezone(timezone.utc)


@dataclass(frozen=True, slots=True)
class BookLevel:
    price: Decimal
    quantity: Decimal

    @classmethod
    def from_value(cls, value: Mapping[str, Any]) -> "BookLevel":
        if not isinstance(value, Mapping):
            raise OrderFlowDataError("book level must be a mapping")
        return cls(
            _dec(value.get("price"), "level.price", allow_zero=False),
            _dec(value.get("quantity", value.get("size")), "level.quantity"),
        )


@dataclass(frozen=True, slots=True)
class OrderBookState:
    symbol: str
    bids: tuple[BookLevel, ...]
    asks: tuple[BookLevel, ...]
    event_time: datetime
    received_monotonic: float
    quantity_unit: str
    is_snapshot: bool = True
    source: str = "unknown"

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "OrderBookState":
        if not isinstance(value, Mapping):
            raise OrderFlowDataError("book must be a mapping")
        is_snapshot = value.get("is_snapshot", True)
        if not isinstance(is_snapshot, bool):
            raise OrderFlowDataError("book is_snapshot must be a boolean")
        symbol = str(value.get("symbol") or value.get("ticker") or "").strip().upper()
        if not symbol:
            raise OrderFlowDataError("book symbol is missing")
        unit = str(value.get("quantity_unit") or "").strip().upper()
        if not unit:
            raise OrderFlowDataError("quantity_unit must be explicit (e.g. LOTS or CONTRACTS)")
        try:
            received_monotonic = float(value.get("received_monotonic", 0.0))
        except (TypeError, ValueError, OverflowError):
            raise OrderFlowDataError("book received_monotonic must be finite and positive") from None
        if not isfinite(received_monotonic) or received_monotonic <= 0:
            raise OrderFlowDataError("book received_monotonic must be finite and positive")
        bids_raw, asks_raw = value.get("bids"), value.get("asks")
        if not isinstance(bids_raw, (list, tuple)) or not isinstance(asks_raw, (list, tuple)):
            raise OrderFlowDataError("book bids and asks must be arrays")
        bids = tuple(sorted((BookLevel.from_value(x) for x in bids_raw), key=lambda x: x.price, reverse=True))
        asks = tuple(sorted((BookLevel.from_value(x) for x in asks_raw), key=lambda x: x.price))
        return cls(
            symbol=symbol,
            bids=bids,
            asks=asks,
            event_time=_time(value.get("timestamp") or value.get("event_time")),
            received_monotonic=received_monotonic,
            quantity_unit=unit,
            is_snapshot=is_snapshot,
            source=str(value.get("source") or "unknown"),
        )

    @property
    def valid(self) -> bool:
        return bool(
            self.bids and self.asks
            and self.bids[0].quantity > 0 and self.asks[0].quantity > 0
            and self.bids[0].price < self.asks[0].price
        )


@dataclass(frozen=True, slots=True)
class TradePrint:
    symbol: str
    price: Decimal
    quantity: Decimal
    event_time: datetime
    received_monotonic: float
    trade_id: str | None = None
    exchange_side: str | None = None
    source: str = "unknown"

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "TradePrint":
        if not isinstance(value, Mapping):
            raise OrderFlowDataError("trade must be a mapping")
        raw_symbol = value.get("symbol") or value.get("ticker")
        if not isinstance(raw_symbol, str):
            raise OrderFlowDataError("trade symbol must be a string")
        symbol = raw_symbol.strip().upper()
        if not symbol:
            raise OrderFlowDataError("trade symbol is missing")
        try:
            received_monotonic = float(value.get("received_monotonic", 0.0))
        except (TypeError, ValueError, OverflowError):
            raise OrderFlowDataError("trade received_monotonic must be finite and positive") from None
        if not isfinite(received_monotonic) or received_monotonic <= 0:
            raise OrderFlowDataError("trade received_monotonic must be finite and positive")
        raw_side = value.get("side")
        if raw_side is not None and not isinstance(raw_side, str):
            raise OrderFlowDataError("trade side must be a string")
        raw_trade_id = value.get("trade_id")
        if raw_trade_id is not None and not isinstance(raw_trade_id, str):
            raise OrderFlowDataError("trade_id must be a string")
        return cls(
            symbol=symbol,
            price=_dec(value.get("price"), "trade.price", allow_zero=False),
            quantity=_dec(value.get("quantity", value.get("size")), "trade.quantity", allow_zero=False),
            event_time=_time(value.get("timestamp") or value.get("event_time")),
            received_monotonic=received_monotonic,
            trade_id=raw_trade_id.strip() or None if raw_trade_id is not None else None,
            exchange_side=raw_side.strip().upper() or None if raw_side is not None else None,
            source=str(value.get("source") or "unknown"),
        )


@dataclass(frozen=True, slots=True)
class ClassifiedTrade:
    trade: TradePrint
    aggressor: str | None
    classification: str
    confidence: float


def classify_aggressor(
    trade: TradePrint,
    *,
    best_bid: Decimal | None,
    best_ask: Decimal | None,
    previous_trade: TradePrint | None = None,
) -> ClassifiedTrade:
    """Prefer exchange aggressor; otherwise use quote test, then tick rule.

    Ambiguous prints remain unclassified. The method never invents a BUY/SELL.
    """
    side = (trade.exchange_side or "").strip().upper()
    # Finam's protobuf enum is serialized as SIDE_BUY / SIDE_SELL.
    if side in {"BUY", "B", "BID", "BUYER", "SIDE_BUY"}:
        return ClassifiedTrade(trade, "BUY", "EXCHANGE", 1.0)
    if side in {"SELL", "S", "ASK", "SELLER", "SIDE_SELL"}:
        return ClassifiedTrade(trade, "SELL", "EXCHANGE", 1.0)
    if best_bid is not None and best_ask is not None and best_bid < best_ask:
        if trade.price >= best_ask:
            return ClassifiedTrade(trade, "BUY", "QUOTE_TEST", 0.8)
        if trade.price <= best_bid:
            return ClassifiedTrade(trade, "SELL", "QUOTE_TEST", 0.8)
    if previous_trade is not None and previous_trade.symbol == trade.symbol:
        if trade.price > previous_trade.price:
            return ClassifiedTrade(trade, "BUY", "TICK_RULE", 0.55)
        if trade.price < previous_trade.price:
            return ClassifiedTrade(trade, "SELL", "TICK_RULE", 0.55)
    return ClassifiedTrade(trade, None, "UNKNOWN", 0.0)


@dataclass(frozen=True, slots=True)
class OrderFlowSnapshot:
    symbol: str
    quantity_unit: str
    valid: bool
    reason: str
    spread: Decimal | None
    spread_ticks: Decimal | None
    microprice: Decimal | None
    queue_imbalance: float | None
    order_flow_imbalance: float | None
    buy_aggressor_quantity: Decimal
    sell_aggressor_quantity: Decimal
    unknown_aggressor_quantity: Decimal
    trade_delta: Decimal
    trade_imbalance: float | None
    classified_trade_ratio: float
    trade_data_available: bool
    trade_data_fresh: bool
    stale_trade_count: int
    book_age_sec: float
    trade_age_sec: float | None
    depth_bid: Decimal
    depth_ask: Decimal
    source: str
    trade_quantity_unit: str = "UNKNOWN"
    normalized_order_flow_imbalance: float | None = None


def _ratio(numerator: Decimal, denominator: Decimal) -> float | None:
    if denominator <= 0:
        return None
    result = float(numerator / denominator)
    return result if isfinite(result) else None


def _event_ofi(current: OrderBookState, previous: OrderBookState | None) -> float | None:
    """Best-quote OFI using the standard price/queue change signs."""
    if previous is None or not previous.valid or not current.valid:
        return None
    cb, ca = current.bids[0], current.asks[0]
    pb, pa = previous.bids[0], previous.asks[0]
    bid_flow = (
        cb.quantity if cb.price > pb.price else
        cb.quantity - pb.quantity if cb.price == pb.price else
        -pb.quantity
    )
    ask_flow = (
        -ca.quantity if ca.price < pa.price else
        pa.quantity - ca.quantity if ca.price == pa.price else
        pa.quantity
    )
    return float(bid_flow + ask_flow)


def build_order_flow_snapshot(
    book: OrderBookState | Mapping[str, Any],
    trades: Iterable[TradePrint | Mapping[str, Any]] = (),
    *,
    previous_book: OrderBookState | Mapping[str, Any] | None = None,
    previous_trade: TradePrint | Mapping[str, Any] | None = None,
    price_tick: Decimal | str | float | None = None,
    price_tick_bands: tuple[PriceTickBand, ...] | list[PriceTickBand] | None = None,
    trade_quantity_unit: str = "UNKNOWN",
    now_monotonic: float,
    max_book_age_sec: float = 1.5,
    max_trade_age_sec: float = 3.0,
    depth_levels: int = 5,
) -> OrderFlowSnapshot:
    """Build deterministic features; invalid/stale data is explicitly rejected."""
    try:
        now_value = float(now_monotonic)
        max_book_age = float(max_book_age_sec)
        max_trade_age = float(max_trade_age_sec)
    except (TypeError, ValueError, OverflowError):
        raise OrderFlowDataError("freshness clock and age limits must be finite numbers") from None
    if not isfinite(now_value) or now_value < 0:
        raise OrderFlowDataError("now_monotonic must be finite and non-negative")
    if not isfinite(max_book_age) or max_book_age <= 0:
        raise OrderFlowDataError("max_book_age_sec must be finite and positive")
    if not isfinite(max_trade_age) or max_trade_age <= 0:
        raise OrderFlowDataError("max_trade_age_sec must be finite and positive")
    now_monotonic = now_value
    max_book_age_sec = max_book_age
    max_trade_age_sec = max_trade_age
    current = book if isinstance(book, OrderBookState) else OrderBookState.from_mapping(book)
    previous = (
        previous_book if isinstance(previous_book, OrderBookState)
        else OrderBookState.from_mapping(previous_book) if previous_book is not None else None
    )
    if previous is not None and previous.quantity_unit != current.quantity_unit:
        raise OrderFlowDataError("book quantity units do not match")
    if previous is not None and previous.symbol != current.symbol:
        raise OrderFlowDataError("book symbols do not match")
    if previous_trade is not None and not isinstance(previous_trade, TradePrint):
        previous_trade = TradePrint.from_mapping(previous_trade)

    try:
        book_received = float(current.received_monotonic)
    except (TypeError, ValueError, OverflowError):
        book_received = float("nan")
    book_age = (
        now_monotonic - book_received
        if isfinite(book_received) and book_received > 0 else 0.0
    )
    book_reason = "OK"
    if not current.is_snapshot:
        book_reason = "DELTA_WITHOUT_RECONSTRUCTED_SNAPSHOT"
    elif not current.valid:
        book_reason = "EMPTY_OR_CROSSED_BOOK"
    elif not isfinite(book_received) or book_received <= 0:
        book_reason = "BOOK_RECEIVE_TIMESTAMP_INVALID"
    elif not isfinite(book_age):
        book_reason = "BOOK_RECEIVE_TIMESTAMP_INVALID"
    elif book_age < 0:
        book_reason = "BOOK_RECEIVE_TIMESTAMP_IN_FUTURE"
    elif book_age > max_book_age_sec:
        book_reason = "STALE_BOOK"

    bids, asks = current.bids[:max(1, depth_levels)], current.asks[:max(1, depth_levels)]
    depth_bid = sum((x.quantity for x in bids), Decimal(0))
    depth_ask = sum((x.quantity for x in asks), Decimal(0))
    total_depth = depth_bid + depth_ask
    queue_imbalance = _ratio(depth_bid - depth_ask, total_depth)
    spread = current.asks[0].price - current.bids[0].price if current.valid else None
    spread_ticks = None
    if spread is not None:
        bands = tuple(price_tick_bands or ())
        if bands:
            if any(not isinstance(band, PriceTickBand) for band in bands):
                raise OrderFlowDataError("price_tick_bands must contain verified PriceTickBand values")
            midpoint = (current.bids[0].price + current.asks[0].price) / Decimal("2")
            tick = next((band.tick for band in bands if band.contains(midpoint)), None)
            if tick is not None:
                spread_ticks = spread / tick
        elif price_tick is not None:
            tick = _dec(price_tick, "price_tick", allow_zero=False)
            spread_ticks = spread / tick
    microprice = None
    if current.valid:
        bid, ask = current.bids[0], current.asks[0]
        top_total = bid.quantity + ask.quantity
        if top_total > 0:
            microprice = (
                ask.price * bid.quantity + bid.price * ask.quantity
            ) / top_total

    buy = sell = unknown = Decimal(0)
    classified = total_traded = Decimal(0)
    latest_trade_mono: float | None = None
    stale_trade_count = 0
    prev = previous_trade
    if prev is not None:
        try:
            prev_received = float(prev.received_monotonic)
            prev_age = now_monotonic - prev_received
        except (TypeError, ValueError, OverflowError):
            prev_received = float("nan")
            prev_age = float("nan")
        if (
            not isfinite(prev_received) or prev_received <= 0
            or not isfinite(prev_age) or prev_age < 0 or prev_age > max_trade_age_sec
            or prev.event_time > current.event_time
        ):
            # A print newer than the quote snapshot must not seed tick-rule
            # classification against a temporally older order book.
            prev = None
    for raw in trades:
        trade = raw if isinstance(raw, TradePrint) else TradePrint.from_mapping(raw)
        if trade.symbol != current.symbol:
            continue
        try:
            trade_received = float(trade.received_monotonic)
            trade_age_now = now_monotonic - trade_received
        except (TypeError, ValueError, OverflowError):
            trade_received = float("nan")
            trade_age_now = float("nan")
        if (
            not isfinite(trade_received) or trade_received <= 0
            or not isfinite(trade_age_now) or trade_age_now < 0
            or trade_age_now > max_trade_age_sec
            or trade.event_time > current.event_time
        ):
            # Do not combine a newer trade print with an older quote snapshot.
            # The print remains buffered by the adapter and becomes eligible
            # once a subsequent book event reaches its exchange timestamp.
            stale_trade_count += 1
            continue
        total_traded += trade.quantity
        latest_trade_mono = max(latest_trade_mono or trade_received, trade_received)
        classification = classify_aggressor(
            trade,
            best_bid=current.bids[0].price if current.valid else None,
            best_ask=current.asks[0].price if current.valid else None,
            previous_trade=prev,
        )
        if classification.aggressor == "BUY":
            buy += trade.quantity
            classified += trade.quantity
        elif classification.aggressor == "SELL":
            sell += trade.quantity
            classified += trade.quantity
        else:
            unknown += trade.quantity
        prev = trade

    trade_age = (
        now_monotonic - latest_trade_mono
        if latest_trade_mono is not None else None
    )
    trade_delta = buy - sell
    trade_imbalance = _ratio(trade_delta, buy + sell)
    classified_ratio = float(classified / total_traded) if total_traded > 0 else 0.0
    valid = book_reason == "OK"
    ofi = _event_ofi(current, previous) if valid else None
    normalized_ofi = (
        ofi / float(total_depth)
        if ofi is not None and total_depth > 0
        else None
    )
    return OrderFlowSnapshot(
        symbol=current.symbol,
        quantity_unit=current.quantity_unit,
        valid=valid,
        reason=book_reason,
        spread=spread,
        spread_ticks=spread_ticks,
        microprice=microprice,
        queue_imbalance=queue_imbalance if valid else None,
        order_flow_imbalance=ofi,
        buy_aggressor_quantity=buy,
        sell_aggressor_quantity=sell,
        unknown_aggressor_quantity=unknown,
        trade_delta=trade_delta,
        trade_imbalance=trade_imbalance,
        classified_trade_ratio=classified_ratio,
        trade_data_available=latest_trade_mono is not None,
        trade_data_fresh=latest_trade_mono is not None and trade_age is not None and trade_age <= max_trade_age_sec,
        stale_trade_count=stale_trade_count,
        book_age_sec=book_age,
        trade_age_sec=trade_age,
        depth_bid=depth_bid,
        depth_ask=depth_ask,
        source=current.source,
        trade_quantity_unit=str(trade_quantity_unit or "UNKNOWN").strip().upper(),
        normalized_order_flow_imbalance=normalized_ofi,
    )
