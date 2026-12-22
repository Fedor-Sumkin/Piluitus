"""Deterministic conservative futures PAPER fill simulation.

This module never connects to a broker. Marketable orders consume only the
provided reconstructed depth snapshot. Passive fills require explicit traded
volume and queue-ahead evidence; elapsed time alone never creates a fill.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_CEILING
from math import isfinite
from typing import Literal

from futures.contracts import FuturesContractSpec
from futures.order_flow import BookLevel, OrderBookState


class FuturesPaperExecutionError(ValueError):
    """Raised when an execution request or market snapshot is unsafe."""


def _decimal(value: Decimal | str | int | float, name: str, *, non_negative: bool = False) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise FuturesPaperExecutionError(f"{name} must be numeric") from None
    if not result.is_finite() or (result < 0 if non_negative else result <= 0):
        qualifier = "non-negative" if non_negative else "positive"
        raise FuturesPaperExecutionError(f"{name} must be finite and {qualifier}")
    return result


@dataclass(frozen=True, slots=True)
class FuturesPaperFill:
    quantity: int
    price: Decimal
    fee: Decimal
    source: str
    exchange_fee: Decimal | None = None
    broker_commission: Decimal | None = None


@dataclass(frozen=True, slots=True)
class FuturesPaperExecutionReport:
    symbol: str
    side: str
    requested_quantity: int
    filled_quantity: int
    remaining_quantity: int
    status: str
    average_price: Decimal | None
    total_fee: Decimal
    fills: tuple[FuturesPaperFill, ...]
    latency_ms: Decimal
    adverse_selection_ticks: Decimal
    reason: str
    slippage_ticks: Decimal = Decimal("0")
    configured_latency_ms: Decimal | None = None


def _validate_request(
    spec: FuturesContractSpec,
    book: OrderBookState,
    side: str,
    quantity: int,
    latency_ms: Decimal | str | int | float,
    adverse_selection_ticks: Decimal | str | int | float,
    slippage_ticks: Decimal | str | int | float,
    now_monotonic: float,
    max_book_age_sec: float,
) -> tuple[Decimal, Decimal, Decimal]:
    if side not in {"BUY", "SELL"}:
        raise FuturesPaperExecutionError("side must be BUY or SELL")
    if not isinstance(spec, FuturesContractSpec):
        raise FuturesPaperExecutionError("spec must be a validated FuturesContractSpec")
    if not isinstance(book, OrderBookState):
        raise FuturesPaperExecutionError("book must be a reconstructed OrderBookState")
    if not isinstance(book.is_snapshot, bool):
        raise FuturesPaperExecutionError("book snapshot flag must be boolean")
    if not isinstance(book.symbol, str) or not book.symbol.strip():
        raise FuturesPaperExecutionError("book symbol must be a non-empty string")
    if not isinstance(book.quantity_unit, str):
        raise FuturesPaperExecutionError("book quantity unit must be explicit")
    spec.validate_quantity(quantity)
    if book.symbol != spec.symbol:
        raise FuturesPaperExecutionError("book and contract symbols do not match")
    if book.quantity_unit != "CONTRACTS":
        raise FuturesPaperExecutionError("book quantity unit must be CONTRACTS; convert lots explicitly upstream")
    if not book.is_snapshot:
        raise FuturesPaperExecutionError("a valid reconstructed book snapshot is required")
    if (
        not isinstance(book.bids, (tuple, list))
        or not isinstance(book.asks, (tuple, list))
        or not book.bids or not book.asks
    ):
        raise FuturesPaperExecutionError("a valid reconstructed book snapshot is required")
    if any(not isinstance(level, BookLevel) for level in (*book.bids, *book.asks)):
        raise FuturesPaperExecutionError("book depth contains an invalid level")
    if any(isinstance(value, bool) for value in (now_monotonic, max_book_age_sec, book.received_monotonic)):
        raise FuturesPaperExecutionError("book snapshot clock values must be numeric, not boolean")
    normalized_levels: list[tuple[Decimal, Decimal]] = []
    try:
        now_value = float(now_monotonic)
        max_book_age = float(max_book_age_sec)
        book_received = float(book.received_monotonic)
    except (TypeError, ValueError, OverflowError):
        now_value = float("nan")
        max_book_age = float("nan")
        book_received = float("nan")
    if (
        not isfinite(now_value) or now_value < 0
        or not isfinite(max_book_age) or max_book_age <= 0
        or not isfinite(book_received) or book_received <= 0
        or now_value < book_received
        or now_value - book_received > max_book_age
    ):
        raise FuturesPaperExecutionError("book snapshot is stale or receive time is invalid")
    for level in (*book.bids, *book.asks):
        if isinstance(level.price, bool) or not isinstance(level.price, (Decimal, int, float)):
            raise FuturesPaperExecutionError("book level price must be numeric")
        if isinstance(level.quantity, bool) or not isinstance(level.quantity, (Decimal, int, float)):
            raise FuturesPaperExecutionError("book depth quantity must be numeric")
        price = _decimal(level.price, "book level price")
        level_quantity = _decimal(level.quantity, "book depth quantity")
        tick = spec.price_tick_for(price)
        if tick is None:
            raise FuturesPaperExecutionError("book price is outside verified price tick bands")
        if price % tick != 0:
            raise FuturesPaperExecutionError("book contains prices not aligned to price tick for their band")
        if level_quantity != level_quantity.to_integral_value():
            raise FuturesPaperExecutionError("book depth must use whole contract quantities")
        normalized_levels.append((price, level_quantity))
    bid_levels = normalized_levels[:len(book.bids)]
    ask_levels = normalized_levels[len(book.bids):]
    if not bid_levels or not ask_levels or bid_levels[0][0] >= ask_levels[0][0]:
        raise FuturesPaperExecutionError("a valid reconstructed book snapshot is required")
    if tuple(sorted((x.price for x in book.bids), reverse=True)) != tuple(x.price for x in book.bids):
        raise FuturesPaperExecutionError("bid depth is not sorted best-to-worst")
    if tuple(sorted(x.price for x in book.asks)) != tuple(x.price for x in book.asks):
        raise FuturesPaperExecutionError("ask depth is not sorted best-to-worst")

    latency = _decimal(latency_ms, "latency_ms", non_negative=True)
    adverse = _decimal(adverse_selection_ticks, "adverse_selection_ticks", non_negative=True)
    slippage = _decimal(slippage_ticks, "slippage_ticks", non_negative=True)
    if adverse != adverse.to_integral_value():
        raise FuturesPaperExecutionError("adverse_selection_ticks must be a whole number of ticks")
    # A fractional forecast cannot produce an off-grid exchange fill. Round
    # it up so the simulated fill is at least as adverse as the risk estimate.
    slippage = slippage.to_integral_value(rounding=ROUND_CEILING)
    return latency, adverse, slippage


def _report(
    spec: FuturesContractSpec,
    side: str,
    requested: int,
    fills: list[FuturesPaperFill],
    latency: Decimal,
    adverse: Decimal,
    slippage: Decimal,
    reason: str,
    configured_latency: Decimal | None = None,
) -> FuturesPaperExecutionReport:
    filled = sum(x.quantity for x in fills)
    remaining = requested - filled
    notional = sum((x.price * x.quantity for x in fills), Decimal(0))
    average = notional / filled if filled else None
    total_fee = sum((x.fee for x in fills), Decimal(0))
    return FuturesPaperExecutionReport(
        symbol=spec.symbol, side=side, requested_quantity=requested,
        filled_quantity=filled, remaining_quantity=remaining,
        status="FILLED" if remaining == 0 else "PARTIAL" if filled else "UNFILLED",
        average_price=average, total_fee=total_fee, fills=tuple(fills),
        latency_ms=latency, adverse_selection_ticks=adverse,
        slippage_ticks=slippage, reason=reason,
        configured_latency_ms=(
            configured_latency if configured_latency is not None else latency
        ),
    )


def simulate_futures_market_order(
    *,
    spec: FuturesContractSpec,
    book: OrderBookState,
    side: Literal["BUY", "SELL"],
    quantity: int,
    fee_per_contract: Decimal | str | int | float,
    now_monotonic: float,
    latency_ms: Decimal | str | int | float = Decimal("0"),
    configured_latency_ms: Decimal | str | int | float | None = None,
    adverse_selection_ticks: Decimal | str | int | float = Decimal("0"),
    slippage_ticks: Decimal | str | int | float = Decimal("0"),
    max_book_age_sec: float = 1.5,
    broker_commission_rate: Decimal | str | int | float = Decimal("0"),
) -> FuturesPaperExecutionReport:
    """Sweep depth; apply fixed exchange fees and broker rate to each actual fill."""
    latency, adverse, slippage = _validate_request(spec, book, side, quantity, latency_ms, adverse_selection_ticks, slippage_ticks, now_monotonic, max_book_age_sec)
    configured_latency = (
        latency if configured_latency_ms is None
        else _decimal(configured_latency_ms, "configured_latency_ms", non_negative=True)
    )
    fee = _decimal(fee_per_contract, "fee_per_contract", non_negative=True)
    broker_rate = _decimal(broker_commission_rate, "broker_commission_rate", non_negative=True)
    if broker_rate > 1:
        raise FuturesPaperExecutionError("broker_commission_rate must be in [0, 1]")
    if broker_rate and (
        spec.currency != "RUB" or not spec.has_verified_price_cost
        or spec.price_cost is None or spec.price_cost <= 0
    ):
        raise FuturesPaperExecutionError("verified RUB price_cost is required for broker turnover commission")
    levels = book.asks if side == "BUY" else book.bids
    remaining = quantity
    fills: list[FuturesPaperFill] = []
    for level in levels:
        if remaining <= 0:
            break
        available = int(level.quantity)
        if Decimal(available) != level.quantity or available <= 0:
            raise FuturesPaperExecutionError("book depth must be whole contract quantities")
        take = min(remaining, available)
        adjusted_price = level.price
        for _ in range(int(adverse + slippage)):
            adjusted_tick = spec.price_tick_for(adjusted_price)
            if adjusted_tick is None:
                raise FuturesPaperExecutionError("execution-adjusted fill price is outside verified price tick bands")
            adjusted_price += adjusted_tick if side == "BUY" else -adjusted_tick
        final_tick = spec.price_tick_for(adjusted_price)
        if adjusted_price <= 0 or final_tick is None or adjusted_price % final_tick != 0:
            raise FuturesPaperExecutionError("execution-adjusted fill price is invalid for its price band")
        exchange_fee = fee * take
        broker_commission = (
            adjusted_price * spec.price_cost * Decimal(take) * broker_rate
            if broker_rate else Decimal(0)
        )
        fill_fee = exchange_fee + broker_commission
        fills.append(FuturesPaperFill(
            take, adjusted_price, fill_fee, "BOOK_DEPTH_WITH_EXECUTION_COSTS",
            exchange_fee=exchange_fee, broker_commission=broker_commission,
        ))
        remaining -= take
    reason = "DEPTH_EXHAUSTED" if remaining else "DEPTH_FILLED"
    return _report(
        spec, side, quantity, fills, latency, adverse, slippage, reason,
        configured_latency=configured_latency,
    )


def simulate_futures_passive_limit_fill(
    *,
    spec: FuturesContractSpec,
    book: OrderBookState,
    side: Literal["BUY", "SELL"],
    quantity: int,
    limit_price: Decimal | str | int | float,
    queue_ahead: Decimal | str | int | float,
    traded_volume_at_price: Decimal | str | int | float,
    fee_per_contract: Decimal | str | int | float,
    now_monotonic: float,
    latency_ms: Decimal | str | int | float = Decimal("0"),
    configured_latency_ms: Decimal | str | int | float | None = None,
    max_book_age_sec: float = 1.5,
    broker_commission_rate: Decimal | str | int | float = Decimal("0"),
) -> FuturesPaperExecutionReport:
    """Fill a resting unaddressed maker limit only from prints beyond queue ahead.

    MOEX maker fees are zero; Finam turnover commission still applies.
    The model does not assume queue cancellations.
    """
    latency, _, _ = _validate_request(spec, book, side, quantity, latency_ms, 0, 0, now_monotonic, max_book_age_sec)
    configured_latency = (
        latency if configured_latency_ms is None
        else _decimal(configured_latency_ms, "configured_latency_ms", non_negative=True)
    )
    limit = _decimal(limit_price, "limit_price")
    queue = _decimal(queue_ahead, "queue_ahead", non_negative=True)
    traded = _decimal(traded_volume_at_price, "traded_volume_at_price", non_negative=True)
    fee = _decimal(fee_per_contract, "fee_per_contract", non_negative=True)
    broker_rate = _decimal(broker_commission_rate, "broker_commission_rate", non_negative=True)
    if broker_rate > 1:
        raise FuturesPaperExecutionError("broker_commission_rate must be in [0, 1]")
    if broker_rate and (
        spec.currency != "RUB" or not spec.has_verified_price_cost
        or spec.price_cost is None or spec.price_cost <= 0
    ):
        raise FuturesPaperExecutionError("verified RUB price_cost is required for broker turnover commission")
    limit_tick = spec.price_tick_for(limit)
    if limit_tick is None:
        raise FuturesPaperExecutionError("limit_price is outside verified price tick bands")
    if limit % limit_tick != 0:
        raise FuturesPaperExecutionError("limit_price is not tick aligned for its price band")
    same_side = book.bids if side == "BUY" else book.asks
    level = next((x for x in same_side if x.price == limit), None)
    if level is None:
        raise FuturesPaperExecutionError("limit price is not present in the supplied book")
    if (side == "BUY" and limit >= book.asks[0].price) or (side == "SELL" and limit <= book.bids[0].price):
        raise FuturesPaperExecutionError("marketable limit orders must use the depth-sweep simulator")
    if queue != queue.to_integral_value() or traded != traded.to_integral_value():
        raise FuturesPaperExecutionError("queue and traded volume must be whole contract quantities")
    fillable = max(Decimal(0), traded - queue)
    filled = min(quantity, int(fillable))
    # Resting unaddressed maker fills have zero MOEX transaction fee.
    # Finam turnover commission still applies to every actual fill.
    exchange_fee = Decimal("0")
    broker_commission = (
        limit * spec.price_cost * Decimal(filled) * broker_rate
        if filled and broker_rate else Decimal(0)
    )
    total_fill_fee = exchange_fee + broker_commission
    fills = [FuturesPaperFill(
        filled, limit, total_fill_fee, "TRADE_VOLUME_AFTER_QUEUE_MAKER",
        exchange_fee=exchange_fee, broker_commission=broker_commission,
    )] if filled else []
    reason = "QUEUE_CLEARED_AND_FILLED" if filled == quantity else "QUEUE_NOT_CLEARED_OR_PARTIAL"
    return _report(
        spec, side, quantity, fills, latency, Decimal(0), Decimal(0), reason,
        configured_latency=configured_latency,
    )
