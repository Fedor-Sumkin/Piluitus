"""Deterministic futures price, PnL and margin calculations."""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from typing import Literal

from futures.contracts import FuturesContractSpec, as_decimal


PAPER_ACCOUNT_CURRENCY = "RUB"


class FuturesEconomicsError(ValueError):
    """Raised when a calculation lacks verified contract facts."""


def round_to_tick(
    price: Decimal | str | int | float,
    tick_size: Decimal,
    *,
    direction: Literal["nearest", "down", "up"] = "nearest",
) -> Decimal:
    """Round a price to a valid tick; down/up are numeric, not side-relative."""
    value = Decimal(str(price))
    tick = as_decimal(tick_size, field_name="tick_size")
    if not value.is_finite() or value <= 0:
        raise FuturesEconomicsError("price must be finite and greater than zero")
    rounding = {
        "nearest": ROUND_HALF_UP,
        "down": ROUND_FLOOR,
        "up": ROUND_CEILING,
    }.get(direction)
    if rounding is None:
        raise FuturesEconomicsError("direction must be nearest, down or up")
    ticks = (value / tick).quantize(Decimal("1"), rounding=rounding)
    return ticks * tick


def calculate_gross_pnl(
    spec: FuturesContractSpec,
    entry_price: Decimal | str | int | float,
    exit_price: Decimal | str | int | float,
    quantity: int,
    side: Literal["BUY", "SELL"],
) -> Decimal:
    """Calculate gross PnL from verified tick value; fees/slippage are excluded."""
    if not spec.has_complete_pnl_spec:
        raise FuturesEconomicsError(
            f"{spec.symbol}: verified price_cost/tick_value is missing; PnL calculation is blocked"
        )
    spec.validate_quantity(quantity)
    entry = Decimal(str(entry_price))
    exit_ = Decimal(str(exit_price))
    if not entry.is_finite() or not exit_.is_finite() or entry <= 0 or exit_ <= 0:
        raise FuturesEconomicsError("entry and exit prices must be finite and positive")
    if side not in {"BUY", "SELL"}:
        raise FuturesEconomicsError("side must be BUY or SELL")
    entry_tick = spec.price_tick_for(entry)
    exit_tick = spec.price_tick_for(exit_)
    # A position average is a weighted mean of multiple tick-aligned fills and
    # need not itself lie on the exchange tick grid. It must remain inside a
    # verified contract price band; an executable exit quote must be tick-aligned.
    if entry_tick is None:
        raise FuturesEconomicsError("entry price is outside verified price tick bands")
    if exit_tick is None or exit_ % exit_tick != 0:
        raise FuturesEconomicsError("exit price is not aligned to a verified price tick")
    signed_change = exit_ - entry
    if side == "SELL":
        signed_change = -signed_change
    if spec.has_verified_price_cost:
        return signed_change * spec.price_cost * quantity
    if spec.price_tick_bands:
        raise FuturesEconomicsError("variable tick bands require verified price_cost for PnL")
    signed_ticks = signed_change / spec.price_tick
    return signed_ticks * spec.tick_value * quantity


def calculate_required_margin(
    spec: FuturesContractSpec,
    quantity: int,
    side: Literal["BUY", "SELL"],
) -> Decimal:
    """Return initial margin using the account-specific per-contract margin."""
    spec.validate_quantity(quantity)
    if side == "BUY":
        margin = spec.initial_margin_long
    elif side == "SELL":
        margin = spec.initial_margin_short
    else:
        raise FuturesEconomicsError("side must be BUY or SELL")
    if margin is None:
        raise FuturesEconomicsError(
            f"{spec.symbol}: verified {side.lower()} initial margin is missing"
        )
    return margin * quantity


def validate_contract_for_entry(
    spec: FuturesContractSpec,
    *,
    today: date,
    no_new_entries_before_expiry_days: int = 5,
) -> tuple[bool, str]:
    """Fail closed on non-tradable, incomplete or near-expiry contracts."""
    if not isinstance(today, date) or isinstance(today, datetime):
        return False, "INVALID_EXPIRY_VALIDATION_DATE"
    if (
        isinstance(no_new_entries_before_expiry_days, bool)
        or not isinstance(no_new_entries_before_expiry_days, int)
        or no_new_entries_before_expiry_days < 0
    ):
        return False, "INVALID_EXPIRY_BUFFER"
    if spec.currency != PAPER_ACCOUNT_CURRENCY:
        return False, "CONTRACT_CURRENCY_UNSUPPORTED_FOR_RUB_ACCOUNT"
    if not spec.is_tradable:
        return False, "CONTRACT_NOT_TRADABLE"
    if not spec.is_perpetual:
        if spec.expiration_date is None:
            return False, "CONTRACT_EXPIRY_UNCONFIRMED"
        if spec.expiration_date < today:
            return False, "CONTRACT_EXPIRED"
        if spec.last_trade_date is not None and spec.last_trade_date < today:
            return False, "CONTRACT_LAST_TRADE_DATE_PASSED"
        if no_new_entries_before_expiry_days < 0:
            return False, "INVALID_EXPIRY_BUFFER"
        # Finam provides expiration_date consistently but may omit a separate
        # last_trade_date. Use expiry as the conservative entry cutoff without
        # fabricating a last-trading date; the configured buffer remains active.
        cutoff_date = spec.last_trade_date or spec.expiration_date
        days_left = (cutoff_date - today).days
        if days_left <= no_new_entries_before_expiry_days:
            return False, "CONTRACT_NEAR_EXPIRY"
    if not spec.has_complete_pnl_spec:
        return False, "CONTRACT_TICK_VALUE_UNCONFIRMED"
    if not spec.has_margin_spec:
        return False, "CONTRACT_MARGIN_UNCONFIRMED"
    return True, "OK"
