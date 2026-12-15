"""Strict adapter from Finam REST futures metadata to the domain model.

The adapter derives monetary tick value only from Finam's documented price_cost
coefficient. A contract can be discovered without being approved for trading.
"""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from futures.contracts import FuturesContractSpec


def _mapping(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _finite_decimal(value: Any) -> Decimal | None:
    """Parse Finam decimal/Quotation values without losing fractional nanos."""
    if isinstance(value, dict):
        if "value" in value:
            value = value.get("value")
        elif "units" in value:
            try:
                value = Decimal(str(value.get("units") or "0")) + (
                    Decimal(str(value.get("nanos") or 0)) / Decimal("1000000000")
                )
            except (InvalidOperation, TypeError, ValueError):
                return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return result if result.is_finite() else None


def _decimal(value: Any) -> Decimal | None:
    result = _finite_decimal(value)
    return result if result is not None and result > 0 else None


def _date(value: Any) -> date | None:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, dict):
        try:
            year = int(value.get("year") or 0)
            month = int(value.get("month") or 0)
            day = int(value.get("day") or 0)
            return date(year, month, day) if year and month and day else None
        except (TypeError, ValueError, OverflowError):
            return None
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        return date.fromisoformat(raw[:10])
    except ValueError:
        return None


def _explicit_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, Decimal)) and value in (0, 1):
        return bool(value)
    normalized = str(value or "").strip().lower()
    return normalized in {"1", "true", "yes", "on", "enabled"}


def _positive_integer(value: Any) -> int | None:
    try:
        parsed = Decimal(str(value))
        if not parsed.is_finite() or parsed <= 0 or parsed != parsed.to_integral_value():
            return None
        return int(parsed)
    except (InvalidOperation, TypeError, ValueError, OverflowError):
        return None


def _price_tick_and_bands(
    asset: dict[str, Any],
) -> tuple[Decimal | None, tuple[Any, ...]]:
    """Read Finam's fixed tick or its explicitly documented two-tier PriceStep."""
    from futures.contracts import PriceTickBand

    raw_step = asset.get("min_step")
    decimals = asset.get("decimals")
    try:
        step_units = Decimal(str(raw_step))
        precision = int(decimals)
        if not step_units.is_finite() or precision < 0 or precision > 12:
            return None, ()
        if step_units > 0:
            return step_units / (Decimal(10) ** precision), ()
        if step_units != 0:
            return None, ()
    except (InvalidOperation, TypeError, ValueError, OverflowError):
        return None, ()

    # Finam documents PriceStep as mandatory when min_step == 0. Its
    # threshold belongs to the upper band (step_from_threshold).
    price_step = _mapping(asset.get("price_step"))
    low_step = _decimal(price_step.get("step"))
    threshold = _finite_decimal(price_step.get("threshold_price"))
    high_step = _decimal(price_step.get("step_from_threshold"))
    if threshold is None:
        return None, ()
    if (
        low_step is None or high_step is None
        or not threshold.is_finite()
    ):
        return None, ()
    try:
        bands = (
            PriceTickBand(None, threshold, low_step),
            PriceTickBand(threshold, None, high_step),
        )
    except (TypeError, ValueError):
        return None, ()
    return low_step, bands



def _same_monetary_value(left: Any, right: Any) -> bool:
    """Compare provider decimals while ignoring insignificant representation noise."""
    left_value = _finite_decimal(left)
    right_value = _finite_decimal(right)
    if left_value is None or right_value is None:
        return False
    tolerance = max(
        Decimal("1e-14"),
        max(abs(left_value), abs(right_value)) * Decimal("1e-14"),
    )
    return abs(left_value - right_value) <= tolerance


def tick_value_sources_conflict(
    finam_tick_value: Decimal | None,
    iss_tick_value: Decimal | None,
    reference_tick_value: Decimal | None,
    *,
    variable_tick: bool = False,
) -> bool:
    """Detect material disagreement between independent monetary tick values."""
    if variable_tick:
        return False
    authoritative = [
        value for value in (iss_tick_value, reference_tick_value)
        if value is not None
    ]
    if len(authoritative) == 2 and not _same_monetary_value(
        authoritative[0], authoritative[1]
    ):
        return True
    return bool(
        finam_tick_value is not None
        and authoritative
        and not _same_monetary_value(finam_tick_value, authoritative[0])
    )

def parse_finam_futures_contract(
    asset: dict[str, Any], params: dict[str, Any]
) -> FuturesContractSpec | None:
    """Parse one Finam asset + account-specific params; return None if not a future."""
    kind = str(asset.get("type") or "").strip().upper()
    if "FUTURE" not in kind:
        return None

    ticker = str(asset.get("ticker") or "").strip().upper()
    mic = str(asset.get("mic") or "").strip().upper()
    raw_symbol = str(asset.get("symbol") or "").strip().upper()
    if not mic or any(character.isspace() for character in mic):
        return None
    if raw_symbol:
        if raw_symbol.count("@") > 1 or any(character.isspace() for character in raw_symbol):
            return None
        if "@" in raw_symbol:
            symbol_root, symbol_mic = raw_symbol.split("@", 1)
            if not symbol_root or not symbol_mic or symbol_mic != mic:
                return None
        else:
            symbol_root = raw_symbol
        if ticker and symbol_root != ticker:
            return None
        symbol = f"{symbol_root}@{mic}"
    else:
        if not ticker or "@" in ticker or any(character.isspace() for character in ticker):
            return None
        symbol = f"{ticker}@{mic}"

    details = _mapping(asset.get("future_details"))
    price_tick, price_tick_bands = _price_tick_and_bands(asset)
    if price_tick is None:
        return None

    expiration = _date(details.get("expiration_date")) or _date(asset.get("expiration_date"))
    last_trade = (
        _date(details.get("last_trade_date"))
        or _date(details.get("trade_last_day"))
        or _date(asset.get("last_trade_date"))
    )
    contract_size = _decimal(details.get("contract_size"))
    price_cost = _decimal(asset.get("price_cost"))
    long_margin_raw = _mapping(params.get("long_initial_margin"))
    short_margin_raw = _mapping(params.get("short_initial_margin"))
    long_margin = _decimal(long_margin_raw)
    short_margin = _decimal(short_margin_raw)
    quantity_step = _positive_integer(params.get("trade_lot_size"))
    if quantity_step is None:
        return None
    currency = str(
        asset.get("quote_currency")
        or _mapping(params.get("long_initial_margin")).get("currency_code")
        or ""
    ).strip().upper()
    if not currency:
        return None
    # Finam Money values must be expressed in the quote currency used for PnL.
    for margin_raw in (long_margin_raw, short_margin_raw):
        margin_currency = str(margin_raw.get("currency_code") or "").strip().upper()
        if margin_raw and margin_currency != currency:
            return None

    return FuturesContractSpec(
        symbol=symbol,
        exchange=mic or "UNKNOWN",
        currency=currency,
        price_tick=price_tick,
        # Finam GetAsset does not document a monetary tick-value field.
        # Do not derive it from contract_size: payoff conventions vary.
        tick_value=(price_tick * price_cost if price_cost is not None else None),
        contract_size=contract_size,
        quantity_step=quantity_step,
        minimum_quantity=quantity_step,
        initial_margin_long=long_margin,
        initial_margin_short=short_margin,
        expiration_date=expiration,
        last_trade_date=last_trade,
        is_tradable=_explicit_bool(params.get("is_tradable", params.get("tradeable", False))),
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
        tick_value_source=(
            "FINAM_GET_ASSET_PRICE_COST" if price_cost is not None else "unconfirmed"
        ),
        price_tick_bands=price_tick_bands,
        price_cost=price_cost,
        price_cost_source=(
            "FINAM_GET_ASSET_PRICE_COST" if price_cost is not None else "unknown"
        ),
    )
