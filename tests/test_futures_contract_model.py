from datetime import date
from decimal import Decimal

import pytest

from futures.contracts import FuturesContractSpec
from futures.economics import (
    FuturesEconomicsError,
    calculate_gross_pnl,
    calculate_required_margin,
    round_to_tick,
    validate_contract_for_entry,
)


def make_spec(**overrides):
    values = dict(
        symbol="Si-3.27",
        exchange="MOEX",
        currency="RUB",
        price_tick=Decimal("1"),
        tick_value=Decimal("1"),
        tick_value_source="MOEX_OFFICIAL_SPEC",
        contract_size=Decimal("1000"),
        quantity_step=1,
        minimum_quantity=1,
        initial_margin_long=Decimal("12000"),
        initial_margin_short=Decimal("12500"),
        expiration_date=date(2027, 3, 18),
        last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        metadata_source="FINAM_GET_ASSET",
    )
    values.update(overrides)
    return FuturesContractSpec(**values)


def test_long_and_short_pnl_use_verified_tick_value():
    spec = make_spec()
    assert calculate_gross_pnl(spec, "92000", "92005", 2, "BUY") == Decimal("10")
    assert calculate_gross_pnl(spec, "92000", "91995", 2, "SELL") == Decimal("10")
    assert calculate_gross_pnl(spec, "92000", "91995", 2, "BUY") == Decimal("-10")


def test_pnl_fails_closed_when_tick_value_is_unknown():
    spec = make_spec(tick_value=None, tick_value_source="unknown")
    with pytest.raises(FuturesEconomicsError, match="tick_value"):
        calculate_gross_pnl(spec, 92000, 92001, 1, "BUY")


def test_margin_is_side_specific_and_quantity_scaled():
    spec = make_spec()
    assert calculate_required_margin(spec, 2, "BUY") == Decimal("24000")
    assert calculate_required_margin(spec, 2, "SELL") == Decimal("25000")


def test_quantity_must_follow_contract_step():
    spec = make_spec(quantity_step=2, minimum_quantity=2)
    spec.validate_quantity(4)
    with pytest.raises(ValueError, match="quantity_step"):
        spec.validate_quantity(3)


def test_price_rounding_is_tick_aligned():
    assert round_to_tick("10.26", Decimal("0.1"), direction="down") == Decimal("10.2")
    assert round_to_tick("10.26", Decimal("0.1"), direction="up") == Decimal("10.3")


def test_entry_is_blocked_without_expiry_margin_or_tradeability():
    spec = make_spec()
    assert validate_contract_for_entry(spec, today=date(2026, 12, 7))[0]
    assert validate_contract_for_entry(
        make_spec(is_tradable=False), today=date(2026, 12, 7)
    ) == (False, "CONTRACT_NOT_TRADABLE")
    assert validate_contract_for_entry(
        make_spec(last_trade_date=None), today=date(2026, 12, 7)
    ) == (False, "CONTRACT_EXPIRY_UNCONFIRMED")
    assert validate_contract_for_entry(
        make_spec(initial_margin_long=None), today=date(2026, 12, 7)
    ) == (False, "CONTRACT_MARGIN_UNCONFIRMED")


def test_perpetual_contract_does_not_require_expiry_or_rollover_dates():
    spec = make_spec(
        expiration_date=None,
        last_trade_date=None,
        is_perpetual=True,
    )
    assert validate_contract_for_entry(spec, today=date(2026, 12, 7)) == (True, "OK")
