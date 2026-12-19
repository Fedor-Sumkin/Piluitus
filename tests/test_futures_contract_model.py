from datetime import date, datetime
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
        exchange="RTSX",
        currency="RUB",
        price_tick=Decimal("1"),
        tick_value=Decimal("1"),
        tick_value_source="FINAM_GET_ASSET_PRICE_COST",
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


def test_pnl_accepts_weighted_average_entry_between_exchange_ticks():
    spec = make_spec(price_tick=Decimal("1"), tick_value=Decimal("10"))
    # Two fills at 101 and 102 can produce a 101.5 average entry.
    assert calculate_gross_pnl(spec, "101.5", "105", 2, "BUY") == Decimal("70")
    assert calculate_gross_pnl(spec, "101.5", "100", 2, "BUY") == Decimal("-30")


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
        make_spec(last_trade_date=None, expiration_date=None), today=date(2026, 12, 7)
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



def test_pnl_uses_finam_price_cost_and_supports_variable_tick_bands():
    from futures.contracts import PriceTickBand

    spec = make_spec(
        tick_value=None,
        price_cost=Decimal("10"),
        price_cost_source="FINAM_OFFICIAL",
        price_tick=Decimal("0.01"),
        price_tick_bands=(
            PriceTickBand(None, Decimal("100"), Decimal("0.01")),
            PriceTickBand(Decimal("100"), None, Decimal("0.05")),
        ),
    )
    assert spec.tick_value_for("99.99") == Decimal("0.10")
    assert spec.tick_value_for("100") == Decimal("0.50")
    assert calculate_gross_pnl(spec, "99.99", "100.05", 2, "BUY") == Decimal("1.20")


def test_pnl_rejects_price_not_aligned_to_its_dynamic_tick_band():
    from futures.contracts import PriceTickBand

    spec = make_spec(
        tick_value=None,
        price_cost=Decimal("10"),
        price_cost_source="FINAM_OFFICIAL",
        price_tick=Decimal("0.01"),
        price_tick_bands=(
            PriceTickBand(None, Decimal("100"), Decimal("0.01")),
            PriceTickBand(Decimal("100"), None, Decimal("0.05")),
        ),
    )
    with pytest.raises(FuturesEconomicsError, match="exit price"):
        calculate_gross_pnl(spec, "99.99", "100.01", 1, "BUY")



@pytest.mark.parametrize("field,value", [
    ("is_tradable", "true"),
    ("is_tradable", 1),
    ("is_perpetual", "false"),
    ("is_perpetual", 0),
])
def test_contract_rejects_non_boolean_trading_flags(field, value):
    with pytest.raises(ValueError, match=f"{field} must be boolean"):
        make_spec(**{field: value})


@pytest.mark.parametrize("field,value", [
    ("expiration_date", "2027-03-18"),
    ("last_trade_date", datetime(2027, 3, 18)),
])
def test_contract_rejects_non_date_expiry_metadata(field, value):
    from datetime import datetime
    with pytest.raises(ValueError, match=f"{field} must be a date"):
        make_spec(**{field: value})


@pytest.mark.parametrize("source", ["unknown", "unconfirmed", "none", "n/a", ""])
def test_unverified_tick_value_source_is_preserved_but_not_usable(source):
    spec = make_spec(tick_value_source=source)
    assert spec.tick_value is not None
    assert spec.has_complete_pnl_spec is False
    assert spec.tick_value_for("92000") is None
    with pytest.raises(FuturesEconomicsError, match="verified price_cost/tick_value"):
        calculate_gross_pnl(spec, "92000", "92001", 1, "BUY")


def test_unverified_price_cost_source_is_preserved_but_not_usable():
    spec = make_spec(
        tick_value=None, price_cost=Decimal("10"), price_cost_source="n/a"
    )
    assert spec.has_verified_price_cost is False
    assert spec.has_complete_pnl_spec is False
    assert spec.tick_value_for("92000") is None


@pytest.mark.parametrize("buffer", [True, False, -1, 1.5, "5", None])
def test_entry_validation_rejects_invalid_expiry_buffer_types(buffer):
    assert validate_contract_for_entry(
        make_spec(), today=date(2026, 12, 7),
        no_new_entries_before_expiry_days=buffer,
    ) == (False, "INVALID_EXPIRY_BUFFER")


@pytest.mark.parametrize("today", [datetime(2026, 12, 7), "2026-12-07", None])
def test_entry_validation_rejects_invalid_today_type(today):
    assert validate_contract_for_entry(
        make_spec(), today=today,
    ) == (False, "INVALID_EXPIRY_VALIDATION_DATE")


def test_entry_validation_accepts_zero_expiry_buffer():
    assert validate_contract_for_entry(
        make_spec(), today=date(2027, 3, 17),
        no_new_entries_before_expiry_days=0,
    ) == (True, "OK")
