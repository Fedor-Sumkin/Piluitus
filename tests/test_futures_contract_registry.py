from datetime import date, datetime, timezone
from decimal import Decimal

from futures.contracts import FuturesContractSpec
from futures.contract_registry import FuturesContractRegistry
from futures.order_flow import BookLevel, OrderBookState


def _spec(**overrides):
    values = dict(
        symbol="SI-3.27@RTSX",
        exchange="RTSX",
        currency="RUB",
        price_tick=Decimal("1"),
        tick_value=Decimal("1"),
        tick_value_source="MOEX_OFFICIAL_FX_FUTURES_PARAMETERS",
        quantity_step=1,
        minimum_quantity=1,
        initial_margin_long=Decimal("12000"),
        initial_margin_short=Decimal("12500"),
        expiration_date=date(2027, 3, 18),
        last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        metadata_source="FINAM+MOEX",
    )
    values.update(overrides)
    return FuturesContractSpec(**values)


def _book(unit="CONTRACTS", received=100.0):
    return OrderBookState(
        symbol="SI-3.27@RTSX",
        bids=(BookLevel(Decimal("100000"), Decimal("5")),),
        asks=(BookLevel(Decimal("100001"), Decimal("6")),),
        event_time=datetime.now(timezone.utc),
        received_monotonic=received,
        quantity_unit=unit,
        is_snapshot=True,
        source="FINAM_ORDER_BOOK",
    )


def test_registry_accepts_only_complete_authoritative_contract_facts():
    registry = FuturesContractRegistry()
    assert registry.replace([_spec()]) == 1
    result = registry.readiness("SI-3.27@RTSX")
    assert result.ready
    assert result.reasons == ()


def test_registry_blocks_unknown_tick_value_margin_and_last_trade_date():
    registry = FuturesContractRegistry()
    registry.replace([_spec(
        tick_value=None,
        tick_value_source="unconfirmed",
        initial_margin_long=None,
        initial_margin_short=None,
        last_trade_date=None,
    )])
    result = registry.readiness("SI-3.27@RTSX")
    assert not result.ready
    assert "CONTRACT_TICK_VALUE_UNCONFIRMED" in result.reasons
    assert "CONTRACT_MARGIN_UNCONFIRMED" in result.reasons
    assert "CONTRACT_LAST_TRADE_DATE_UNCONFIRMED" in result.reasons


def test_registry_requires_fresh_contracts_unit_book():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    assert registry.readiness_with_book(
        "SI-3.27@RTSX", _book(), now_monotonic=100.5
    ).ready
    wrong_unit = registry.readiness_with_book(
        "SI-3.27@RTSX", _book(unit="LOTS"), now_monotonic=100.5
    )
    assert not wrong_unit.ready
    assert "BOOK_QUANTITY_UNIT_NOT_CONTRACTS" in wrong_unit.reasons
    stale = registry.readiness_with_book(
        "SI-3.27@RTSX", _book(), now_monotonic=105.0
    )
    assert "BOOK_STALE" in stale.reasons



def test_registry_resolves_root_symbol_only_when_unique():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    assert registry.get("SI-3.27") == registry.get("SI-3.27@RTSX")


def test_registry_rejects_ambiguous_root_symbol():
    registry = FuturesContractRegistry()
    registry.replace([
        _spec(),
        _spec(symbol="SI-3.27@OTHER"),
    ])
    assert registry.get("SI-3.27") is None


def test_registry_blocks_expired_contract():
    registry = FuturesContractRegistry()
    registry.replace([_spec(last_trade_date=date(2026, 12, 7))])
    result = registry.readiness("SI-3.27", today=date(2026, 12, 8))
    assert not result.ready
    assert "CONTRACT_EXPIRED" in result.reasons

def test_registry_replace_is_atomic_and_rejects_duplicate_symbols():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    try:
        registry.replace([_spec(), _spec()])
    except ValueError:
        pass
    else:
        raise AssertionError("duplicate symbols must be rejected")
    assert registry.get("SI-3.27@RTSX") is not None
    assert registry.diagnostics()["count"] == 1


def test_registry_blocks_missing_expiration_date():
    registry = FuturesContractRegistry()
    registry.replace([_spec(expiration_date=None)])
    result = registry.readiness("SI-3.27@RTSX")
    assert not result.ready
    assert "CONTRACT_EXPIRATION_DATE_UNCONFIRMED" in result.reasons
