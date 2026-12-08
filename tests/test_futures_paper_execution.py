from datetime import datetime, timezone
from decimal import Decimal

import pytest

from futures.contracts import FuturesContractSpec
from futures.order_flow import BookLevel, OrderBookState
from futures.paper_execution import (
    FuturesPaperExecutionError,
    simulate_futures_market_order,
    simulate_futures_passive_limit_fill,
)


def make_spec(**overrides):
    values = dict(
        symbol="SI-3.27@RTSX",
        exchange="RTSX",
        currency="RUB",
        price_tick=Decimal("1"),
        tick_value=Decimal("1"),
        tick_value_source="MOEX_OFFICIAL",
        quantity_step=1,
        minimum_quantity=1,
        initial_margin_long=Decimal("12000"),
        initial_margin_short=Decimal("12500"),
        is_tradable=True,
        metadata_source="TEST",
    )
    values.update(overrides)
    return FuturesContractSpec(**values)


def make_book(**overrides):
    values = dict(
        symbol="SI-3.27@RTSX",
        bids=(BookLevel(Decimal("99"), Decimal("8")), BookLevel(Decimal("98"), Decimal("10"))),
        asks=(BookLevel(Decimal("100"), Decimal("1")), BookLevel(Decimal("101"), Decimal("2"))),
        event_time=datetime(2026, 12, 8, tzinfo=timezone.utc),
        received_monotonic=10.0,
        quantity_unit="CONTRACTS",
        is_snapshot=True,
        source="TEST",
    )
    values.update(overrides)
    return OrderBookState(**values)


def test_market_buy_sweeps_only_available_depth_and_reports_partial_fill():
    result = simulate_futures_market_order(
        spec=make_spec(), book=make_book(), side="BUY", quantity=4,
        fee_per_contract="2", now_monotonic=10.1,
        adverse_selection_ticks="0.5", latency_ms="35",
    )
    assert result.status == "PARTIAL"
    assert result.filled_quantity == 3
    assert result.remaining_quantity == 1
    assert result.average_price == Decimal("101.1666666666666666666666667")
    assert result.total_fee == Decimal("6")
    assert [fill.price for fill in result.fills] == [Decimal("100.5"), Decimal("101.5")]
    assert result.latency_ms == Decimal("35")


def test_market_sell_uses_bid_depth_and_fills():
    result = simulate_futures_market_order(
        spec=make_spec(), book=make_book(), side="SELL", quantity=2,
        fee_per_contract="1", now_monotonic=10.1,
    )
    assert result.status == "FILLED"
    assert result.average_price == Decimal("98.5")
    assert result.total_fee == Decimal("2")


def test_passive_fill_requires_observed_volume_beyond_queue_ahead():
    result = simulate_futures_passive_limit_fill(
        spec=make_spec(), book=make_book(), side="BUY", quantity=4,
        limit_price="99", queue_ahead="5", traded_volume_at_price="7",
        fee_per_contract="1", now_monotonic=10.1,
    )
    assert result.status == "PARTIAL"
    assert result.filled_quantity == 2
    assert result.remaining_quantity == 2
    assert result.average_price == Decimal("99")


def test_passive_order_does_not_fill_from_elapsed_time_alone():
    result = simulate_futures_passive_limit_fill(
        spec=make_spec(), book=make_book(), side="SELL", quantity=2,
        limit_price="100", queue_ahead="10", traded_volume_at_price="4",
        fee_per_contract="0", now_monotonic=10.1,
    )
    assert result.status == "UNFILLED"
    assert result.filled_quantity == 0


def test_stale_or_non_contract_book_is_rejected():
    with pytest.raises(FuturesPaperExecutionError, match="stale"):
        simulate_futures_market_order(
            spec=make_spec(), book=make_book(), side="BUY", quantity=1,
            fee_per_contract="1", now_monotonic=20,
        )
    with pytest.raises(FuturesPaperExecutionError, match="CONTRACTS"):
        simulate_futures_market_order(
            spec=make_spec(), book=make_book(quantity_unit="LOTS"),
            side="BUY", quantity=1, fee_per_contract="1", now_monotonic=10.1,
        )


def test_invalid_depth_and_limit_alignment_are_rejected():
    fractional = make_book(asks=(BookLevel(Decimal("100"), Decimal("1.5")),))
    with pytest.raises(FuturesPaperExecutionError, match="whole contract"):
        simulate_futures_market_order(
            spec=make_spec(), book=fractional, side="BUY", quantity=1,
            fee_per_contract="1", now_monotonic=10.1,
        )
    with pytest.raises(FuturesPaperExecutionError, match="tick aligned"):
        simulate_futures_passive_limit_fill(
            spec=make_spec(), book=make_book(), side="BUY", quantity=1,
            limit_price="99.5", queue_ahead="0", traded_volume_at_price="1",
            fee_per_contract="1", now_monotonic=10.1,
        )
