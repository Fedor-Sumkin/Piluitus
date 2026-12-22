from datetime import datetime, timezone
from decimal import Decimal

import pytest

from futures.contracts import FuturesContractSpec, PriceTickBand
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
        tick_value_source="FINAM_TEST_VERIFIED_SPEC",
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
        adverse_selection_ticks="1", latency_ms="35",
        configured_latency_ms="250",
    )
    assert result.status == "PARTIAL"
    assert result.filled_quantity == 3
    assert result.remaining_quantity == 1
    assert result.average_price == Decimal("101.6666666666666666666666667")
    assert result.total_fee == Decimal("6")
    assert [fill.price for fill in result.fills] == [Decimal("101"), Decimal("102")]
    assert result.latency_ms == Decimal("35")
    assert result.configured_latency_ms == Decimal("250")
    assert [fill.exchange_fee for fill in result.fills] == [Decimal("2"), Decimal("4")]
    assert [fill.broker_commission for fill in result.fills] == [Decimal("0"), Decimal("0")]


def test_market_sell_uses_bid_depth_and_fills():
    result = simulate_futures_market_order(
        spec=make_spec(), book=make_book(), side="SELL", quantity=2,
        fee_per_contract="1", now_monotonic=10.1,
    )
    assert result.status == "FILLED"
    assert result.average_price == Decimal("99")
    assert result.total_fee == Decimal("2")


@pytest.mark.parametrize("received", [0.0, float("nan"), float("inf"), float("-inf")])
def test_execution_rejects_invalid_book_receive_clocks(received):
    with pytest.raises(FuturesPaperExecutionError, match="receive time is invalid"):
        simulate_futures_market_order(
            spec=make_spec(), book=make_book(received_monotonic=received),
            side="BUY", quantity=1, fee_per_contract="1", now_monotonic=10.1,
        )


def test_execution_rejects_future_receive_clock_and_invalid_clock_policy():
    with pytest.raises(FuturesPaperExecutionError, match="receive time is invalid"):
        simulate_futures_market_order(
            spec=make_spec(), book=make_book(received_monotonic=10.2),
            side="BUY", quantity=1, fee_per_contract="1", now_monotonic=10.1,
        )
    for now, max_age in ((float("nan"), 1.5), (10.1, float("inf"))):
        with pytest.raises(FuturesPaperExecutionError, match="receive time is invalid"):
            simulate_futures_market_order(
                spec=make_spec(), book=make_book(), side="BUY", quantity=1,
                fee_per_contract="1", now_monotonic=now, max_book_age_sec=max_age,
            )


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


def test_passive_execution_rejects_fractional_contract_depth():
    fractional = make_book(bids=(BookLevel(Decimal("99"), Decimal("1.5")),))
    with pytest.raises(FuturesPaperExecutionError, match="whole contract"):
        simulate_futures_passive_limit_fill(
            spec=make_spec(), book=fractional, side="BUY", quantity=1,
            limit_price="99", queue_ahead="0", traded_volume_at_price="1",
            fee_per_contract="1", now_monotonic=10.1,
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

def test_market_execution_validates_each_price_against_its_tick_band():
    spec = make_spec(price_tick_bands=(
        PriceTickBand(Decimal("0"), Decimal("100"), Decimal("1")),
        PriceTickBand(Decimal("100"), None, Decimal("0.5")),
    ))
    book = make_book(
        bids=(BookLevel(Decimal("99"), Decimal("2")),),
        asks=(BookLevel(Decimal("100.5"), Decimal("2")),),
    )
    result = simulate_futures_market_order(
        spec=spec, book=book, side="BUY", quantity=1,
        fee_per_contract="0", now_monotonic=10.1,
    )
    assert result.average_price == Decimal("100.5")


def test_market_execution_rejects_price_not_aligned_to_its_band_tick():
    spec = make_spec(price_tick_bands=(
        PriceTickBand(Decimal("0"), Decimal("100"), Decimal("1")),
        PriceTickBand(Decimal("100"), None, Decimal("0.5")),
    ))
    book = make_book(asks=(BookLevel(Decimal("100.25"), Decimal("2")),))
    with pytest.raises(FuturesPaperExecutionError, match="not aligned"):
        simulate_futures_market_order(
            spec=spec, book=book, side="BUY", quantity=1,
            fee_per_contract="0", now_monotonic=10.1,
        )


def test_passive_limit_uses_tick_for_its_price_band():
    spec = make_spec(price_tick_bands=(
        PriceTickBand(Decimal("0"), Decimal("100"), Decimal("1")),
        PriceTickBand(Decimal("100"), None, Decimal("0.5")),
    ))
    book = make_book(
        bids=(BookLevel(Decimal("100.5"), Decimal("2")),),
        asks=(BookLevel(Decimal("101"), Decimal("2")),),
    )
    result = simulate_futures_passive_limit_fill(
        spec=spec, book=book, side="BUY", quantity=1,
        limit_price="100.5", queue_ahead="0", traded_volume_at_price="1",
        fee_per_contract="0", now_monotonic=10.1,
    )
    assert result.status == "FILLED"


def test_execution_blocks_price_outside_configured_tick_bands():
    spec = make_spec(price_tick_bands=(
        PriceTickBand(Decimal("100"), None, Decimal("0.5")),
    ))
    book = make_book()
    with pytest.raises(FuturesPaperExecutionError, match="outside verified"):
        simulate_futures_market_order(
            spec=spec, book=book, side="BUY", quantity=1,
            fee_per_contract="0", now_monotonic=10.1,
        )


@pytest.mark.parametrize("bad_quantity", [True, "1", float("nan"), float("inf"), 0, -1])
def test_execution_rejects_non_numeric_or_invalid_depth_quantity(bad_quantity):
    book = make_book(asks=(BookLevel(Decimal("100"), bad_quantity),))
    with pytest.raises(FuturesPaperExecutionError):
        simulate_futures_market_order(
            spec=make_spec(), book=book, side="BUY", quantity=1,
            fee_per_contract="0", now_monotonic=10.1,
        )


@pytest.mark.parametrize("bad_price", [True, "100", float("nan"), float("inf"), 0, -1])
def test_execution_rejects_non_numeric_or_invalid_depth_price(bad_price):
    book = make_book(asks=(BookLevel(bad_price, Decimal("1")),))
    with pytest.raises(FuturesPaperExecutionError):
        simulate_futures_market_order(
            spec=make_spec(), book=book, side="BUY", quantity=1,
            fee_per_contract="0", now_monotonic=10.1,
        )



@pytest.mark.parametrize("snapshot_flag", ["false", 1, None])
def test_execution_rejects_non_boolean_snapshot_flag(snapshot_flag):
    with pytest.raises(FuturesPaperExecutionError, match="snapshot flag must be boolean"):
        simulate_futures_market_order(
            spec=make_spec(), book=make_book(is_snapshot=snapshot_flag),
            side="BUY", quantity=1, fee_per_contract="0", now_monotonic=10.1,
        )


def test_execution_rejects_non_order_book_input():
    with pytest.raises(FuturesPaperExecutionError, match="OrderBookState"):
        simulate_futures_market_order(
            spec=make_spec(), book=None, side="BUY", quantity=1,
            fee_per_contract="0", now_monotonic=10.1,
        )


def test_market_execution_applies_explicit_slippage_in_exchange_ticks():
    buy = simulate_futures_market_order(
        spec=make_spec(), book=make_book(), side="BUY", quantity=1,
        fee_per_contract="0", now_monotonic=10.1, slippage_ticks="2",
    )
    sell = simulate_futures_market_order(
        spec=make_spec(), book=make_book(), side="SELL", quantity=1,
        fee_per_contract="0", now_monotonic=10.1, slippage_ticks="2",
    )
    assert buy.average_price == Decimal("102")
    assert sell.average_price == Decimal("97")
    assert buy.slippage_ticks == Decimal("2")
    assert sell.slippage_ticks == Decimal("2")


def test_execution_adjustment_walks_variable_tick_bands():
    spec = make_spec(price_tick_bands=(
        PriceTickBand(Decimal("0"), Decimal("100"), Decimal("1")),
        PriceTickBand(Decimal("100"), None, Decimal("0.5")),
    ))
    book = make_book(
        bids=(BookLevel(Decimal("98"), Decimal("2")),),
        asks=(BookLevel(Decimal("99"), Decimal("2")),),
    )
    result = simulate_futures_market_order(
        spec=spec, book=book, side="BUY", quantity=1,
        fee_per_contract="0", now_monotonic=10.1, slippage_ticks="2",
    )
    # Tick walking crosses 100 using the 0.5 tick of the upper band.
    assert result.average_price == Decimal("100.5")


def test_market_execution_rounds_fractional_slippage_up_to_a_whole_tick():
    result = simulate_futures_market_order(
        spec=make_spec(), book=make_book(), side="BUY", quantity=1,
        fee_per_contract="0", now_monotonic=10.1, slippage_ticks="0.5",
    )
    assert result.average_price == Decimal("101")
    assert result.slippage_ticks == Decimal("1")

@pytest.mark.parametrize(
    ("book_changes", "now", "max_age"),
    [
        ({"received_monotonic": True}, 10.1, 1.5),
        ({}, True, 1.5),
        ({}, 10.1, True),
    ],
)
def test_execution_rejects_boolean_snapshot_clock_values(book_changes, now, max_age):
    with pytest.raises(FuturesPaperExecutionError, match="clock values must be numeric"):
        simulate_futures_market_order(
            spec=make_spec(), book=make_book(**book_changes), side="BUY",
            quantity=1, fee_per_contract="0", now_monotonic=now,
            max_book_age_sec=max_age,
        )


@pytest.mark.parametrize("bad_levels", [None, "bad", (object(),)])
def test_execution_rejects_malformed_book_level_collections(bad_levels):
    book = make_book(bids=bad_levels)
    with pytest.raises(FuturesPaperExecutionError):
        simulate_futures_market_order(
            spec=make_spec(), book=book, side="BUY", quantity=1,
            fee_per_contract="0", now_monotonic=10.1,
        )


def test_execution_rejects_invalid_contract_spec_without_attribute_error():
    with pytest.raises(FuturesPaperExecutionError, match="validated FuturesContractSpec"):
        simulate_futures_market_order(
            spec=None, book=make_book(), side="BUY", quantity=1,
            fee_per_contract="0", now_monotonic=10.1,
        )




def test_market_execution_charges_strateg_broker_rate_on_each_actual_fill():
    spec = make_spec(price_cost=Decimal("10"), price_cost_source="OFFICIAL_TEST")
    result = simulate_futures_market_order(
        spec=spec, book=make_book(), side="BUY", quantity=3,
        fee_per_contract="2", broker_commission_rate="0.0001",
        now_monotonic=10.1,
    )
    assert result.status == "FILLED"
    assert [fill.fee for fill in result.fills] == [
        Decimal("2.1"), Decimal("4.202"),
    ]
    assert result.total_fee == Decimal("6.302")


def test_turnover_commission_requires_verified_price_cost():
    with pytest.raises(FuturesPaperExecutionError, match="price_cost"):
        simulate_futures_market_order(
            spec=make_spec(), book=make_book(), side="BUY", quantity=1,
            fee_per_contract="0", broker_commission_rate="0.0001",
            now_monotonic=10.1,
        )



def test_passive_execution_charges_only_finam_turnover_commission_per_filled_contract():
    spec = make_spec(
        price_cost=Decimal("10"),
        price_cost_source="FINAM_GET_ASSET_PRICE_COST",
    )
    result = simulate_futures_passive_limit_fill(
        spec=spec,
        book=make_book(),
        side="BUY",
        quantity=3,
        limit_price="99",
        queue_ahead="1",
        traded_volume_at_price="3",
        fee_per_contract="2",
        broker_commission_rate="0.0001",
        now_monotonic=10.1,
    )

    # Resting non-addressed maker fills have zero MOEX transaction fee;
    # the Finam turnover commission applies only to actual filled quantity.
    assert result.status == "PARTIAL"
    assert result.filled_quantity == 2
    assert result.remaining_quantity == 1
    assert result.fills[0].exchange_fee == Decimal("0")
    assert result.fills[0].broker_commission == Decimal("0.198")
    assert result.fills[0].fee == Decimal("0.198")
    assert result.total_fee == Decimal("0.198")


def test_fill_reports_separate_exchange_fee_and_broker_turnover_commission():
    spec = make_spec(price_cost=Decimal("10"), price_cost_source="FINAM_TEST_VERIFIED")
    result = simulate_futures_market_order(
        spec=spec, book=make_book(), side="BUY", quantity=1,
        fee_per_contract="2", broker_commission_rate="0.0001",
        now_monotonic=10.1,
    )
    fill = result.fills[0]
    assert fill.exchange_fee == Decimal("2")
    assert fill.broker_commission == Decimal("0.100")
    assert fill.fee == fill.exchange_fee + fill.broker_commission
    assert result.total_fee == Decimal("2.100")


def test_passive_fill_reports_separate_exchange_and_broker_commissions():
    spec = make_spec(price_cost=Decimal("10"), price_cost_source="FINAM_TEST_VERIFIED")
    result = simulate_futures_passive_limit_fill(
        spec=spec, book=make_book(), side="BUY", quantity=1,
        limit_price="99", queue_ahead="0", traded_volume_at_price="1",
        fee_per_contract="1", broker_commission_rate="0.0001",
        now_monotonic=10.1,
    )
    fill = result.fills[0]
    assert fill.exchange_fee == Decimal("0")
    assert fill.broker_commission == Decimal("0.099")
    assert fill.fee == Decimal("0.099")
    assert result.total_fee == Decimal("0.099")
