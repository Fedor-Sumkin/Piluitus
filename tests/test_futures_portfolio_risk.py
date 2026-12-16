from datetime import datetime, timezone
from decimal import Decimal

import pytest

from futures.contracts import FuturesContractSpec
from futures.order_flow import BookLevel, OrderBookState
from futures.portfolio_risk import (
    FuturesPortfolioRiskError,
    FuturesPortfolioRiskPolicy,
    evaluate_portfolio_risk,
    mark_to_market_portfolio,
)
from futures.portfolio_state import FuturesPaperStateStore


def make_spec(**overrides):
    values = dict(
        symbol="SI-3.27@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("10"),
        tick_value_source="OFFICIAL_TEST", quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("12000"), initial_margin_short=Decimal("12500"),
        is_tradable=True, metadata_source="TEST",
    )
    values.update(overrides)
    return FuturesContractSpec(**values)


def make_book(*, symbol="SI-3.27@RTSX", bid="105", ask="106", received=10.0, unit="CONTRACTS"):
    return OrderBookState(
        symbol=symbol,
        bids=(BookLevel(Decimal(bid), Decimal("10")),),
        asks=(BookLevel(Decimal(ask), Decimal("10")),),
        event_time=datetime.now(timezone.utc),
        received_monotonic=received,
        quantity_unit=unit,
        is_snapshot=True,
        source="TEST",
    )


def open_long(store):
    return store.apply_fill(
        spec=make_spec(), fill_id="fill-1", order_id="order-1",
        side="BUY", quantity=1, price="100", fee="2",
    )


def snapshot(store, **kwargs):
    values = dict(
        store=store, contracts={"SI-3.27@RTSX": make_spec()},
        books={"SI-3.27@RTSX": make_book()},
        exit_fee_per_contract={"SI-3.27@RTSX": "1"},
        starting_equity="100000", now_monotonic=10.5,
    )
    values.update(kwargs)
    return mark_to_market_portfolio(**values)


def test_long_is_marked_at_bid_and_net_pnl_includes_entry_and_exit_fees(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    open_long(store)
    result = snapshot(store)
    position = result.positions[0]
    assert position.mark_price == Decimal("105")
    assert position.gross_unrealized_pnl == Decimal("50")
    assert position.estimated_exit_fee == Decimal("1")
    assert position.net_unrealized_pnl == Decimal("47")
    assert result.margin_reserved == Decimal("12000")
    assert result.equity == Decimal("100047")
    assert result.available_equity == Decimal("88047")


def test_variable_tick_quotes_and_current_margin_are_used(tmp_path):
    from futures.contracts import PriceTickBand
    spec = make_spec(price_cost=Decimal("10"), price_cost_source="OFFICIAL_TEST", price_tick_bands=(PriceTickBand(None, Decimal("100"), Decimal("1")), PriceTickBand(Decimal("100"), None, Decimal("0.5"))), initial_margin_long=Decimal("13000"))
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.apply_fill(spec=spec, fill_id="fill-1", order_id="order-1", side="BUY", quantity=1, price="100", fee="2")
    result = snapshot(store, contracts={spec.symbol: spec}, books={spec.symbol: make_book(bid="100.5", ask="101")})
    assert result.positions[0].margin_reserved == Decimal("13000")
    assert result.positions[0].gross_unrealized_pnl == Decimal("5")


def test_mark_to_market_accepts_weighted_average_entry_price(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.apply_fill(
        spec=make_spec(), fill_id="fill-1", order_id="order-1",
        side="BUY", quantity=1, price="101", fee="1",
    )
    store.apply_fill(
        spec=make_spec(), fill_id="fill-2", order_id="order-2",
        side="BUY", quantity=1, price="102", fee="1",
    )
    position = store.get_position("SI-3.27@RTSX")
    assert position.average_entry_price == Decimal("101.5")
    result = snapshot(store, books={
        "SI-3.27@RTSX": make_book(bid="105", ask="106"),
    })
    assert result.positions[0].gross_unrealized_pnl == Decimal("70")
    assert result.positions[0].net_unrealized_pnl == Decimal("66")


def test_short_is_marked_at_ask(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.apply_fill(
        spec=make_spec(), fill_id="fill-1", order_id="order-1",
        side="SELL", quantity=1, price="110", fee="2",
    )
    result = snapshot(store, books={"SI-3.27@RTSX": make_book(bid="105", ask="106")})
    assert result.positions[0].mark_price == Decimal("106")
    assert result.positions[0].gross_unrealized_pnl == Decimal("40")
    assert result.positions[0].net_unrealized_pnl == Decimal("37")


@pytest.mark.parametrize(
    "book",
    [
        make_book(received=1.0),
        make_book(unit="LOTS"),
        make_book(bid="106", ask="105"),
    ],
)
def test_stale_wrong_unit_or_crossed_book_fails_closed(tmp_path, book):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    open_long(store)
    with pytest.raises(FuturesPortfolioRiskError):
        snapshot(store, books={"SI-3.27@RTSX": book})


@pytest.mark.parametrize("currency", ["USD", "CNY", "EUR"])
def test_mark_to_market_rejects_non_rub_contract_without_verified_fx(tmp_path, currency):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    spec = make_spec(currency=currency)
    store.apply_fill(
        spec=spec, fill_id="foreign-fill", order_id="foreign-order",
        side="BUY", quantity=1, price="100", fee="2",
    )
    with pytest.raises(FuturesPortfolioRiskError, match="without verified FX conversion"):
        snapshot(
            store,
            contracts={spec.symbol: spec},
            books={spec.symbol: make_book()},
            exit_fee_per_contract={spec.symbol: "1"},
        )


def test_missing_contract_or_exit_fee_fails_closed(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    open_long(store)
    with pytest.raises(FuturesPortfolioRiskError, match="contract specification"):
        snapshot(store, contracts={})
    with pytest.raises(FuturesPortfolioRiskError, match="exit fee"):
        snapshot(store, exit_fee_per_contract={})


def test_portfolio_limits_block_new_entries(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    open_long(store)
    marked = snapshot(store)
    decision = evaluate_portfolio_risk(
        snapshot=marked, daily_realized_pnl="-4000", consecutive_losses=5,
        policy=FuturesPortfolioRiskPolicy(
            max_margin_utilization_pct=Decimal("0.10"),
            max_daily_loss_pct=Decimal("0.03"),
            max_consecutive_losses=5,
            max_open_positions=1,
        ),
    )
    assert not decision.allowed
    assert {
        "PORTFOLIO_MARGIN_LIMIT_REACHED",
        "DAILY_LOSS_LIMIT_REACHED",
        "LOSS_STREAK_LIMIT_REACHED",
        "MAX_OPEN_POSITIONS_REACHED",
    } <= set(decision.blockers)


def test_within_limits_are_allowed(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    open_long(store)
    decision = evaluate_portfolio_risk(
        snapshot=snapshot(store), daily_realized_pnl="100", consecutive_losses=0,
    )
    assert decision.allowed
    assert decision.blockers == ()


def test_daily_loss_limit_uses_fixed_starting_equity_after_profit_growth(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    open_long(store)
    marked = snapshot(store, starting_equity="200000")
    decision = evaluate_portfolio_risk(
        snapshot=marked,
        daily_realized_pnl="-3100",
        consecutive_losses=0,
        policy=FuturesPortfolioRiskPolicy(
            max_daily_loss_pct=Decimal("0.03"),
            daily_loss_reference_equity=Decimal("100000"),
        ),
    )
    assert marked.equity > Decimal("200000")
    assert decision.daily_loss_limit == Decimal("3000")
    assert "DAILY_LOSS_LIMIT_REACHED" in decision.blockers

@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_consecutive_losses", 1.5),
        ("max_consecutive_losses", True),
        ("max_open_positions", 1.5),
        ("max_open_positions", True),
    ],
)
def test_portfolio_risk_rejects_non_integer_count_limits(tmp_path, field, value):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    policy = FuturesPortfolioRiskPolicy(**{field: value})
    with pytest.raises(FuturesPortfolioRiskError, match="positive integer"):
        evaluate_portfolio_risk(
            snapshot=snapshot(store),
            daily_realized_pnl="0",
            consecutive_losses=0,
            policy=policy,
        )



def test_mark_to_market_includes_broker_turnover_fee_at_executable_exit_price(tmp_path):
    spec = make_spec(price_cost=Decimal("10"), price_cost_source="OFFICIAL_TEST")
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.apply_fill(
        spec=spec, fill_id="fill-1", order_id="order-1",
        side="BUY", quantity=1, price="100", fee="2",
    )
    result = snapshot(
        store,
        contracts={spec.symbol: spec},
        books={spec.symbol: make_book(bid="105", ask="106")},
        broker_commission_rate="0.0001",
    )
    position = result.positions[0]
    assert position.estimated_exit_fee == Decimal("1.105")
    assert position.net_unrealized_pnl == Decimal("46.895")
