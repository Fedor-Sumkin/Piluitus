from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

def _apply_fill_with_order(store, *, spec, fill_id, order_id, side, quantity, **kwargs):
    if store.get_order(order_id) is None:
        store.record_order(
            order_id=order_id, symbol=spec.symbol, side=side, quantity=quantity,
        )
    return store.apply_fill(
        spec=spec, fill_id=fill_id, order_id=order_id,
        side=side, quantity=quantity, **kwargs,
    )


from futures.contracts import FuturesContractSpec
from futures.order_flow import BookLevel, OrderBookState
from futures.paper_gate import FuturesPaperGatePolicy
from futures.portfolio_risk import FuturesPortfolioRiskPolicy, mark_to_market_portfolio
from futures.portfolio_state import FuturesPaperStateStore
from futures.reconciliation import ExternalPosition, FuturesAccountSnapshot
from futures.paper_coordinator import (
    build_integrated_futures_paper_decision,
    evaluate_integrated_futures_paper_entry,
)


def make_contract(**overrides):
    values = dict(
        symbol="SI-3.27@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("10"),
        tick_value_source="OFFICIAL_TEST", quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("12000"), initial_margin_short=Decimal("12500"),
        expiration_date=date(2027, 3, 15), last_trade_date=date(2027, 3, 12),
        is_tradable=True, metadata_source="TEST",
    )
    values.update(overrides)
    return FuturesContractSpec(**values)


def make_scenario(**overrides):
    values = dict(
        symbol="SI-3.27@RTSX", setup="PULLBACK_CONTINUATION", direction="BUY",
        status="SHADOW_READY", reason="FLOW_AND_STRUCTURE_ALIGNED",
        evidence=("SPREAD_ACCEPTABLE", "QUEUE_IMBALANCE_SUPPORTS_DIRECTION"),
        blockers=(), order_flow_source="FINAM", structure_source="CLOSED_BARS",
    )
    values.update(overrides)
    return SimpleNamespace(**values)


def make_book(*, bid="105", ask="106", received=10.0):
    return OrderBookState(
        symbol="SI-3.27@RTSX",
        bids=(BookLevel(Decimal(bid), Decimal("10")),),
        asks=(BookLevel(Decimal(ask), Decimal("10")),),
        event_time=datetime.now(timezone.utc), received_monotonic=received,
        quantity_unit="CONTRACTS", is_snapshot=True, source="TEST",
    )


def make_store(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    _apply_fill_with_order(store,
        spec=make_contract(), fill_id="open-1", order_id="order-1",
        side="BUY", quantity=1, price="100", fee="2",
    )
    return store


def make_snapshot(tmp_path, *, starting_equity="100000"):
    store = make_store(tmp_path)
    return mark_to_market_portfolio(
        store=store, contracts={"SI-3.27@RTSX": make_contract()},
        books={"SI-3.27@RTSX": make_book()},
        exit_fee_per_contract={"SI-3.27@RTSX": "1"},
        starting_equity=starting_equity, now_monotonic=10.5,
    )


def evaluate(snapshot, **overrides):
    values = dict(
        contract=make_contract(), scenario=make_scenario(), quantity=1,
        entry_price="110", stop_distance_ticks=10,
        fee_round_trip_per_contract="5", slippage_ticks_per_side="0.5",
        portfolio_snapshot=snapshot, daily_realized_pnl="0",
        consecutive_losses=0, session_open=True, market_data_fresh=True,
        today=date(2026, 12, 8),
    )
    values.update(overrides)
    return evaluate_integrated_futures_paper_entry(**values)


def test_integrated_gate_uses_durable_marks_and_candidate_risk(tmp_path):
    result = evaluate(make_snapshot(tmp_path))
    assert result.eligible
    assert result.status == "PAPER_ELIGIBLE"
    assert result.projected_margin_reserved == Decimal("24000")
    assert result.projected_position_count == 1


def test_projected_margin_blocks_even_when_current_portfolio_is_allowed(tmp_path):
    snapshot = make_snapshot(tmp_path)
    result = evaluate(
        snapshot,
        portfolio_policy=FuturesPortfolioRiskPolicy(max_margin_utilization_pct=Decimal("0.20")),
        gate_policy=FuturesPaperGatePolicy(max_margin_utilization_pct=Decimal("0.25")),
    )
    assert not result.eligible
    assert "PROJECTED_PORTFOLIO_MARGIN_LIMIT_EXCEEDED" in result.reasons


def test_opposite_direction_same_contract_is_blocked(tmp_path):
    result = evaluate(make_snapshot(tmp_path), scenario=make_scenario(direction="SELL"))
    assert not result.eligible
    assert "OPEN_POSITION_OPPOSITE_DIRECTION" in result.reasons


def test_session_and_daily_loss_are_enforced_by_combined_gate(tmp_path):
    result = evaluate(
        make_snapshot(tmp_path), session_open=False, daily_realized_pnl="-5000",
    )
    assert not result.eligible
    assert "TRADING_SESSION_CLOSED" in result.reasons
    assert "DAILY_LOSS_LIMIT_REACHED" in result.reasons


def test_integrated_daily_loss_limit_uses_configured_starting_equity(tmp_path):
    result = evaluate(
        make_snapshot(tmp_path, starting_equity="200000"),
        daily_realized_pnl="-3100",
        portfolio_policy=FuturesPortfolioRiskPolicy(
            max_daily_loss_pct=Decimal("0.03"),
            daily_loss_reference_equity=Decimal("100000"),
        ),
    )
    assert not result.eligible
    assert "DAILY_LOSS_LIMIT_REACHED" in result.reasons
    assert result.portfolio.daily_loss_limit == Decimal("3000")

def test_integrated_daily_loss_guard_includes_open_position_losses(tmp_path):
    from dataclasses import replace

    snapshot = make_snapshot(tmp_path)
    marked_position = replace(
        snapshot.positions[0],
        net_unrealized_pnl=Decimal("-3100"),
    )
    marked = replace(
        snapshot,
        positions=(marked_position,),
        net_unrealized_pnl=Decimal("-3100"),
    )
    result = evaluate(
        marked,
        daily_realized_pnl="0",
        portfolio_policy=FuturesPortfolioRiskPolicy(
            max_daily_loss_pct=Decimal("0.03"),
            daily_loss_reference_equity=Decimal("100000"),
        ),
    )
    assert not result.eligible
    assert "DAILY_LOSS_LIMIT_REACHED" in result.reasons


def test_builder_fails_closed_on_missing_fresh_book(tmp_path):
    store = make_store(tmp_path)
    with pytest.raises(ValueError, match="order book"):
        build_integrated_futures_paper_decision(
            store=store, contracts={"SI-3.27@RTSX": make_contract()},
            books={}, exit_fee_per_contract={"SI-3.27@RTSX": "1"},
            starting_equity="100000", now_monotonic=10.5,
            contract=make_contract(), scenario=make_scenario(), quantity=1,
            entry_price="110", stop_distance_ticks=10,
            fee_round_trip_per_contract="5", slippage_ticks_per_side="0.5",
            daily_realized_pnl="999999", consecutive_losses=99,
            session_start=datetime.now(timezone.utc) - timedelta(hours=1),
            session_end=datetime.now(timezone.utc) + timedelta(hours=1),
            session_open=True, market_data_fresh=True, today=date(2026, 12, 8),
        )


def test_builder_blocks_entries_without_account_reconciliation(tmp_path):
    store = make_store(tmp_path)
    start = datetime.now(timezone.utc) - timedelta(hours=1)
    end = datetime.now(timezone.utc) + timedelta(hours=1)
    result = build_integrated_futures_paper_decision(
        store=store, contracts={"SI-3.27@RTSX": make_contract()},
        books={"SI-3.27@RTSX": make_book()},
        exit_fee_per_contract={"SI-3.27@RTSX": "1"},
        starting_equity="100000", now_monotonic=10.5,
        contract=make_contract(), scenario=make_scenario(), quantity=1,
        entry_price="110", stop_distance_ticks=10,
        fee_round_trip_per_contract="5", slippage_ticks_per_side="0.5",
        session_start=start, session_end=end,
        session_open=True, market_data_fresh=True, today=date(2026, 12, 8),
    )
    assert not result.eligible
    assert "ACCOUNT_RECONCILIATION_REQUIRED" in result.reasons


def test_builder_accepts_matching_fresh_account_snapshot(tmp_path):
    store = make_store(tmp_path)
    now = datetime.now(timezone.utc)
    result = build_integrated_futures_paper_decision(
        store=store, contracts={"SI-3.27@RTSX": make_contract()},
        books={"SI-3.27@RTSX": make_book()},
        exit_fee_per_contract={"SI-3.27@RTSX": "1"},
        starting_equity="100000", now_monotonic=10.5,
        contract=make_contract(), scenario=make_scenario(), quantity=1,
        entry_price="110", stop_distance_ticks=10,
        fee_round_trip_per_contract="5", slippage_ticks_per_side="0.5",
        session_start=now - timedelta(hours=1), session_end=now + timedelta(hours=1),
        account_snapshot=FuturesAccountSnapshot(
            source="TEST", observed_at=now, complete=True,
            positions=(ExternalPosition("SI-3.27@RTSX", "BUY", 1),), orders=(),
        ),
        reconciliation_now=now,
        session_open=True, market_data_fresh=True, today=date(2026, 12, 8),
    )
    assert result.eligible
