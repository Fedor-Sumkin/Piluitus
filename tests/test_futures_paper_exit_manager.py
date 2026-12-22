from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from decimal import Decimal
import sqlite3

def _apply_fill_with_order(store, *, spec, fill_id, order_id, side, quantity, **kwargs):
    if store.get_order(order_id) is None:
        store.record_order(
            order_id=order_id, symbol=spec.symbol, side=side, quantity=quantity,
        )
    return store.apply_fill(
        spec=spec, fill_id=fill_id, order_id=order_id,
        side=side, quantity=quantity, **kwargs,
    )


import pytest

from futures.contracts import FuturesContractSpec
from futures.order_flow import BookLevel, OrderBookState
from futures.paper_exit_manager import FuturesPaperExitManager, FuturesPaperExitProfile
from futures.paper_execution import FuturesPaperExecutionReport, FuturesPaperFill
from futures.paper_policy import FuturesPaperRiskConfig
from futures.portfolio_state import FuturesPaperStateStore
from futures.research import FuturesResearchShadow
from futures.session_calendar import FuturesSessionCalendar


def _spec():
    return FuturesContractSpec(
        symbol="SI-3.27@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("1"), tick_value_source="VERIFIED",
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("100"), initial_margin_short=Decimal("100"),
        expiration_date=datetime(2027,3,18).date(), last_trade_date=datetime(2027,3,18).date(),
        is_tradable=True, metadata_source="VERIFIED",
    )


def _policy():
    return FuturesPaperRiskConfig.from_mapping({
        "enabled": True, "starting_equity": "10000", "risk_per_trade_pct": "0.01",
        "max_daily_loss_pct": "0.05", "max_margin_utilization_pct": "0.5",
        "max_consecutive_losses": 5, "max_open_positions": 2,
        "fees": {"SI-3.27@RTSX": {
            "currency": "RUB",
            "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "2", "execution_per_contract": "1",
            "exit_per_contract": "1", "source": "TEST_VERIFIED", "verified": True,
        }},
    })


def _profile(**changes):
    raw = {
        "stop_distance_ticks": 10, "take_profit_r": "2",
        "breakeven_arm_r": "0.75", "breakeven_buffer_ticks": 0,
        "trailing_arm_r": "1.5", "trailing_distance_r": "0.75",
        "partial_profit_arm_r": "0.5", "partial_profit_fraction": "0.5",
        "retry_interval_sec": "1", "source": "TEST_VERIFIED", "verified": True,
    }
    raw.update(changes)
    return FuturesPaperExitProfile.from_mapping("SI-3.27@RTSX", raw)


def _sessions():
    return FuturesSessionCalendar({"SI-3.27@RTSX": {
        "timezone": "UTC", "source": "TEST_VERIFIED", "verified": True,
        "weekly_sessions": {str(day): [{"start":"00:00","end":"23:59"}] for day in range(7)},
    }})


class _Research:
    def __init__(self, book):
        self.book = book
    def latest_book(self, symbol):
        return self.book


def _book(bid, ask, received=100.0):
    return OrderBookState(
        symbol="SI-3.27@RTSX", quantity_unit="CONTRACTS",
        bids=(BookLevel(Decimal(str(bid)), Decimal("10")),),
        asks=(BookLevel(Decimal(str(ask)), Decimal("10")),),
        is_snapshot=True, received_monotonic=received,
        event_time=datetime(2026,12,8,10,tzinfo=timezone.utc),
    )


def _manager(tmp_path, book, *, execution_profiles=None):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    spec = _spec()
    store.record_order(order_id="entry", symbol=spec.symbol, side="BUY", quantity=4)
    _apply_fill_with_order(store,spec=spec, fill_id="entry-fill", order_id="entry", side="BUY", quantity=4, price="100", fee="0")
    manager = FuturesPaperExitManager(
        store=store, research=_Research(book), contracts={spec.symbol:spec},
        paper_policy=_policy(), exit_profiles={spec.symbol: {
            "stop_distance_ticks":10, "take_profit_r":"2",
            "breakeven_arm_r":"0.75", "breakeven_buffer_ticks":0,
            "trailing_arm_r":"1.5", "trailing_distance_r":"0.75",
            "partial_profit_arm_r":"0.5", "partial_profit_fraction":"0.5",
            "retry_interval_sec":"1", "source":"TEST_VERIFIED", "verified":True,
        }}, session_calendar=_sessions(),
        execution_profiles=execution_profiles,
    )
    return manager, store, spec


def test_exit_profile_requires_explicit_verified_inputs():
    import pytest
    with pytest.raises(ValueError):
        _profile(verified=False)
    with pytest.raises(ValueError):
        _profile(partial_profit_fraction="1")


def test_initial_stop_and_target_are_persisted_without_invented_fill(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101,102))
    result = manager.process_symbol("SI-3.27@RTSX", now=datetime(2026,12,8,10,tzinfo=timezone.utc), now_monotonic=100.1)
    assert result["status"] == "MANAGED"
    state = manager.states.get(spec.symbol)
    assert state["stop_price"] == "90"
    assert state["target_price"] == "120"
    assert store.get_position(spec.symbol).quantity == 4


def test_partial_profit_closes_only_configured_fraction(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(106,107))
    result = manager.process_symbol("SI-3.27@RTSX", now=datetime(2026,12,8,10,tzinfo=timezone.utc), now_monotonic=100.1)
    assert result["reason"] == "PARTIAL_PROFIT"
    assert result["filled_quantity"] == 2
    assert store.get_position(spec.symbol).quantity == 2
    assert manager.states.get(spec.symbol)["partial_taken"] is True


def test_distinct_target_exit_bypasses_completed_partial_profit_cooldown(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(106, 107))
    now = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)

    partial = manager.process_symbol(
        spec.symbol, now=now, now_monotonic=100.1,
    )
    assert partial["reason"] == "PARTIAL_PROFIT"
    assert partial["filled_quantity"] == 2
    assert store.get_position(spec.symbol).quantity == 2

    # A new TP condition is actionable immediately; the previous partial
    # profit order was fully filled and must not impose its retry cooldown.
    manager.research.book = _book(120, 121, received=100.2)
    final = manager.process_symbol(
        spec.symbol, now=now + timedelta(milliseconds=200),
        now_monotonic=100.3,
    )
    assert final["status"] == "EXIT_FILLED"
    assert final["reason"] == "TAKE_PROFIT"
    assert final["filled_quantity"] == 2
    assert store.get_position(spec.symbol) is None
    assert len(manager.status()["recent_outcomes"]) == 1
    assert store.audit_ledger().consistent


def test_same_liquidity_limited_exit_retry_obeys_cooldown(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(89, 90))
    base = manager.research.book
    manager.research.book = OrderBookState(
        symbol=base.symbol, quantity_unit="CONTRACTS",
        bids=(BookLevel(Decimal("89"), Decimal("1")),),
        asks=(BookLevel(Decimal("90"), Decimal("10")),),
        is_snapshot=True, received_monotonic=100.0,
        event_time=base.event_time,
    )
    now = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)

    first = manager.process_symbol(
        spec.symbol, now=now, now_monotonic=100.1,
    )
    assert first["status"] == "EXIT_PARTIAL_OR_PENDING"
    assert first["reason"] == "STOP_LOSS"
    assert first["filled_quantity"] == 1
    assert store.get_position(spec.symbol).quantity == 3
    retry_state = manager.states.get(spec.symbol)
    assert retry_state is not None, "partial exit must retain its sidecar state"
    assert retry_state["last_reason"] == "STOP_LOSS", retry_state
    assert retry_state["last_status"] == "PARTIAL", retry_state
    assert retry_state["last_unfilled_quantity"] == 3, retry_state
    assert retry_state["liquidity_limited"] is True, retry_state
    assert retry_state["position_cycle_id"] == store.get_position_cycle_id(spec.symbol), retry_state

    manager.research.book = OrderBookState(
        symbol=base.symbol, quantity_unit="CONTRACTS",
        bids=(BookLevel(Decimal("89"), Decimal("10")),),
        asks=(BookLevel(Decimal("90"), Decimal("10")),),
        is_snapshot=True, received_monotonic=100.2,
        event_time=base.event_time,
    )
    retry = manager.process_symbol(
        spec.symbol, now=now + timedelta(milliseconds=200),
        now_monotonic=100.3,
    )
    assert retry["status"] == "BLOCKED"
    assert retry["reason"] == "EXIT_RETRY_COOLDOWN"
    assert store.get_position(spec.symbol).quantity == 3
    assert store.audit_ledger().consistent


def test_closed_and_reopened_position_starts_a_new_exit_cycle(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(103, 104))
    now = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)
    assert manager.process_symbol(spec.symbol, now=now, now_monotonic=100.1)["status"] == "MANAGED"
    old_state = manager.states.get(spec.symbol)
    old_cycle = old_state["position_cycle_id"]
    old_state["stop_price"] = "95"
    old_state["partial_taken"] = True
    manager.states.save(spec.symbol, old_state)

    store.record_order(order_id="close-cycle-one", symbol=spec.symbol, side="SELL", quantity=4)
    _apply_fill_with_order(store,
        spec=spec, fill_id="close-cycle-one-fill", order_id="close-cycle-one",
        side="SELL", quantity=4, price="100", fee="0",
    )
    store.record_order(order_id="open-cycle-two", symbol=spec.symbol, side="BUY", quantity=4)
    _apply_fill_with_order(store,
        spec=spec, fill_id="open-cycle-two-fill", order_id="open-cycle-two",
        side="BUY", quantity=4, price="100", fee="0",
    )
    manager.research.book = _book(103, 104, received=102.0)

    result = manager.process_symbol(
        spec.symbol, now=now.replace(second=2), now_monotonic=102.1,
    )
    assert result["status"] == "MANAGED"
    new_state = manager.states.get(spec.symbol)
    assert new_state["position_cycle_id"] == "open-cycle-two-fill"
    assert new_state["position_cycle_id"] != old_cycle
    assert new_state["stop_price"] == "90"
    assert new_state["partial_taken"] is False


def test_external_partial_close_preserves_existing_exit_protection(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(103, 104))
    now = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)
    assert manager.process_symbol(
        spec.symbol, now=now, now_monotonic=100.1,
    )["status"] == "MANAGED"

    state = manager.states.get(spec.symbol)
    state["stop_price"] = "100"
    state["partial_taken"] = True
    manager.states.save(spec.symbol, state)

    store.record_order(
        order_id="external-partial-close", symbol=spec.symbol,
        side="SELL", quantity=2,
    )
    _apply_fill_with_order(store,
        spec=spec, fill_id="external-partial-close-fill",
        order_id="external-partial-close", side="SELL",
        quantity=2, price="105", fee="0",
    )
    manager.research.book = _book(102, 103, received=102.0)

    result = manager.process_symbol(
        spec.symbol, now=now.replace(second=2), now_monotonic=102.1,
    )

    assert result["status"] == "MANAGED"
    updated = manager.states.get(spec.symbol)
    assert updated["stop_price"] == "100"
    assert updated["partial_taken"] is True
    assert store.get_position(spec.symbol).quantity == 2


def test_exit_waits_for_verified_special_session_after_holiday(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(89, 90))
    now = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)

    # A stop is already crossed, but the verified calendar says the exchange
    # is closed for this date. A visible quote is not executable outside session.
    manager.session_calendar = FuturesSessionCalendar({spec.symbol: {
        "timezone": "UTC",
        "source": "TEST_VERIFIED_MOEX_SESSION",
        "verified": True,
        "weekly_sessions": {
            str(day): [{"start": "00:00", "end": "23:59"}]
            for day in range(7)
        },
        "holidays": ["2026-12-08"],
        "special_sessions": {},
    }})
    before = store.export_state()

    blocked = manager.process_symbol(
        spec.symbol, now=now, now_monotonic=100.1,
    )

    assert blocked["status"] == "BLOCKED"
    assert blocked["reason"] == "OUTSIDE_VERIFIED_SESSION"
    assert store.get_position(spec.symbol).quantity == 4
    assert len(store.list_orders()) == 1
    assert manager.states.get(spec.symbol) is None
    assert store.export_state() == before
    assert store.audit_ledger().consistent

    # An explicit date-specific verified session overrides the holiday.
    # Once open with a fresh book, the already-triggered stop may execute.
    manager.session_calendar = FuturesSessionCalendar({spec.symbol: {
        "timezone": "UTC",
        "source": "TEST_VERIFIED_MOEX_SPECIAL_SESSION",
        "verified": True,
        "weekly_sessions": {
            str(day): [{"start": "00:00", "end": "23:59"}]
            for day in range(7)
        },
        "holidays": ["2026-12-08"],
        "special_sessions": {
            "2026-12-08": [{"start": "10:00", "end": "14:00"}],
        },
    }})
    manager.research.book = _book(89, 90, received=100.2)
    opened = manager.process_symbol(
        spec.symbol,
        now=now + timedelta(minutes=1),
        now_monotonic=100.3,
    )

    assert opened["status"] == "EXIT_FILLED"
    assert opened["reason"] == "STOP_LOSS"
    assert opened["filled_quantity"] == 4
    assert store.get_position(spec.symbol) is None
    assert len(store.list_orders()) == 2
    assert manager.states.get(spec.symbol) is None
    assert store.audit_ledger().consistent


def test_stop_loss_closes_position_using_bid_depth(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(89,90))
    result = manager.process_symbol("SI-3.27@RTSX", now=datetime(2026,12,8,10,tzinfo=timezone.utc), now_monotonic=100.1)
    assert result["reason"] == "STOP_LOSS"
    assert result["status"] == "EXIT_FILLED"
    assert store.get_position(spec.symbol) is None
    assert manager.states.get(spec.symbol) is None


def test_exit_manager_uses_variable_tick_bands_for_stops_and_mfe(tmp_path):
    from futures.contracts import PriceTickBand

    _, _, base_spec = _manager(tmp_path, _book(190, 195))
    spec = FuturesContractSpec(
        symbol=base_spec.symbol, exchange=base_spec.exchange, currency=base_spec.currency,
        price_tick=Decimal("1"), tick_value=None, price_cost=Decimal("2"),
        price_cost_source="TEST_VERIFIED",
        price_tick_bands=(
            PriceTickBand(min_price=None, max_price=Decimal("100"), tick=Decimal("3")),
            PriceTickBand(min_price=Decimal("100"), max_price=None, tick=Decimal("5")),
        ),
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("100"), initial_margin_short=Decimal("100"),
        expiration_date=base_spec.expiration_date, last_trade_date=base_spec.last_trade_date,
        is_tradable=True, metadata_source="VERIFIED",
    )
    store = FuturesPaperStateStore(tmp_path / "variable-paper.sqlite")
    store.record_order(order_id="entry-variable", symbol=spec.symbol, side="BUY", quantity=4)
    _apply_fill_with_order(store,
        spec=spec, fill_id="entry-variable-fill", order_id="entry-variable",
        side="BUY", quantity=4, price="105", fee="0",
    )
    manager = FuturesPaperExitManager(
        store=store, research=_Research(_book(190, 195)), contracts={spec.symbol: spec},
        paper_policy=_policy(), exit_profiles={spec.symbol: {
            "stop_distance_ticks": 10, "take_profit_r": "2",
            "breakeven_arm_r": "0.75", "breakeven_buffer_ticks": 0,
            "trailing_arm_r": "1.5", "trailing_distance_r": "0.75",
            "partial_profit_arm_r": "2.0", "partial_profit_fraction": "0.5",
            "retry_interval_sec": "1", "source": "TEST_VERIFIED", "verified": True,
        }}, session_calendar=_sessions(),
    )
    manager.research.book = _book(190, 195, received=100.0)
    result = manager.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )
    assert result["status"] == "MANAGED"
    state = manager.states.get(spec.symbol)
    assert Decimal(state["entry_tick"]) == Decimal("5")
    assert Decimal(state["initial_risk"]) == Decimal("51")
    assert Decimal(state["mfe_ticks"]) == Decimal("17")
    assert Decimal(state["mfe_r"]) == Decimal("85") / Decimal("51")
    assert Decimal(state["stop_price"]) == Decimal("155")
    assert Decimal(state["target_price"]) == Decimal("210")
    assert Decimal(state["mfe_net_per_contract"]) == Decimal("169")


def test_exit_manager_rejects_invalid_and_future_book_receive_clocks(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    base = manager.research.book
    for received, expected_reason in (
        (0.0, "EXIT_BOOK_RECEIVE_TIMESTAMP_INVALID"),
        (float("nan"), "EXIT_BOOK_RECEIVE_TIMESTAMP_INVALID"),
        (float("inf"), "EXIT_BOOK_RECEIVE_TIMESTAMP_INVALID"),
        (float("-inf"), "EXIT_BOOK_RECEIVE_TIMESTAMP_INVALID"),
        (100.2, "EXIT_BOOK_RECEIVE_TIMESTAMP_IN_FUTURE"),
    ):
        manager.research.book = OrderBookState(
            symbol=base.symbol, quantity_unit=base.quantity_unit,
            bids=base.bids, asks=base.asks, is_snapshot=True,
            received_monotonic=received, event_time=base.event_time,
        )
        result = manager.process_symbol(
            "SI-3.27@RTSX", now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
            now_monotonic=100.1,
        )
        assert result["status"] == "BLOCKED"
        assert result["reason"] == expected_reason
        assert store.get_position(spec.symbol).quantity == 4


def test_exit_manager_rejects_invalid_monotonic_clock(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    result = manager.process_symbol(
        "SI-3.27@RTSX", now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=float("nan"),
    )
    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_MONOTONIC_CLOCK_INVALID"
    assert store.get_position(spec.symbol).quantity == 4


def test_exit_manager_rejects_book_from_a_different_mic(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(89, 90))
    manager.research.book = OrderBookState(
        symbol="SI-3.27@OTHER",
        bids=(BookLevel(Decimal("89"), Decimal("10")),),
        asks=(BookLevel(Decimal("90"), Decimal("10")),),
        event_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        received_monotonic=100.0, quantity_unit="CONTRACTS", is_snapshot=True,
    )
    result = manager.process_symbol(
        "SI-3.27@RTSX", now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )
    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_BOOK_SYMBOL_MISMATCH"
    assert store.get_position(spec.symbol).quantity == 4


def test_exit_manager_targets_exact_mic_position_when_same_root_is_open_elsewhere(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    other = FuturesContractSpec(
        symbol="SI-3.27@OTHER", exchange="OTHER", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("1"), tick_value_source="VERIFIED",
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("100"), initial_margin_short=Decimal("100"),
        is_tradable=True, metadata_source="TEST",
    )
    from futures.portfolio_state import FuturesPaperStateStore
    _apply_fill_with_order(store,
        spec=other, fill_id="other-open", order_id="other-order",
        side="BUY", quantity=1, price="100", fee="1",
    )
    manager.contracts[other.symbol] = other
    result = manager.process_symbol(
        "SI-3.27@RTSX", now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )
    assert result["status"] == "MANAGED"
    assert store.get_position(spec.symbol).quantity == 4
    assert store.get_position(other.symbol).quantity == 1


def test_exit_manager_rejects_unqualified_symbol(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(89, 90))
    result = manager.process_symbol(
        "SI-3.27", now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )
    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_CONTRACT_SYMBOL_NOT_EXACT"
    assert store.get_position(spec.symbol).quantity == 4


def test_exit_recovers_unfilled_commit_then_retries_with_new_order_id(tmp_path, monkeypatch):
    import pytest
    import futures.paper_exit_manager as exit_module

    manager, store, spec = _manager(tmp_path, _book(89, 90))
    now = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)
    unfilled_report = FuturesPaperExecutionReport(
        symbol=spec.symbol, side="SELL", requested_quantity=4,
        filled_quantity=0, remaining_quantity=4, status="UNFILLED",
        average_price=None, total_fee=Decimal("0"), fills=(),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
        reason="SIMULATED_NO_EXECUTABLE_DEPTH",
    )
    original_simulator = exit_module.simulate_futures_market_order
    monkeypatch.setattr(exit_module, "simulate_futures_market_order", lambda **_kwargs: unfilled_report)
    original_save = manager.states.save
    calls = {"count": 0}

    def crash_after_commit(symbol, state):
        calls["count"] += 1
        if calls["count"] == 2:
            raise RuntimeError("simulated process crash after ledger commit")
        return original_save(symbol, state)

    manager.states.save = crash_after_commit
    with pytest.raises(RuntimeError, match="after ledger commit"):
        manager.process_symbol("SI-3.27@RTSX", now=now, now_monotonic=100.1)

    prior = tuple(order for order in store.list_orders() if order.order_id.startswith("paper-exit-"))
    assert len(prior) == 1
    assert prior[0].status == "CANCELLED"
    assert store.get_position(spec.symbol).quantity == 4

    restarted = _restart_exit_manager(tmp_path, spec, _book(89, 90, received=102.0))
    recovered = restarted.process_symbol(
        spec.symbol, now=now.replace(second=2), now_monotonic=102.1,
    )
    assert recovered["status"] == "EXIT_RECOVERED_PARTIAL"
    assert store.get_position(spec.symbol).quantity == 4
    assert len([o for o in store.list_orders() if o.order_id.startswith("paper-exit-")]) == 1

    monkeypatch.setattr(exit_module, "simulate_futures_market_order", original_simulator)
    restarted.research.book = _book(89, 90, received=104.0)
    retried = restarted.process_symbol(
        spec.symbol, now=now.replace(second=4), now_monotonic=104.1,
    )
    assert retried["status"] == "EXIT_FILLED"
    assert store.get_position(spec.symbol) is None
    orders = tuple(order for order in store.list_orders() if order.order_id.startswith("paper-exit-"))
    assert len(orders) == 2
    assert orders[0].order_id != orders[1].order_id
    assert orders[1].status == "FILLED"

def test_exit_manager_blocks_book_prices_outside_verified_tick_bands(tmp_path):
    from futures.contracts import PriceTickBand

    manager, store, base_spec = _manager(tmp_path, _book(89, 90))
    spec = FuturesContractSpec(
        symbol=base_spec.symbol, exchange=base_spec.exchange, currency=base_spec.currency,
        price_tick=Decimal("1"), tick_value=Decimal("1"),
        price_tick_bands=(
            PriceTickBand(min_price=Decimal("100"), max_price=None, tick=Decimal("5")),
        ),
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("100"), initial_margin_short=Decimal("100"),
        expiration_date=base_spec.expiration_date, last_trade_date=base_spec.last_trade_date,
        is_tradable=True, metadata_source="VERIFIED", tick_value_source="VERIFIED",
    )
    manager.contracts[spec.symbol] = spec
    result = manager.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )
    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_BOOK_OFF_TICK"
    assert store.get_position(spec.symbol).quantity == 4


def test_stale_book_never_generates_exit_fill(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(89,90,received=1))
    result = manager.process_symbol("SI-3.27@RTSX", now=datetime(2026,12,8,10,tzinfo=timezone.utc), now_monotonic=100)
    assert result["status"] == "BLOCKED"
    assert store.get_position(spec.symbol).quantity == 4


def test_take_profit_closes_position(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(121,122))
    result = manager.process_symbol("SI-3.27@RTSX", now=datetime(2026,12,8,10,tzinfo=timezone.utc), now_monotonic=100.1)
    assert result["reason"] == "TAKE_PROFIT"
    assert store.get_position(spec.symbol) is None


def test_exit_state_survives_restart(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101,102))
    now = datetime(2026,12,8,10,tzinfo=timezone.utc)
    manager.process_symbol("SI-3.27@RTSX", now=now, now_monotonic=100.1)
    restarted = FuturesPaperExitManager(
        store=FuturesPaperStateStore(tmp_path / "paper.sqlite"), research=_Research(_book(102,103)),
        contracts={spec.symbol:spec}, paper_policy=_policy(),
        exit_profiles={spec.symbol: {
            "stop_distance_ticks":10, "take_profit_r":"2", "breakeven_arm_r":"0.75",
            "breakeven_buffer_ticks":0, "trailing_arm_r":"1.5", "trailing_distance_r":"0.75",
            "partial_profit_arm_r":"0.5", "partial_profit_fraction":"0.5",
            "retry_interval_sec":"1", "source":"TEST_VERIFIED", "verified":True,
        }}, session_calendar=_sessions(),
    )
    assert restarted.states.get(spec.symbol)["stop_price"] == "90"


def test_breakeven_and_trailing_stop_only_move_in_protective_direction(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(108,109))
    manager.profiles[spec.symbol] = _profile(partial_profit_arm_r="2.0")
    now = datetime(2026,12,8,10,tzinfo=timezone.utc)
    result = manager.process_symbol("SI-3.27@RTSX", now=now, now_monotonic=100.1)
    assert result["status"] == "MANAGED"
    state = manager.states.get(spec.symbol)
    assert state["breakeven_armed"] is True
    assert Decimal(state["stop_price"]) == Decimal("100")
    manager.research.book = _book(116,117,received=101.0)
    result = manager.process_symbol("SI-3.27@RTSX", now=now, now_monotonic=101.1)
    assert result["status"] == "MANAGED"
    state = manager.states.get(spec.symbol)
    assert state["trailing_armed"] is True
    assert Decimal(state["stop_price"]) >= Decimal("108")


def test_exit_retries_after_depth_partial_fill_without_losing_remaining_position(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(89,90))
    manager.research.book = _book(89,90)
    manager.research.book = OrderBookState(
        symbol="SI-3.27@RTSX", bids=(BookLevel(Decimal("89"), Decimal("1")),),
        asks=(BookLevel(Decimal("90"), Decimal("10")),),
        event_time=datetime(2026,12,8,10,tzinfo=timezone.utc),
        received_monotonic=100.0, quantity_unit="CONTRACTS",
    )
    now = datetime(2026,12,8,10,tzinfo=timezone.utc)
    first = manager.process_symbol("SI-3.27@RTSX", now=now, now_monotonic=100.1)
    assert first["filled_quantity"] == 1
    assert store.get_position(spec.symbol).quantity == 3
    manager.research.book = OrderBookState(
        symbol="SI-3.27@RTSX", bids=(BookLevel(Decimal("88"), Decimal("10")),),
        asks=(BookLevel(Decimal("89"), Decimal("10")),),
        event_time=datetime(2026,12,8,10,0,2,tzinfo=timezone.utc),
        received_monotonic=102.0, quantity_unit="CONTRACTS",
    )
    second = manager.process_symbol("SI-3.27@RTSX", now=now.replace(second=2), now_monotonic=102.1)
    assert second["status"] == "EXIT_FILLED"
    assert store.get_position(spec.symbol) is None


def test_mfe_mae_are_persisted_without_exit(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(105,106))
    manager.profiles[spec.symbol] = _profile(partial_profit_arm_r="2.0")
    result = manager.process_symbol(
        "SI-3.27@RTSX", now=datetime(2026,12,8,10,tzinfo=timezone.utc), now_monotonic=100.1
    )
    assert result["status"] == "MANAGED"
    state = manager.states.get(spec.symbol)
    assert Decimal(state["mfe_ticks"]) == Decimal("5")
    assert Decimal(state["mfe_r"]) == Decimal("0.5")
    assert Decimal(state["mae_ticks"]) == Decimal("0")


def test_final_exit_writes_mfe_vs_realized_pnl_outcome(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(121,122))
    result = manager.process_symbol(
        "SI-3.27@RTSX", now=datetime(2026,12,8,10,tzinfo=timezone.utc), now_monotonic=100.1
    )
    assert result["status"] == "EXIT_FILLED"
    outcomes = manager.states.list_outcomes()
    assert len(outcomes) == 1
    assert outcomes[0]["exit_reason"] == "TAKE_PROFIT"
    assert Decimal(outcomes[0]["mfe_ticks"]) >= Decimal("21")
    assert "realized_net_pnl" in outcomes[0]
    assert store.audit_ledger().consistent


def test_exit_outcome_realized_pnl_must_match_completed_trade_cycle(tmp_path):
    import json
    manager, store, spec = _manager(tmp_path, _book(121,122))
    manager.process_symbol(
        spec.symbol, now=datetime(2026,12,8,10,tzinfo=timezone.utc), now_monotonic=100.1
    )
    assert store.audit_ledger().consistent

    with sqlite3.connect(store.database_path) as db:
        row = db.execute(
            "SELECT id, payload_json FROM futures_paper_exit_outcomes"
        ).fetchone()
        payload = json.loads(row[1])
        payload["realized_net_pnl"] = str(Decimal(payload["realized_net_pnl"]) + Decimal("1"))
        db.execute(
            "UPDATE futures_paper_exit_outcomes SET payload_json=? WHERE id=?",
            (json.dumps(payload, sort_keys=True, separators=(",", ":")), row[0]),
        )

    audit = store.audit_ledger()
    assert not audit.consistent
    assert any(
        issue.startswith("EXIT_OUTCOME_REALIZED_PNL_MISMATCH:")
        for issue in audit.issues
    )


def test_fill_timestamp_must_fall_inside_order_lifecycle(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(
        order_id="fill-window", symbol=_spec().symbol, side="BUY", quantity=1,
        created_at="2026-01-01T10:00:00+00:00",
    )
    _apply_fill_with_order(store,
        spec=_spec(), fill_id="fill-window-id", order_id="fill-window",
        side="BUY", quantity=1, price="100", fee="0",
    )
    with sqlite3.connect(store.database_path) as db:
        raw = db.execute(
            "SELECT applied_at FROM fills WHERE fill_id='fill-window-id'"
        ).fetchone()[0]
        applied = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        created = (applied + timedelta(seconds=1)).isoformat()
        updated = (applied + timedelta(seconds=2)).isoformat()
        db.execute(
            "UPDATE orders SET created_at=?, updated_at=? WHERE order_id=?",
            (created, updated, "fill-window"),
        )

    audit = store.audit_ledger()
    assert not audit.consistent
    assert any(
        issue.startswith("FILL_BEFORE_ORDER_CREATED:fill-window-id:")
        for issue in audit.issues
    )


def test_fill_after_order_update_is_rejected_by_ledger_audit(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(
        order_id="fill-window-late", symbol=_spec().symbol, side="BUY", quantity=1,
        created_at="2026-01-01T10:00:00+00:00",
    )
    _apply_fill_with_order(store,
        spec=_spec(), fill_id="fill-window-late-id", order_id="fill-window-late",
        side="BUY", quantity=1, price="100", fee="0",
    )
    with sqlite3.connect(store.database_path) as db:
        raw = db.execute(
            "SELECT applied_at FROM fills WHERE fill_id='fill-window-late-id'"
        ).fetchone()[0]
        applied = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        created = (applied - timedelta(seconds=2)).isoformat()
        updated = (applied - timedelta(seconds=1)).isoformat()
        db.execute(
            "UPDATE orders SET created_at=?, updated_at=? WHERE order_id=?",
            (created, updated, "fill-window-late"),
        )

    audit = store.audit_ledger()
    assert not audit.consistent
    assert any(
        issue.startswith("FILL_AFTER_ORDER_UPDATE:fill-window-late-id:")
        for issue in audit.issues
    )


def test_exit_outcome_cycle_pnl_remains_consistent_after_partial_profit(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(106,107))
    partial = manager.process_symbol(
        spec.symbol, now=datetime(2026,12,8,10,tzinfo=timezone.utc), now_monotonic=100.1
    )
    assert partial["status"] == "EXIT_PARTIAL_OR_PENDING"
    assert store.get_position(spec.symbol).quantity == 2

    manager.research.book = _book(121,122,received=101.0)
    final = manager.process_symbol(
        spec.symbol, now=datetime(2026,12,8,10,0,1,tzinfo=timezone.utc), now_monotonic=101.1
    )
    assert final["status"] == "EXIT_FILLED"
    assert store.audit_ledger().consistent



def test_adaptive_flow_weakening_exits_only_after_confirmations(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(105,106))
    manager.profiles[spec.symbol] = _profile(partial_profit_arm_r="2.0", adaptive={
        "enabled": True, "flow_support_threshold": "0.05",
        "weakening_observations": 2, "scenario_reversal_confirmations": 2,
        "atr_trailing_multiplier": "1.5", "source": "TEST_VERIFIED", "verified": True,
    })
    flow = SimpleNamespace(
        valid=True, queue_imbalance=-0.2, trade_data_available=True,
        trade_data_fresh=True, trade_imbalance=-0.1,
    )
    observation = SimpleNamespace(order_flow=flow, structure=None, scenario=None)
    now = datetime(2026,12,8,10,tzinfo=timezone.utc)
    first = manager.process_symbol("SI-3.27@RTSX", now=now, now_monotonic=100.1, observation=observation)
    assert first["status"] == "MANAGED"
    manager.research.book = _book(105,106,received=101)
    second = manager.process_symbol("SI-3.27@RTSX", now=now, now_monotonic=101.1, observation=observation)
    assert second["reason"] == "ORDER_FLOW_MOMENTUM_WEAKENED"
    assert second["status"] == "EXIT_FILLED"


def test_adaptive_atr_trailing_tightens_but_never_loosens_stop(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(116,117))
    manager.profiles[spec.symbol] = _profile(
        partial_profit_arm_r="2.0",
        adaptive={
            "enabled": True, "flow_support_threshold": "0.05",
            "weakening_observations": 3, "scenario_reversal_confirmations": 2,
            "atr_trailing_multiplier": "1.5",
            "source": "TEST_VERIFIED", "verified": True,
        },
    )
    observation = SimpleNamespace(
        order_flow=None, scenario=None,
        structure=SimpleNamespace(atr=Decimal("2")),
    )
    now = datetime(2026,12,8,10,tzinfo=timezone.utc)
    result = manager.process_symbol(
        "SI-3.27@RTSX", now=now, now_monotonic=100.1, observation=observation
    )
    assert result["status"] == "MANAGED"
    state = manager.states.get(spec.symbol)
    assert Decimal(state["stop_price"]) == Decimal("113")
    assert Decimal(state["liquidity_coverage_ratio"]) >= Decimal("1")


def test_exit_outcome_recording_is_idempotent_by_paper_order_id(tmp_path):
    from futures.paper_exit_manager import FuturesPaperExitStateStore, FuturesPaperExitError
    import pytest

    states = FuturesPaperExitStateStore(tmp_path / "exit-state.sqlite")
    outcome = {
        "paper_order_id": "paper-exit-test-1",
        "exit_reason": "TAKE_PROFIT",
        "realized_net_pnl": "12.5",
    }
    states.record_outcome("SI-3.27@RTSX", outcome)
    states.record_outcome("SI-3.27@RTSX", outcome)
    assert len(states.list_outcomes()) == 1
    with pytest.raises(FuturesPaperExitError, match="different exit outcome"):
        states.record_outcome("SI-3.27@RTSX", {
            **outcome, "realized_net_pnl": "999",
        })



def _restart_exit_manager(tmp_path, spec, book):
    return FuturesPaperExitManager(
        store=FuturesPaperStateStore(tmp_path / "paper.sqlite"),
        research=_Research(book), contracts={spec.symbol: spec},
        paper_policy=_policy(), exit_profiles={spec.symbol: {
            "stop_distance_ticks": 10, "take_profit_r": "2",
            "breakeven_arm_r": "0.75", "breakeven_buffer_ticks": 0,
            "trailing_arm_r": "1.5", "trailing_distance_r": "0.75",
            "partial_profit_arm_r": "0.5", "partial_profit_fraction": "0.5",
            "retry_interval_sec": "1", "source": "TEST_VERIFIED", "verified": True,
        }}, session_calendar=_sessions(),
    )


def test_exit_partial_commit_is_recovered_without_second_execution(tmp_path, monkeypatch):
    import pytest

    manager, store, spec = _manager(tmp_path, _book(121, 122))
    manager.research.book = OrderBookState(
        symbol=spec.symbol, quantity_unit="CONTRACTS",
        bids=(BookLevel(Decimal("121"), Decimal("1")),),
        asks=(BookLevel(Decimal("122"), Decimal("10")),),
        is_snapshot=True, received_monotonic=100.0,
        event_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
    )
    original_save = manager.states.save
    calls = {"count": 0}

    def crash_after_commit(symbol, state):
        calls["count"] += 1
        if calls["count"] == 2:
            raise RuntimeError("crash after execution commit")
        return original_save(symbol, state)

    manager.states.save = crash_after_commit
    with pytest.raises(RuntimeError, match="after execution commit"):
        manager.process_symbol(
            spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
            now_monotonic=100.1,
        )
    exit_orders = [order for order in store.list_orders() if order.order_id.startswith("paper-exit-")]
    assert len(exit_orders) == 1
    assert store.get_position(spec.symbol).quantity == 3

    restarted = _restart_exit_manager(tmp_path, spec, _book(120, 121, received=101.0))
    recovered = restarted.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, 0, 2, tzinfo=timezone.utc),
        now_monotonic=101.1,
    )
    assert recovered["status"] == "EXIT_RECOVERED_PARTIAL"
    assert store.get_position(spec.symbol).quantity == 3
    assert len([o for o in store.list_orders() if o.order_id.startswith("paper-exit-")]) == 1
    assert restarted.states.get(spec.symbol).get("pending_exit") is None


def test_final_exit_commit_recovers_outcome_after_crash_before_recording(tmp_path, monkeypatch):
    import pytest

    manager, store, spec = _manager(tmp_path, _book(121, 122))
    original_record = manager.states.record_outcome

    def crash_before_outcome(symbol, outcome):
        raise RuntimeError("crash before outcome persistence")

    manager.states.record_outcome = crash_before_outcome
    with pytest.raises(RuntimeError, match="before outcome persistence"):
        manager.process_symbol(
            spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
            now_monotonic=100.1,
        )
    assert store.get_position(spec.symbol) is None
    assert manager.states.get(spec.symbol)["pending_exit"]["order_id"]

    # A different contract closes while the exit sidecar is awaiting recovery.
    # Recovery must still persist this SI cycle's own realized PnL.
    from dataclasses import replace
    unrelated = replace(spec, symbol="BR-3.27@RTSX")
    store.record_order(
        order_id="recovery-unrelated-open-order", symbol=unrelated.symbol,
        side="BUY", quantity=1,
    )
    _apply_fill_with_order(store,
        spec=unrelated, fill_id="recovery-unrelated-open-fill",
        order_id="recovery-unrelated-open-order", side="BUY",
        quantity=1, price="100", fee="0",
    )
    store.record_order(
        order_id="recovery-unrelated-close-order", symbol=unrelated.symbol,
        side="SELL", quantity=1,
    )
    _apply_fill_with_order(store,
        spec=unrelated, fill_id="recovery-unrelated-close-fill",
        order_id="recovery-unrelated-close-order", side="SELL",
        quantity=1, price="90", fee="0",
    )

    restarted = _restart_exit_manager(tmp_path, spec, _book(120, 121, received=101.0))
    recovered = restarted.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, 0, 2, tzinfo=timezone.utc),
        now_monotonic=101.1,
    )
    assert recovered["status"] == "EXIT_RECOVERED"
    outcomes = restarted.states.list_outcomes()
    assert len(outcomes) == 1
    assert outcomes[0]["paper_order_id"] == recovered["paper_order_id"]
    assert Decimal(outcomes[0]["realized_net_pnl"]) == Decimal("80")
    assert restarted.states.get(spec.symbol) is None
    assert store.audit_ledger().consistent


def test_invalid_exit_recovery_intent_fails_closed_and_preserves_state(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    state = manager._initial_state(
        store.get_position(spec.symbol), manager.profiles[spec.symbol], spec,
        store.get_position_cycle_id(spec.symbol),
    )
    state["pending_exit"] = {
        "order_id": "paper-exit-invalid",
        "reason": "TAKE_PROFIT",
        "revision": "not-an-integer",
        "created_at": datetime(2026, 12, 8, 10, tzinfo=timezone.utc).isoformat(),
        "realized_before": "0",
        "position_realized_before": "0",
    }
    manager.states.save(spec.symbol, state)

    result = manager.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_RECOVERY_INTENT_INVALID"
    assert manager.states.get(spec.symbol)["pending_exit"]["order_id"] == "paper-exit-invalid"
    assert store.get_position(spec.symbol).quantity == 4


def test_missing_exit_report_with_closed_position_preserves_recovery_intent(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    state = manager._initial_state(
        store.get_position(spec.symbol), manager.profiles[spec.symbol], spec,
        store.get_position_cycle_id(spec.symbol),
    )
    state["pending_exit"] = {
        "schema_version": 1,
        "order_id": "paper-exit-missing-report",
        "reason": "TAKE_PROFIT",
        "revision": 0,
        "created_at": datetime(2026, 12, 8, 10, tzinfo=timezone.utc).isoformat(),
        "position_cycle_id": state["position_cycle_id"],
        "position_side": "BUY",
        "position_quantity": 4,
        "exit_side": "SELL",
        "requested_quantity": 4,
        "realized_before": "0",
        "position_realized_before": "0",
    }
    manager.states.save(spec.symbol, state)
    _apply_fill_with_order(store,
        spec=spec, fill_id="external-close", order_id="external-close",
        side="SELL", quantity=4, price="100", fee="0",
    )

    result = manager.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_RECOVERY_REPORT_MISSING_POSITION_CLOSED"
    assert manager.states.get(spec.symbol)["pending_exit"]["order_id"] == "paper-exit-missing-report"


def test_missing_exit_report_does_not_clear_intent_for_a_new_position_cycle(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    original_position = store.get_position(spec.symbol)
    original_cycle = store.get_position_cycle_id(spec.symbol)
    state = manager._initial_state(
        original_position, manager.profiles[spec.symbol], spec, original_cycle,
    )
    state["pending_exit"] = {
        "schema_version": 1,
        "order_id": "paper-exit-old-cycle-without-report",
        "reason": "STOP_LOSS",
        "revision": 0,
        "created_at": datetime(2026, 12, 8, 10, tzinfo=timezone.utc).isoformat(),
        "position_cycle_id": original_cycle,
        "position_side": original_position.side,
        "position_quantity": original_position.quantity,
        "exit_side": "SELL",
        "requested_quantity": original_position.quantity,
    }
    manager.states.save(spec.symbol, state)

    _apply_fill_with_order(store,
        spec=spec, fill_id="old-cycle-close", order_id="old-cycle-close",
        side="SELL", quantity=original_position.quantity, price="100", fee="0",
    )
    _apply_fill_with_order(store,
        spec=spec, fill_id="new-cycle-open", order_id="new-cycle-open",
        side="BUY", quantity=2, price="101", fee="0",
    )
    assert store.get_position_cycle_id(spec.symbol) == "new-cycle-open"

    result = manager.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_RECOVERY_POSITION_CYCLE_MISMATCH"
    assert manager.states.get(spec.symbol)["pending_exit"]["order_id"] == (
        "paper-exit-old-cycle-without-report"
    )
    assert store.get_position(spec.symbol).quantity == 2


def test_recovery_blocks_order_without_immutable_execution_report(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    state = manager._initial_state(
        store.get_position(spec.symbol), manager.profiles[spec.symbol], spec,
        store.get_position_cycle_id(spec.symbol),
    )
    state["pending_exit"] = {
        "schema_version": 1,
        "order_id": "paper-exit-orphan-order",
        "reason": "TAKE_PROFIT",
        "revision": 0,
        "created_at": datetime(2026, 12, 8, 10, tzinfo=timezone.utc).isoformat(),
        "position_cycle_id": state["position_cycle_id"],
        "position_side": "BUY",
        "position_quantity": 4,
        "exit_side": "SELL",
        "requested_quantity": 4,
        "realized_before": "0",
        "position_realized_before": "0",
    }
    manager.states.save(spec.symbol, state)
    store.record_order(
        order_id="paper-exit-orphan-order", symbol=spec.symbol,
        side="SELL", quantity=4,
    )

    result = manager.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_RECOVERY_ORDER_WITHOUT_REPORT"
    assert manager.states.get(spec.symbol)["pending_exit"]["order_id"] == "paper-exit-orphan-order"
    assert store.get_position(spec.symbol).quantity == 4


def test_recovery_blocks_report_that_does_not_match_pending_exit_intent(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    state = manager._initial_state(
        store.get_position(spec.symbol), manager.profiles[spec.symbol], spec,
        store.get_position_cycle_id(spec.symbol),
    )
    state["pending_exit"] = {
        "schema_version": 1,
        "order_id": "paper-exit-intent-mismatch",
        "reason": "TAKE_PROFIT",
        "revision": 0,
        "created_at": datetime(2026, 12, 8, 10, tzinfo=timezone.utc).isoformat(),
        "position_cycle_id": state["position_cycle_id"],
        "position_side": "BUY",
        "position_quantity": 4,
        "exit_side": "SELL",
        "requested_quantity": 4,
        "realized_before": "0",
        "position_realized_before": "0",
    }
    manager.states.save(spec.symbol, state)
    report = FuturesPaperExecutionReport(
        symbol=spec.symbol, side="BUY", requested_quantity=4,
        filled_quantity=0, remaining_quantity=4, status="UNFILLED",
        average_price=None, total_fee=Decimal("0"), fills=tuple(),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
        slippage_ticks=Decimal("0"), reason="NO_LIQUIDITY",
    )
    manager.execution.commit_report(spec=spec, order_id="paper-exit-intent-mismatch", report=report)

    result = manager.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_RECOVERY_INTENT_ORDER_MISMATCH"
    assert manager.states.get(spec.symbol)["pending_exit"]["order_id"] == "paper-exit-intent-mismatch"
    assert store.get_position(spec.symbol).quantity == 4


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("schema_version", 2),
        ("position_cycle_id", None),
        ("position_side", "SELL"),
        ("exit_side", "BUY"),
        ("position_quantity", 0),
        ("requested_quantity", 5),
    ],
)
def test_exit_recovery_rejects_incomplete_or_overclosing_intent(
    tmp_path, field, value,
):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    position = store.get_position(spec.symbol)
    cycle_id = store.get_position_cycle_id(spec.symbol)
    state = manager._initial_state(
        position, manager.profiles[spec.symbol], spec, cycle_id,
    )
    pending = {
        "schema_version": 1,
        "order_id": "paper-exit-invalid-identity",
        "reason": "TAKE_PROFIT",
        "revision": 0,
        "created_at": datetime(2026, 12, 8, 10, tzinfo=timezone.utc).isoformat(),
        "position_cycle_id": cycle_id,
        "position_side": position.side,
        "position_quantity": position.quantity,
        "exit_side": "SELL",
        "requested_quantity": position.quantity,
    }
    pending[field] = value
    state["pending_exit"] = pending
    manager.states.save(spec.symbol, state)

    result = manager.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_RECOVERY_INTENT_INVALID"
    assert manager.states.get(spec.symbol)["pending_exit"] == pending
    assert store.get_position(spec.symbol).quantity == position.quantity
    assert store.get_order("paper-exit-invalid-identity") is None


def test_exit_recovery_rejects_report_that_would_reverse_original_position(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    position = store.get_position(spec.symbol)
    cycle_id = store.get_position_cycle_id(spec.symbol)
    state = manager._initial_state(
        position, manager.profiles[spec.symbol], spec, cycle_id,
    )
    state["pending_exit"] = {
        "schema_version": 1,
        "order_id": "paper-exit-overclose-report",
        "reason": "TAKE_PROFIT",
        "revision": 0,
        "created_at": datetime(2026, 12, 8, 10, tzinfo=timezone.utc).isoformat(),
        "position_cycle_id": cycle_id,
        "position_side": position.side,
        "position_quantity": position.quantity,
        "exit_side": "SELL",
        "requested_quantity": position.quantity + 1,
    }
    manager.states.save(spec.symbol, state)
    report = FuturesPaperExecutionReport(
        symbol=spec.symbol, side="SELL", requested_quantity=position.quantity + 1,
        filled_quantity=0, remaining_quantity=position.quantity + 1, status="UNFILLED",
        average_price=None, total_fee=Decimal("0"), fills=tuple(),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
        slippage_ticks=Decimal("0"), reason="NO_LIQUIDITY",
    )
    manager.execution.commit_report(
        spec=spec, order_id="paper-exit-overclose-report", report=report,
    )

    result = manager.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXIT_RECOVERY_INTENT_INVALID"
    assert store.get_position(spec.symbol).quantity == position.quantity
    assert store.get_order("paper-exit-overclose-report").status == "CANCELLED"


def test_exit_manager_handles_contract_without_verified_monetary_tick_value(tmp_path):
    from dataclasses import replace

    manager, store, spec = _manager(tmp_path, _book(101, 102))
    unpriced_spec = replace(spec, tick_value=None, tick_value_source="UNKNOWN")
    manager.contracts[spec.symbol] = unpriced_spec

    result = manager.process_symbol(
        spec.symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )

    assert result["status"] == "MANAGED"
    state = manager.states.get(spec.symbol)
    assert "mfe_ticks" in state
    assert "mae_ticks" in state
    assert "mfe_net_per_contract" not in state
    assert store.get_position(spec.symbol).quantity == 4


def test_same_side_average_cannot_invert_persisted_exit_bracket(tmp_path):
    import pytest

    for added_price in ("70", "150"):
        case_dir = tmp_path / added_price
        manager, store, spec = _manager(case_dir, _book(101, 102))
        now = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)
        assert manager.process_symbol(
            spec.symbol, now=now, now_monotonic=100.1,
        )["status"] == "MANAGED"

        store.record_order(
            order_id=f"average-{added_price}", symbol=spec.symbol,
            side="BUY", quantity=4,
        )
        _apply_fill_with_order(store,
            spec=spec, fill_id=f"average-fill-{added_price}",
            order_id=f"average-{added_price}", side="BUY",
            quantity=4, price=added_price, fee="0",
        )
        prior_state = manager.states.get(spec.symbol)

        # Refresh the book so this test reaches bracket rebasing rather than
        # failing earlier on the manager's stale-book safety gate.
        manager.research.book = _book(101, 102, received=102.0)
        result = manager.process_symbol(
            spec.symbol, now=now.replace(second=2), now_monotonic=102.1,
        )

        assert result["status"] == "BLOCKED"
        assert result["reason"] == "EXIT_STATE_REBASE_LEVEL_INVALID"
        assert manager.states.get(spec.symbol) == prior_state
        assert store.get_position(spec.symbol).quantity == 8
        assert not [
            order for order in store.list_orders()
            if order.order_id.startswith("paper-exit-")
        ]


def test_exit_processing_is_serialized_per_contract(tmp_path, monkeypatch):
    import threading

    manager, _, spec = _manager(tmp_path, _book("100", "101"))
    first_entered = threading.Event()
    release_first = threading.Event()
    second_entered = threading.Event()
    calls = []

    def controlled(symbol, *, now, now_monotonic, observation=None):
        calls.append(threading.current_thread().name)
        if len(calls) == 1:
            first_entered.set()
            assert release_first.wait(2)
        else:
            second_entered.set()
        return {"symbol": symbol, "status": "MANAGED"}

    monkeypatch.setattr(manager, "_process_symbol_unlocked", controlled)
    moment = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)
    first = threading.Thread(
        target=manager.process_symbol,
        kwargs={"symbol": spec.symbol, "now": moment, "now_monotonic": 100.1},
        name="first-exit",
    )
    second = threading.Thread(
        target=manager.process_symbol,
        kwargs={"symbol": spec.symbol, "now": moment, "now_monotonic": 100.2},
        name="second-exit",
    )
    first.start()
    assert first_entered.wait(2)
    second.start()
    assert not second_entered.wait(0.05)
    release_first.set()
    first.join(2)
    second.join(2)
    assert not first.is_alive()
    assert not second.is_alive()
    assert second_entered.is_set()
    assert calls == ["first-exit", "second-exit"]


def test_exit_outcome_order_id_is_globally_idempotent_across_symbols(tmp_path):
    import pytest
    from futures.paper_exit_manager import FuturesPaperExitError, FuturesPaperExitStateStore

    database = tmp_path / "global-exit-outcome.sqlite"
    first = FuturesPaperExitStateStore(database)
    second = FuturesPaperExitStateStore(database)
    outcome = {
        "paper_order_id": "paper-exit-global-id",
        "exit_reason": "TAKE_PROFIT",
        "realized_net_pnl": "12.5",
    }

    first.record_outcome("SI-3.27@RTSX", outcome)
    second.record_outcome("SI-3.27@RTSX", outcome)
    assert len(second.list_outcomes()) == 1

    with pytest.raises(FuturesPaperExitError, match="different exit outcome"):
        second.record_outcome("BR-3.27@RTSX", outcome)

    with pytest.raises(FuturesPaperExitError, match="different exit outcome"):
        second.record_outcome(
            "SI-3.27@RTSX",
            {**outcome, "realized_net_pnl": "999"},
        )

    rows = second.list_outcomes()
    assert len(rows) == 1
    assert rows[0]["symbol"] == "SI-3.27@RTSX"


def test_exit_outcome_global_idempotency_survives_store_restart(tmp_path):
    from futures.paper_exit_manager import FuturesPaperExitStateStore

    database = tmp_path / "restart-exit-outcome.sqlite"
    outcome = {
        "paper_order_id": "paper-exit-restart-global",
        "exit_reason": "STOP_LOSS",
        "realized_net_pnl": "-3.25",
    }
    FuturesPaperExitStateStore(database).record_outcome("SI-3.27@RTSX", outcome)

    restarted = FuturesPaperExitStateStore(database)
    restarted.record_outcome("SI-3.27@RTSX", outcome)
    assert len(restarted.list_outcomes()) == 1


def test_ledger_audit_accepts_precommit_exit_intent_and_blocks_orphan_order(tmp_path):
    import json
    import sqlite3

    manager, store, spec = _manager(tmp_path, _book(101, 102))
    position = store.get_position(spec.symbol)
    state = manager._initial_state(
        position, manager.profiles[spec.symbol], spec,
        store.get_position_cycle_id(spec.symbol),
    )
    state["pending_exit"] = {
        "schema_version": 1,
        "order_id": "paper-exit-audit-precommit",
        "reason": "TAKE_PROFIT",
        "revision": 0,
        "created_at": datetime(2026, 12, 8, 10, tzinfo=timezone.utc).isoformat(),
        "position_cycle_id": state["position_cycle_id"],
        "position_side": position.side,
        "position_quantity": position.quantity,
        "exit_side": "SELL",
        "requested_quantity": position.quantity,
        "realized_before": "0",
        "position_realized_before": "0",
    }
    manager.states.save(spec.symbol, state)

    assert store.audit_ledger().consistent

    store.record_order(
        order_id="paper-exit-audit-precommit", symbol=spec.symbol,
        side="SELL", quantity=position.quantity,
    )
    audit = store.audit_ledger()
    assert not audit.consistent
    assert any("PENDING_EXIT_ORDER_REPORT_PAIR_INCOMPLETE" in issue for issue in audit.issues)


def test_ledger_audit_rejects_exit_outcome_without_terminal_paper_order(tmp_path):
    manager, store, spec = _manager(tmp_path, _book(101, 102))
    manager.states.record_outcome(spec.symbol, {
        "paper_order_id": "paper-exit-outcome-orphan",
        "exit_reason": "TAKE_PROFIT",
        "filled_quantity": 1,
        "realized_net_pnl": "1",
    })

    audit = store.audit_ledger()
    assert not audit.consistent
    assert any("ORPHAN_EXIT_OUTCOME" in issue for issue in audit.issues)


def test_ledger_audit_rejects_exit_outcome_with_unapplied_or_wrong_average_fills(tmp_path):
    import pytest
    from futures.paper_exit_manager import FuturesPaperExitError

    manager, store, spec = _manager(tmp_path, _book(101, 102))
    report = FuturesPaperExecutionReport(
        symbol=spec.symbol, side="SELL", requested_quantity=4,
        filled_quantity=4, remaining_quantity=0, status="FILLED",
        average_price=Decimal("101"), total_fee=Decimal("0"),
        fills=(
            FuturesPaperFill(quantity=2, price=Decimal("100"), fee=Decimal("0"), source="BOOK", exchange_fee=Decimal("0"), broker_commission=Decimal("0")),
            FuturesPaperFill(quantity=2, price=Decimal("102"), fee=Decimal("0"), source="BOOK", exchange_fee=Decimal("0"), broker_commission=Decimal("0")),
        ),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
        slippage_ticks=Decimal("0"), reason="FILLED",
    )
    manager.execution.commit_report(spec=spec, order_id="paper-exit-audit-fills", report=report)
    manager.execution.recover_report(spec=spec, order_id="paper-exit-audit-fills")
    manager.states.record_outcome(spec.symbol, {
        "paper_order_id": "paper-exit-audit-fills",
        "exit_reason": "TAKE_PROFIT",
        "filled_quantity": 4,
        "average_exit_price": "100",
        "realized_net_pnl": "1",
        "mfe_ticks": "2",
        "mfe_r": "1",
        "mae_ticks": "1",
    })

    audit = store.audit_ledger()
    assert not audit.consistent
    assert any("EXIT_OUTCOME_AVERAGE_PRICE_MISMATCH" in issue for issue in audit.issues)


def test_exit_state_store_rejects_stale_cross_instance_updates(tmp_path):
    import pytest
    from futures.paper_exit_manager import FuturesPaperExitError, FuturesPaperExitStateStore

    database = tmp_path / "exit-state-cas.sqlite"
    first = FuturesPaperExitStateStore(database)
    second = FuturesPaperExitStateStore(database)
    first.save("SI-3.27@RTSX", {"revision": 0, "stop_price": "90"})

    stale_snapshot = second.get("SI-3.27@RTSX")
    current_snapshot = first.get("SI-3.27@RTSX")
    assert stale_snapshot["_store_version"] == current_snapshot["_store_version"]

    current_version = current_snapshot["_store_version"]
    current_snapshot["stop_price"] = "95"
    first.save("SI-3.27@RTSX", current_snapshot)
    stale_snapshot["stop_price"] = "92"
    with pytest.raises(FuturesPaperExitError, match="EXIT_STATE_CONCURRENT_UPDATE"):
        second.save("SI-3.27@RTSX", stale_snapshot)

    persisted = second.get("SI-3.27@RTSX")
    assert persisted["stop_price"] == "95"
    assert persisted["_store_version"] == current_version + 1


def test_exit_state_store_migrates_legacy_rows(tmp_path):
    import sqlite3
    from futures.paper_exit_manager import FuturesPaperExitStateStore

    database = tmp_path / "exit-state-legacy.sqlite"
    with sqlite3.connect(database) as db:
        db.execute(
            "CREATE TABLE futures_paper_exit_state ("
            "symbol TEXT PRIMARY KEY, payload_json TEXT NOT NULL, updated_at TEXT NOT NULL)"
        )
        db.execute(
            "INSERT INTO futures_paper_exit_state VALUES(?,?,?)",
            ("SI-3.27@RTSX", '{"revision":0,"stop_price":"90"}', "2026-12-01T00:00:00+00:00"),
        )

    store = FuturesPaperExitStateStore(database)
    state = store.get("SI-3.27@RTSX")
    assert state["stop_price"] == "90"
    assert state["_store_version"] == 1
    state["stop_price"] = "91"
    store.save("SI-3.27@RTSX", state)
    assert store.get("SI-3.27@RTSX")["stop_price"] == "91"

def test_exit_rejects_fractional_adverse_selection_ticks(tmp_path):
    import pytest
    with pytest.raises(ValueError, match="adverse_selection_ticks must be a whole number of ticks"):
        _manager(
            tmp_path, _book(89, 90),
            execution_profiles={"SI-3.27@RTSX": {
                "latency_ms": "10",
                "adverse_selection_ticks": "0.1",
                "slippage_ticks_per_side": "0.1",
            }},
        )


def test_exit_waits_for_post_latency_book_and_applies_configured_execution_costs(tmp_path):
    symbol = "SI-3.27@RTSX"
    execution_profiles = {symbol: {
        "latency_ms": "250",
        "adverse_selection_ticks": "1",
        "slippage_ticks_per_side": "1",
    }}
    manager, store, spec = _manager(
        tmp_path, _book(89, 90, received=100.0),
        execution_profiles=execution_profiles,
    )
    now = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)

    staged = manager.process_symbol(spec.symbol, now=now, now_monotonic=100.1)
    assert staged["status"] == "EXIT_PENDING_LATENCY"
    assert store.get_position(spec.symbol).quantity == 4
    assert manager.states.get(spec.symbol)["pending_latency_exit"]["reason"] == "STOP_LOSS"

    # Repeated processing of the pre-deadline book must not invent a fill.
    waiting = manager.process_symbol(
        spec.symbol, now=now + timedelta(milliseconds=260), now_monotonic=100.36,
    )
    assert waiting["status"] == "EXIT_PENDING_LATENCY"
    assert store.get_position(spec.symbol).quantity == 4

    manager.research.book = _book(88, 89, received=100.36)
    executed = manager.process_symbol(
        spec.symbol, now=now + timedelta(milliseconds=270), now_monotonic=100.37,
    )
    assert executed["status"] == "EXIT_FILLED"
    assert executed["reason"] == "STOP_LOSS"
    assert Decimal(executed["observed_latency_ms"]) == Decimal("260")
    assert executed["configured_latency_ms"] == "250"
    assert executed["adverse_selection_ticks"] == "1"
    assert executed["slippage_ticks"] == "1"
    assert executed["average_price"] == "86"
    assert store.get_position(spec.symbol) is None
    assert manager.status()["counts"]["latency_executed"] == 1
    assert store.audit_ledger().consistent


def test_exit_latency_is_rebased_after_process_restart(tmp_path):
    symbol = "SI-3.27@RTSX"
    execution_profiles = {symbol: {
        "latency_ms": "250",
        "adverse_selection_ticks": "1",
        "slippage_ticks_per_side": "1",
    }}
    first, store, spec = _manager(
        tmp_path, _book(89, 90, received=100.0),
        execution_profiles=execution_profiles,
    )
    now = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)
    staged = first.process_symbol(spec.symbol, now=now, now_monotonic=100.1)
    assert staged["status"] == "EXIT_PENDING_LATENCY"

    # A new manager has a new monotonic-clock generation. It must not reuse
    # the previous process's numeric deadline, even when it looks elapsed.
    second = FuturesPaperExitManager(
        store=store, research=_Research(_book(88, 89, received=1.0)),
        contracts={spec.symbol: spec}, paper_policy=_policy(),
        exit_profiles={spec.symbol: {
            "stop_distance_ticks": 10, "take_profit_r": "2",
            "breakeven_arm_r": "0.75", "breakeven_buffer_ticks": 0,
            "trailing_arm_r": "1.5", "trailing_distance_r": "0.75",
            "partial_profit_arm_r": "0.5", "partial_profit_fraction": "0.5",
            "retry_interval_sec": "1", "source": "TEST_VERIFIED", "verified": True,
        }},
        session_calendar=_sessions(), execution_profiles=execution_profiles,
    )
    rebased = second.process_symbol(
        spec.symbol, now=now + timedelta(seconds=1), now_monotonic=1.1,
    )
    assert rebased["status"] == "EXIT_PENDING_LATENCY"
    assert rebased["restart_rebased"] is True
    assert store.get_position(spec.symbol).quantity == 4

    second.research.book = _book(88, 89, received=1.36)
    executed = second.process_symbol(
        spec.symbol, now=now + timedelta(seconds=1, milliseconds=270),
        now_monotonic=1.37,
    )
    assert executed["status"] == "EXIT_FILLED"
    assert executed["average_price"] == "86"
    assert store.get_position(spec.symbol) is None


def test_final_exit_pnl_is_not_polluted_by_concurrent_other_contract_close(tmp_path, monkeypatch):
    from dataclasses import replace

    manager, store, spec = _manager(tmp_path, _book(121, 122))
    unrelated = replace(spec, symbol="BR-3.27@RTSX")
    original_commit = manager.execution.commit_report

    def commit_after_unrelated_close(**kwargs):
        store.record_order(
            order_id="unrelated-open-order", symbol=unrelated.symbol,
            side="BUY", quantity=1,
        )
        _apply_fill_with_order(store,
            spec=unrelated, fill_id="unrelated-open-fill",
            order_id="unrelated-open-order", side="BUY",
            quantity=1, price="100", fee="0",
        )
        store.record_order(
            order_id="unrelated-close-order", symbol=unrelated.symbol,
            side="SELL", quantity=1,
        )
        _apply_fill_with_order(store,
            spec=unrelated, fill_id="unrelated-close-fill",
            order_id="unrelated-close-order", side="SELL",
            quantity=1, price="90", fee="0",
        )
        return original_commit(**kwargs)

    monkeypatch.setattr(manager.execution, "commit_report", commit_after_unrelated_close)
    result = manager.process_symbol(
        spec.symbol,
        now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        now_monotonic=100.1,
    )

    assert result["status"] == "EXIT_FILLED"
    outcomes = manager.states.list_outcomes()
    assert len(outcomes) == 1
    # (121 - 100) * 4 contracts minus 4 RUB of exit fees.
    assert Decimal(outcomes[0]["realized_net_pnl"]) == Decimal("80")
    assert store.audit_ledger().consistent
