from datetime import date, datetime, timezone
from decimal import Decimal
import sqlite3
from types import SimpleNamespace

def _apply_fill_with_order(store, *, spec, fill_id, order_id, side, quantity, **kwargs):
    if store.get_order(order_id) is None:
        store.record_order(
            order_id=order_id, symbol=spec.symbol, side=side, quantity=quantity,
        )
    return store.apply_fill(
        spec=spec, fill_id=fill_id, order_id=order_id,
        side=side, quantity=quantity, **kwargs,
    )


from futures.contract_registry import FuturesContractRegistry
from futures.contracts import FuturesContractSpec, PriceTickBand
from futures.order_flow import BookLevel, OrderBookState
from futures.paper_pipeline import FuturesPaperPipeline
from futures.paper_runtime import FuturesPaperRuntime
from futures.paper_policy import FuturesPaperRiskConfig
from futures.portfolio_state import FuturesPaperStateStore
from futures.research import FuturesResearchObservation
from futures.research_paper_bridge import FuturesResearchPaperBridge
from futures.scenarios import FuturesScenario


def _spec(**changes):
    values = dict(
        symbol="SI-3.27@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("1"),
        tick_value_source="MOEX_OFFICIAL_FX_FUTURES_PARAMETERS",
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("12000"), initial_margin_short=Decimal("12500"),
        expiration_date=date(2027, 3, 18), last_trade_date=date(2027, 3, 18), is_tradable=True,
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )
    values.update(changes)
    return FuturesContractSpec(**values)


def _book(received=100.0, symbol="SI-3.27@RTSX"):
    return OrderBookState(
        symbol=symbol,
        bids=(BookLevel(Decimal("100"), Decimal("5")),),
        asks=(BookLevel(Decimal("101"), Decimal("5")),),
        event_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        received_monotonic=received, quantity_unit="CONTRACTS",
        is_snapshot=True, source="FINAM_ORDER_BOOK",
    )


def _observation():
    scenario = FuturesScenario(
        symbol="SI-3.27@RTSX", setup="TREND_CONTINUATION", direction="BUY",
        status="SHADOW_READY", reason="TEST", evidence=("FLOW_CONFIRMED",),
        blockers=(), order_flow_source="TEST", structure_source="TEST",
    )
    return FuturesResearchObservation(
        symbol="SI-3.27@RTSX", status="SHADOW_READY", reason="TEST",
        closed_bar_count=10, structure=SimpleNamespace(context=object()),
        order_flow=SimpleNamespace(
            valid=True, quantity_unit="CONTRACTS", trade_quantity_unit="CONTRACTS"
        ),
        scenario=scenario,
    )


def _session_profile(start="10:00", end="18:50"):
    return {
        "timezone": "Europe/Moscow",
        "source": "TEST_VERIFIED_MOEX_SESSION",
        "verified": True,
        "weekly_sessions": {
            "1": [{"start": start, "end": end}],
        },
        "holidays": [],
        "special_sessions": {},
    }


def _runtime(tmp_path, spec=None, book=None, store=None, session_calendars=None):
    class Research:
        def latest_book(self, symbol):
            return book

    store = store or FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    bridge = FuturesResearchPaperBridge(pipeline)
    registry = FuturesContractRegistry()
    if spec is not None:
        registry.replace([spec])
    policy = {
        "enabled": True,
        "starting_equity": "100000",
        "risk_per_trade_pct": "0.00016",
        "max_daily_loss_pct": "0.015",
        "max_margin_utilization_pct": "0.25",
        "max_consecutive_losses": 5,
        "max_open_positions": 2,
        "fees": {
            "SI-3.27@RTSX": {
                "currency": "RUB",

                "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "4",
                "execution_per_contract": "2",
                "exit_per_contract": "2",
                "source": "TEST_VERIFIED_TARIFF",
                "verified": True,
            }
        },
    }
    return FuturesPaperRuntime(
        research=Research(), registry=registry, bridge=bridge,
        paper_policy_config=policy,
        session_calendars=(
            session_calendars if session_calendars is not None
            else {"SI-3.27@RTSX": _session_profile()}
        ),
    ), store


def _run(
    runtime, *, today=date(2026, 12, 8), session_open=True,
    calendar_now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
    adverse_selection_ticks=Decimal("0"),
):
    return runtime.process_observation(
        _observation(),
        signal_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        calendar_now=calendar_now,
        quantity=999, stop_distance_ticks=2,
        fee_round_trip_per_contract=Decimal("4"),
        slippage_ticks_per_side=Decimal("1"),
        execution_fee_per_contract=Decimal("2"),
        books={}, contracts={}, exit_fee_per_contract={},
        starting_equity=Decimal("100000"),
        session_start=datetime(2026, 12, 8, 0, tzinfo=timezone.utc),
        session_end=datetime(2026, 12, 9, 0, tzinfo=timezone.utc),
        today=today, session_open=session_open, now_monotonic=100.5,
        adverse_selection_ticks=adverse_selection_ticks,
    )


def test_runtime_sizes_variable_tick_contract_from_executable_ask(tmp_path):
    symbol = "SI-3.27@RTSX"
    spec = _spec(
        price_tick=Decimal("1"),
        tick_value=None,
        tick_value_source="unknown",
        price_cost=Decimal("2"),
        price_cost_source="TEST_VERIFIED",
        price_tick_bands=(
            PriceTickBand(None, Decimal("100"), Decimal("1")),
            PriceTickBand(Decimal("100"), None, Decimal("5")),
        ),
    )
    book = OrderBookState(
        symbol=symbol,
        bids=(BookLevel(Decimal("105"), Decimal("5")),),
        asks=(BookLevel(Decimal("110"), Decimal("5")),),
        event_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        received_monotonic=100.0,
        quantity_unit="CONTRACTS", is_snapshot=True, source="FINAM_ORDER_BOOK",
    )
    runtime, store = _runtime(tmp_path, spec=spec, book=book)
    result = runtime.process_observation(
        _observation(),
        signal_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        calendar_now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        quantity=999, stop_distance_ticks=1,
        fee_round_trip_per_contract=Decimal("4"),
        slippage_ticks_per_side=Decimal("0"),
        execution_fee_per_contract=Decimal("2"),
        books={}, contracts={}, exit_fee_per_contract={},
        starting_equity=Decimal("100000"),
        session_start=datetime(2026, 12, 8, 0, tzinfo=timezone.utc),
        session_end=datetime(2026, 12, 9, 0, tzinfo=timezone.utc),
        today=date(2026, 12, 8), session_open=True, now_monotonic=100.5,
    )
    # At the executable BUY ask, the verified tick is 5 and its monetary
    # value is 5 * 2 = 10 RUB. Risk is 10 + 4 fees = 14 RUB/contract,
    # within the configured 16 RUB budget; sizing therefore permits one.
    assert spec.tick_value_for(Decimal("110")) == Decimal("10")
    assert result.status == "PAPER_FILLED"
    assert result.report.filled_quantity == 1
    assert result.report.average_price == Decimal("110")
    position = store.get_position(symbol)
    assert position.quantity == 1
    assert position.average_entry_price == Decimal("110")
    assert store.audit_ledger().consistent


def test_runtime_blocks_missing_contract_metadata_without_ledger_mutation(tmp_path):
    runtime, store = _runtime(tmp_path, book=_book())
    result = _run(runtime)
    assert result.status == "BLOCKED"
    assert result.reasons == ("CONTRACT_METADATA_MISSING",)
    assert store.list_orders() == ()


def test_runtime_blocks_unverified_contract_or_missing_book(tmp_path):
    runtime, store = _runtime(
        tmp_path,
        spec=_spec(tick_value=None, tick_value_source="unconfirmed"),
        book=_book(),
    )
    result = _run(runtime)
    assert result.status == "BLOCKED"
    assert "CONTRACT_TICK_VALUE_UNCONFIRMED" in result.reasons
    assert store.list_orders() == ()



def test_runtime_uses_verified_calendar_open_state_when_caller_leaves_flag_unset(tmp_path):
    runtime, store = _runtime(tmp_path, spec=_spec(), book=_book())
    result = _run(runtime, session_open=None)
    assert result.status == "PAPER_FILLED"
    assert result.decision.eligible
    assert store.get_position("SI-3.27@RTSX").quantity == result.report.filled_quantity
    assert store.audit_ledger().consistent


def test_runtime_requires_processing_clock_for_session_gate(tmp_path):
    runtime, store = _runtime(tmp_path, spec=_spec(), book=_book())
    result = _run(runtime, calendar_now=None)
    assert result.status == "BLOCKED"
    assert result.reasons == ("SESSION_CLOCK_REQUIRED",)
    assert store.list_orders() == ()


def test_runtime_uses_processing_clock_not_stale_signal_time(tmp_path):
    runtime, store = _runtime(tmp_path, spec=_spec(), book=_book())
    result = _run(
        runtime, calendar_now=datetime(2026, 12, 8, 20, tzinfo=timezone.utc),
    )
    assert result.status == "BLOCKED"
    assert result.reasons == ("TRADING_SESSION_CLOSED",)
    assert store.list_orders() == ()


def test_runtime_calendar_overrides_external_open_flag_and_window(tmp_path):
    runtime, store = _runtime(
        tmp_path, spec=_spec(), book=_book(),
        session_calendars={"SI-3.27@RTSX": _session_profile(start="14:00", end="15:00")},
    )
    result = _run(runtime, session_open=True)
    assert result.status == "BLOCKED"
    assert result.reasons == ("TRADING_SESSION_CLOSED",)
    assert store.list_orders() == ()


def test_runtime_requires_verified_session_calendar(tmp_path):
    runtime, store = _runtime(
        tmp_path, spec=_spec(), book=_book(), session_calendars={},
    )
    result = _run(runtime, session_open=True)
    assert result.status == "BLOCKED"
    assert result.reasons == ("SESSION_CALENDAR_MISSING",)
    assert store.list_orders() == ()


def test_runtime_uses_exchange_local_date_for_expiry_checks(tmp_path):
    runtime, store = _runtime(
        tmp_path, spec=_spec(last_trade_date=date(2026, 12, 7)), book=_book(),
    )
    # A caller-supplied earlier date cannot mask an already expired contract.
    result = _run(runtime, today=date(2026, 12, 1))
    assert result.status == "BLOCKED"
    assert "CONTRACT_EXPIRED" in result.reasons
    assert store.list_orders() == ()


def test_runtime_blocks_expired_contract_before_pipeline(tmp_path):
    runtime, store = _runtime(
        tmp_path, spec=_spec(last_trade_date=date(2026, 12, 7)), book=_book()
    )
    result = _run(runtime)
    assert result.status == "BLOCKED"
    assert "CONTRACT_EXPIRED" in result.reasons
    assert store.list_orders() == ()

def test_runtime_blocks_stale_book(tmp_path):
    runtime, store = _runtime(tmp_path, spec=_spec(), book=_book(received=90.0))
    result = _run(runtime)
    assert result.status == "BLOCKED"
    assert "BOOK_STALE" in result.reasons
    assert store.list_orders() == ()


def test_runtime_uses_exact_exchange_qualified_contract_identity(tmp_path):
    runtime, store = _runtime(tmp_path, spec=_spec(), book=_book())
    result = _run(runtime)
    assert result.status == "PAPER_FILLED"
    assert result.report.symbol == "SI-3.27@RTSX"
    assert store.get_position("SI-3.27@RTSX").quantity == 2


def test_runtime_blocks_shadow_book_from_another_mic(tmp_path):
    runtime, store = _runtime(
        tmp_path, spec=_spec(), book=_book(symbol="SI-3.27@OTHER")
    )
    result = _run(runtime)
    assert result.status == "BLOCKED"
    assert "BOOK_SYMBOL_MISMATCH" in result.reasons
    assert store.list_orders() == ()


def test_runtime_uses_registry_spec_and_shadow_book_for_paper_pipeline(tmp_path):
    runtime, store = _runtime(tmp_path, spec=_spec(), book=_book())
    result = _run(runtime)
    assert result.status == "PAPER_FILLED"
    assert store.get_position("SI-3.27@RTSX").quantity == 2

def test_runtime_blocks_when_central_paper_policy_is_disabled(tmp_path):
    class Research:
        def latest_book(self, symbol):
            return _book()

    store = FuturesPaperStateStore(tmp_path / "disabled.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    bridge = FuturesResearchPaperBridge(pipeline)
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    runtime = FuturesPaperRuntime(
        research=Research(), registry=registry, bridge=bridge,
        paper_policy_config={"enabled": False},
    )
    result = _run(runtime)
    assert result.status == "BLOCKED"
    assert result.reasons == ("FUTURES_PAPER_DISABLED",)
    assert store.list_orders() == ()


def test_runtime_blocks_when_symbol_fee_schedule_is_not_verified(tmp_path):
    runtime, store = _runtime(tmp_path, spec=_spec(), book=_book())
    runtime.paper_policy = FuturesPaperRiskConfig.from_mapping({
        "enabled": True,
        "starting_equity": "100000",
        "risk_per_trade_pct": "0.00016",
        "max_daily_loss_pct": "0.015",
        "max_margin_utilization_pct": "0.25",
        "max_consecutive_losses": 5,
        "max_open_positions": 2,
        "fees": {
            "OTHER@RTSX": {
                "currency": "RUB",

                "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "4",
                "execution_per_contract": "2",
                "exit_per_contract": "2",
                "source": "TEST",
                "verified": True,
            }
        },
    })
    result = _run(runtime)
    assert result.status == "BLOCKED"
    assert result.reasons == ("FUTURES_PAPER_FEES_UNVERIFIED",)
    assert store.list_orders() == ()


def test_runtime_blocks_inconsistent_paper_ledger_at_startup(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    _apply_fill_with_order(store,
        spec=_spec(), fill_id="before-audit", order_id="before-audit",
        side="BUY", quantity=1, price="100", fee="2",
    )
    with sqlite3.connect(store.database_path) as db:
        db.execute("UPDATE account SET fees_total='99' WHERE singleton=1")

    runtime, _ = _runtime(
        tmp_path, spec=_spec(), book=_book(), store=store,
    )
    result = _run(runtime)
    assert result.status == "BLOCKED"
    assert result.reasons[0] == "FUTURES_PAPER_LEDGER_INCONSISTENT"
    assert any("ACCOUNT_FEES_MISMATCH" in reason for reason in result.reasons)
    orders = store.list_orders()
    assert len(orders) == 1
    assert orders[0].order_id == "before-audit"
    assert orders[0].status == "FILLED"
    assert orders[0].filled_quantity == 1
    assert store.get_position("SI-3.27@RTSX").quantity == 1




def test_runtime_includes_adverse_selection_in_pre_trade_position_sizing(tmp_path):
    from dataclasses import replace

    runtime, store = _runtime(tmp_path, spec=_spec(), book=_book())
    runtime.paper_policy = replace(
        runtime.paper_policy, risk_per_trade_pct=Decimal("0.00009")
    )
    result = _run(runtime, adverse_selection_ticks=Decimal("1"))

    # Stop risk 2 ticks + 4 RUB round-trip fees + 2 ticks of
    # slippage/adverse selection = 10 RUB per contract, above the 9 RUB budget.
    assert result.status == "BLOCKED"
    assert result.reasons == ("FUTURES_PAPER_SIZING_BLOCKED",)
    assert store.list_orders() == ()
    assert store.list_positions() == ()



def test_paper_runtime_applies_broker_turnover_rate_to_entry_fill(tmp_path):
    symbol = "SI-3.27@RTSX"
    spec = _spec(price_cost=Decimal("2"), price_cost_source="TEST_VERIFIED")
    book = _book(received=100.0)
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    bridge = FuturesResearchPaperBridge(pipeline)
    registry = FuturesContractRegistry()
    registry.replace([spec])
    policy = {
        "enabled": True,
        "starting_equity": "100000",
        "risk_per_trade_pct": "0.0001",
        "max_daily_loss_pct": "0.015",
        "max_margin_utilization_pct": "0.25",
        "max_consecutive_losses": 5,
        "max_open_positions": 2,
        "broker_commission": {
            "mode": "TURNOVER_RATE", "rate": "0.0001", "currency": "RUB",
            "source": "FINAM_TARIFF_STRATEG_USER_PROVIDED", "verified": True,
        },
        "fees": {symbol: {
            "currency": "RUB", "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "4",
            "execution_per_contract": "2", "exit_per_contract": "2",
            "source": "MOEX_EXCHANGE_FEE_TEST", "verified": True,
        }},
    }

    class Research:
        def latest_book(self, _symbol):
            return book

    runtime = FuturesPaperRuntime(
        research=Research(), registry=registry, bridge=bridge,
        paper_policy_config=policy, session_calendars={symbol: _session_profile()},
    )
    result = runtime.process_observation(
        _observation(),
        signal_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        calendar_now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        quantity=999, stop_distance_ticks=2,
        fee_round_trip_per_contract=Decimal("4"),
        slippage_ticks_per_side=Decimal("0"),
        execution_fee_per_contract=Decimal("2"),
        books={}, contracts={}, exit_fee_per_contract={},
        starting_equity=Decimal("100000"),
        session_start=datetime(2026, 12, 8, 0, tzinfo=timezone.utc),
        session_end=datetime(2026, 12, 9, 0, tzinfo=timezone.utc),
        today=date(2026, 12, 8), session_open=True, now_monotonic=100.5,
    )
    assert result.status == "PAPER_FILLED"
    assert result.report.filled_quantity == 1
    assert result.report.total_fee == Decimal("2.0202")
    assert store.portfolio_totals()["fees_total"] == Decimal("2.0202")
    assert store.audit_ledger().consistent
