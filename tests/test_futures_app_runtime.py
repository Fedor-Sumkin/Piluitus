from __future__ import annotations

import asyncio
import time
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from app.factory import create_app
from app.market_data import validate_finam_symbols
from app.runtime import FuturesRuntime, load_order_flow_units, validate_order_flow_units
from futures.contracts import FuturesContractSpec
from futures.finam_market_data_units import (
    FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE,
    build_finam_rtsx_futures_unit_profile,
)


class FakeBroker:
    def __init__(self, *, token: str, is_demo: bool) -> None:
        self.token = token
        self.is_demo = is_demo
        self.jwt_token = ""

    async def connect(self) -> None:
        self.jwt_token = "fake-jwt"

    async def get_futures_contract_specs(self):
        return [
            FuturesContractSpec(symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
                                price_tick=Decimal("10"), tick_value=None),
            FuturesContractSpec(symbol="SBER@MISX", exchange="MISX", currency="RUB",
                                price_tick=Decimal("0.01"), tick_value=None),
        ]




def _selected_runtime_units():
    return {
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        }
    }


def test_exchange_event_freshness_is_clamped_to_paper_feed_freshness() -> None:
    runtime = FuturesRuntime(market_data_config={
        "max_book_age_sec": 1.5,
        "max_trade_age_sec": 3.0,
        "max_exchange_book_age_sec": 10.0,
        "max_exchange_trade_age_sec": 60.0,
    })
    assert runtime._validate_exchange_timestamps is True
    assert runtime._configured_max_exchange_book_age_sec == 10.0
    assert runtime._configured_max_exchange_trade_age_sec == 60.0
    assert runtime._max_exchange_book_age_sec == 1.5
    assert runtime._max_exchange_trade_age_sec == 3.0


def test_stale_exchange_order_book_invalidates_finam_delta_chain() -> None:
    class InvalidatingBroker(FakeBroker):
        def __init__(self) -> None:
            super().__init__(token="test-token", is_demo=True)
            self.invalidations = []

        def invalidate_order_book_stream_state(self, symbol, *, reason):
            self.invalidations.append((symbol, reason))
            return True

    from datetime import timedelta

    symbol = "RIH7@RTSX"
    broker = InvalidatingBroker()
    runtime = FuturesRuntime(
        market_data_config={
            "validate_exchange_timestamps": True,
            "max_book_age_sec": 1.5,
            "max_exchange_book_age_sec": 10.0,
        },
    )
    runtime.broker = broker
    runtime._active_market_symbols = frozenset({symbol})
    event = _valid_book_event(time.monotonic())
    event["order_book_timestamp"] = (
        datetime.now(timezone.utc) - timedelta(seconds=2)
    ).isoformat()

    assert runtime._on_market_event(event) is False
    assert broker.invalidations == [(symbol, "REJECTED_STALE_EXCHANGE_TIMESTAMP")]
    validation = runtime.status()["research"]["exchange_time_validation"]
    assert validation["rejected_stale_order_book"] == 1
    assert validation["order_book_delta_chain_invalidations"] == 1
    assert validation["last_invalidated_symbol"] == symbol
    assert validation["max_exchange_book_age_sec"] == 1.5
    assert runtime.status()["finam"]["order_book_stream"]["snapshot_required"] == []


def test_units_require_explicit_mapping() -> None:
    assert load_order_flow_units("") == {}
    assert load_order_flow_units("not-json") == {}
    assert load_order_flow_units('{"SI-3.27":{"finam_symbol":"SI-3.27@RTSX","quantity_unit":"CONTRACTS","book_lot_size":1,"book_lot_size_evidence":"CONTROLLED_RECONCILIATION","price_tick":"1"}}') == {
        "SI-3.27": {
            "finam_symbol": "SI-3.27@RTSX", "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION", "price_tick": "1",
            "trade_quantity_unit": "UNKNOWN",
            "book_unit_status": "VERIFIED",
            "trade_unit_status": "UNKNOWN",
            "unit_mapping_status": "PARTIAL",
        }
    }


def test_symbols_require_exact_mic_and_are_deduplicated() -> None:
    assert validate_finam_symbols(["RIH7@RTSX", "RIH7@RTSX"]) == ("RIH7@RTSX",)
    for invalid in (["RIH7"], ["@RTSX"], ["RIH7@"]):
        try:
            validate_finam_symbols(invalid)
        except ValueError:
            pass
        else:
            raise AssertionError(f"Expected invalid symbol rejection: {invalid}")


def test_runtime_status_reports_uptime_from_application_start_and_resource_metrics():
    runtime = FuturesRuntime(finam_token="", order_flow_units="")
    runtime._runtime_started_monotonic = time.monotonic() - 3661.25

    status = runtime.status()
    session = status["session"]
    started_at = datetime.fromisoformat(session["started_at"].replace("Z", "+00:00"))

    assert started_at.tzinfo is not None
    assert session["duration_seconds"] >= 3661
    assert status["resource_usage"]["available"] is True
    assert status["resource_usage"]["process"]["pid"] > 0
    assert status["resource_usage"]["process"]["memory_rss_bytes"] > 0
    assert status["resource_usage"]["system"]["cpu_count"] >= 1


def test_runtime_starts_disarmed_without_network_or_worker() -> None:
    runtime = FuturesRuntime(finam_token="", order_flow_units="")
    status = runtime.status()
    assert status["application"] == "FUTURES_ONLY"
    assert status["finam"]["status"] == "NOT_CONNECTED"
    assert status["research"]["enabled"] is False
    assert status["paper"]["status"] == "DISARMED"
    assert status["paper"]["order_submission_enabled"] is False
    assert runtime._automatic_paper_start_enabled is True
    assert runtime._maybe_auto_start_paper()["status"] == "WAITING_FOR_CONFIGURATION"
    assert runtime.paper_worker.status()["running"] is False
    assert status["market_data"]["status"] == "NOT_STARTED"
    assert status["research"]["raw_volume_observations"]["storage"]["backend"] == "MEMORY_ONLY"
    assert asyncio.run(runtime.connect_finam())["finam"]["status"] == "NOT_CONFIGURED"


def test_finam_auth_is_explicit_and_does_not_enable_paper() -> None:
    runtime = FuturesRuntime(finam_token="test-token", broker_factory=FakeBroker)
    status = asyncio.run(runtime.connect_finam())
    assert status["finam"]["status"] == "CONNECTED"
    assert status["finam"]["jwt_available"] is True
    assert status["paper"]["status"] == "DISARMED"


def test_contract_refresh_filters_mic_and_requires_exact_unit_binding() -> None:
    units = {
        "RIH7": {
            "finam_symbol": "RIH7@RTSX", "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION", "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION", "price_tick": "10",
        }
    }
    broker = FakeBroker(token="test-token", is_demo=True)
    runtime = FuturesRuntime(
        finam_token="test-token", order_flow_units=units,
        broker_factory=lambda **_: broker,
    )

    async def run():
        await runtime.connect_finam()
        result = await runtime.refresh_contracts()
        assert result["registered"] == 1
        assert runtime.subscription_symbols() == ("RIH7@RTSX",)

    asyncio.run(run())


def test_contract_summary_uses_registry_aggregates_without_recounting():
    runtime = FuturesRuntime()
    runtime.registry.replace(
        [
            FuturesContractSpec(
                symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
                price_tick=Decimal("10"), tick_value=None,
                metadata_conflicts=("PRICE_TICK_SOURCE_CONFLICT",),
            ),
            FuturesContractSpec(
                symbol="SiH7@RTSX", exchange="RTSX", currency="RUB",
                price_tick=Decimal("1"), tick_value=None,
            ),
        ],
        catalog_complete=False,
        discovery_diagnostics={"status": "PARTIAL_METADATA"},
    )

    summary = runtime._contract_summary()
    assert summary["count"] == 2
    assert summary["ready_count"] == 0
    assert summary["blocked_count"] == 2
    assert summary["metadata_conflicted_count"] == 1
    assert summary["blocked_reasons"]["CONTRACT_CATALOG_INCOMPLETE"] == 2
    assert summary["blocked_reasons"]["PRICE_TICK_SOURCE_CONFLICT"] == 1
    assert summary["discovery"]["status"] == "PARTIAL_METADATA"


def test_registry_symbol_without_exact_unit_evidence_is_not_subscribed() -> None:
    runtime = FuturesRuntime(order_flow_units={
        "RIH7": {"quantity_unit": "CONTRACTS", "book_lot_size": 1}
    })
    runtime.registry.replace([
        FuturesContractSpec(symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
                            price_tick=Decimal("10"), tick_value=None),
    ])
    assert runtime.subscription_symbols() == ()


def test_factory_does_not_construct_runtime_until_lifespan() -> None:
    created = []

    def factory():
        runtime = FuturesRuntime()
        created.append(runtime)
        return runtime

    app = create_app(runtime_factory=factory)
    assert created == []
    assert app.title == "PILUITUS Futures"


def test_paper_start_requires_explicit_ready_config_and_stop_disarms() -> None:
    runtime = FuturesRuntime(finam_token="", order_flow_units="")
    assert runtime.paper_worker.status()["running"] is False
    assert runtime.paper_control.status()["armed"] is False
    try:
        runtime.start_paper()
    except RuntimeError as exc:
        assert "FUTURES_PAPER_READINESS_BLOCKED" in str(exc)
    else:
        raise AssertionError("disabled PAPER config must not start")
    stopped = runtime.stop_paper()
    assert stopped["status"] == "DISARMED"
    assert stopped["worker_started"] is False
    assert stopped["operator_control"]["armed"] is False


def test_manual_paper_start_and_feed_disconnect_stop(tmp_path) -> None:
    from futures.contracts import FuturesContractSpec

    symbol = "RIH7@RTSX"
    unit_map = {
        "RIH7": {
            "finam_symbol": symbol, "quantity_unit": "CONTRACTS",
            "book_lot_size": 1, "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        }
    }
    paper_config = {
        "enabled": True, "starting_equity": "50000",
        "risk_per_trade_pct": "0.01", "max_daily_loss_pct": "0.02",
        "max_margin_utilization_pct": "0.25", "max_consecutive_losses": 3,
        "max_open_positions": 1,
        "fees": {symbol: {
            "currency": "RUB",
            "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "2", "execution_per_contract": "1",
            "exit_per_contract": "1", "source": "TEST_VERIFIED", "verified": True,
        }},
        "execution_profiles": {symbol: {
            "stop_distance_ticks": 5, "slippage_ticks_per_side": "0.1",
            "latency_ms": "5", "adverse_selection_ticks": "0",
            "source": "TEST_VERIFIED", "verified": True,
        }},
        "exit_profiles": {symbol: {
            "stop_distance_ticks": 5, "take_profit_r": "2",
            "breakeven_arm_r": "0.75", "breakeven_buffer_ticks": 0,
            "trailing_arm_r": "1.5", "trailing_distance_r": "0.75",
            "partial_profit_arm_r": "0.5", "partial_profit_fraction": "0.5",
            "retry_interval_sec": "2", "source": "TEST_VERIFIED", "verified": True,
        }},
    }
    sessions = {symbol: {
        "timezone": "UTC", "source": "TEST_VERIFIED", "verified": True,
        "weekly_sessions": {
            str(day): [{"start": "00:00", "end": "23:59"}]
            for day in range(7)
        },
    }}
    runtime = FuturesRuntime(
        finam_token="test-token",
        order_flow_units=unit_map,
        paper_config=paper_config,
        session_calendars=sessions,
        market_data_config={
            "paper_state_database_path": str(tmp_path / "paper.sqlite"),
            "max_book_age_sec": 1.5,
        },
    )
    spec = FuturesContractSpec(
        symbol=symbol, exchange="RTSX", currency="RUB",
        price_tick=Decimal("10"), tick_value=Decimal("10"),
        tick_value_source="FINAM_GET_ASSET",
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("1000"), initial_margin_short=Decimal("1000"),
        expiration_date=date(2027, 3, 18), last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )
    unselected_spec = FuturesContractSpec(
        symbol="SIH7@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=None,
        is_tradable=False, metadata_source="FINAM_GET_ASSET",
    )
    runtime.registry.replace([spec, unselected_spec])
    runtime._connected = True
    runtime.broker = object()
    runtime.market_manager = type("ReadyMarket", (), {
        "status": lambda self: {
            "status": "RUNNING", "connected": True, "queue_depth": 0,
            "symbol_health": {symbol: {"ready_for_paper": True, "readiness_reasons": []}},
        },
    })()
    runtime._on_market_event(_valid_book_event(__import__("time").monotonic()))
    readiness = runtime._paper_readiness()
    assert readiness["status"] == "READY_FOR_EXPLICIT_START"
    assert readiness["ready_contract_count"] == 1
    assert readiness["market_data_ready"] is True
    selected_row = next(row for row in readiness["contracts"] if row["symbol"] == symbol)
    unselected_row = next(row for row in readiness["contracts"] if row["symbol"] == "SIH7@RTSX")
    assert selected_row["selected_for_paper"] is True
    assert unselected_row["selected_for_paper"] is False
    assert "CONTRACT_NOT_SELECTED_FOR_PAPER" in unselected_row["reasons"]

    # A corrupt ledger must block startup before pending-order recovery
    # or any other recovery write is attempted.
    original_audit = runtime.paper_state.audit_ledger
    from futures.portfolio_state import FuturesPaperReconciliation
    runtime.paper_state.audit_ledger = lambda **kwargs: FuturesPaperReconciliation(
        False, ("ACCOUNT_FEES_MISMATCH",)
    )
    recovery_touched = []
    original_list_orders = runtime.paper_state.list_orders
    runtime.paper_state.list_orders = lambda: recovery_touched.append(True) or original_list_orders()
    try:
        runtime.start_paper()
    except RuntimeError as exc:
        assert "PAPER_LEDGER_INCONSISTENT_BEFORE_RECOVERY" in str(exc)
    else:
        raise AssertionError("corrupt PAPER ledger must block startup")
    assert recovery_touched == []
    assert runtime.paper_worker.status()["running"] is False
    assert runtime.paper_control.status()["armed"] is False
    runtime.paper_state.audit_ledger = original_audit
    runtime.paper_state.list_orders = original_list_orders
    # Refresh the cached readiness snapshot after restoring the healthy ledger.
    runtime._refresh_paper_ledger_audit()

    started = runtime.start_paper()
    assert started["status"] == "RUNNING"
    assert started["worker_started"] is True
    assert started["execution_routed"] is False
    assert started["execution_mode"] == "LOCAL_PAPER_SIMULATOR_ONLY"
    assert started["order_submission_enabled"] is False
    assert runtime.paper_control.status()["armed"] is True

    # Exercise the actual app event -> PAPER worker -> sizing/gate ->
    # simulator -> durable order/fill/position path using a controlled
    # research observation and a fresh Finam-shaped book snapshot.
    from types import SimpleNamespace
    from futures.research import FuturesResearchObservation
    from futures.scenarios import FuturesScenario

    observation = FuturesResearchObservation(
        symbol=symbol,
        status="SHADOW_READY",
        reason="CONTROLLED_E2E_TEST",
        closed_bar_count=12,
        structure=SimpleNamespace(reason="TEST_STRUCTURE", atr=Decimal("10")),
        order_flow=SimpleNamespace(
            valid=True, quantity_unit="CONTRACTS", trade_quantity_unit="CONTRACTS",
            spread_ticks=Decimal("1"), queue_imbalance=0.8,
            order_flow_imbalance=3.0, trade_imbalance=0.5,
            classified_trade_ratio=1.0,
        ),
        scenario=FuturesScenario(
            symbol=symbol, setup="TREND_CONTINUATION", direction="BUY",
            status="SHADOW_READY", reason="CONTROLLED_E2E_TEST",
            evidence=("SPREAD_ACCEPTABLE", "QUEUE_IMBALANCE_SUPPORTS_DIRECTION"),
            blockers=(), order_flow_source="TEST", structure_source="TEST",
        ),
    )
    original_ingest = runtime.research.ingest
    # Use the fresh snapshot already established during readiness. The first
    # event after worker start must be accepted as a new executable update.
    def controlled_ingest(event):
        original_ingest(event)
        book = runtime.research.latest_book(symbol)
        return replace(
            observation,
            received_monotonic=float(event["received_monotonic"]),
            book_received_monotonic=book.received_monotonic if book is not None else None,
        )

    runtime.research.ingest = controlled_ingest
    processor_errors = []
    original_processor = runtime.paper_worker._processor

    def capture_processor_error(item):
        try:
            return original_processor(item)
        except Exception as exc:
            processor_errors.append(f"{type(exc).__name__}: {exc}")
            raise

    runtime.paper_worker._processor = capture_processor_error
    try:
        accepted = runtime._on_market_event(_valid_book_event(time.monotonic()))
        pending_worker_status = runtime.paper_worker.status()
        assert accepted is True, {"paper_worker": pending_worker_status, "runtime": runtime.status()}
        assert pending_worker_status["running"] is True, pending_worker_status
        assert pending_worker_status["counts"]["latency_pending"] == 1, pending_worker_status
        assert pending_worker_status["counts"]["signals_processed"] == 0
        assert pending_worker_status["pending_entry_symbols"] == [symbol]

        # Wait against the worker's actual monotonic deadline instead of a
        # fixed sleep. Windows CI timer resolution and scheduling can make a
        # nominal 10 ms sleep insufficiently deterministic for a 5 ms gate.
        pending_entries = runtime.paper_worker.status()["pending_entries"]
        assert len(pending_entries) == 1, runtime.paper_worker.status()
        execution_deadline = float(pending_entries[0]["deadline_monotonic"])
        while time.monotonic() <= execution_deadline + 0.02:
            time.sleep(0.005)
        second_event_received = time.monotonic()
        runtime._on_market_event(_valid_book_event(second_event_received))
        # PAPER worker runs on its own thread. Windows CI scheduling can
        # delay the queue consumer beyond the configured execution latency;
        # wait for the observable completion instead of assuming a 10 ms
        # scheduler bound. This does not alter the production latency gate.
        processing_deadline = time.monotonic() + 2.0
        first_worker_status = runtime.paper_worker.status()
        while (
            first_worker_status["counts"]["signals_processed"] < 1
            and not processor_errors
            and time.monotonic() < processing_deadline
        ):
            time.sleep(0.01)
            first_worker_status = runtime.paper_worker.status()
        assert first_worker_status["counts"]["signals_processed"] == 1, {
            "worker": first_worker_status,
            "processor_errors": processor_errors,
            "runtime": runtime.status(),
        }
        assert first_worker_status["counts"]["latency_executed"] == 1
        assert not processor_errors, processor_errors
        assert first_worker_status["last_result"]["status"] in {
            "PAPER_FILLED", "PAPER_PARTIAL_CANCELLED",
        }, first_worker_status["last_result"]
        orders = runtime.paper_state.list_orders()
        assert len(orders) == 1
        order = orders[0]
        assert order.filled_quantity > 0
        position = runtime.paper_state.get_position(symbol)
        assert position is not None
        assert position.side == "BUY"
        assert position.quantity == order.filled_quantity
        assert runtime.paper_state.audit_ledger().consistent

        # A second READY update in the same episode must not create another
        # order, even when it arrives with a new market-data event.
        runtime._on_market_event(_valid_book_event(time.monotonic()))
        duplicate_worker_status = runtime.paper_worker.status()
        assert duplicate_worker_status["counts"]["signals_processed"] == 1
        assert duplicate_worker_status["counts"]["ready_updates_deduplicated"] == 1
        assert len(runtime.paper_state.list_orders()) == 1
        assert runtime.paper_state.get_position(symbol).quantity == position.quantity
    finally:
        runtime.research.ingest = original_ingest
        runtime.paper_worker._processor = original_processor

    runtime._on_market_data_disconnect()
    stopped = runtime.status()["paper"]
    assert stopped["status"] == "DISARMED"
    assert stopped["worker_started"] is False
    assert stopped["operator_control"]["armed"] is False
    # Disconnect invalidates the normalized order-flow snapshot immediately.
    assert runtime.research.latest_book(symbol) is None

    # A recovered feed may restore readiness, but never operator arming.
    runtime._on_market_event(_valid_book_event(time.monotonic()))
    assert runtime.research.latest_book(symbol) is not None
    recovered = runtime.status()["paper"]
    assert recovered["status"] == "DISARMED"
    assert recovered["worker_started"] is False
    assert recovered["operator_control"]["armed"] is False
    assert recovered["readiness"]["status"] == "READY_FOR_EXPLICIT_START"
    assert recovered["readiness"]["market_data_ready"] is True

    # Only a new explicit operator action may resume the local simulator.
    restarted = runtime.start_paper()
    assert restarted["status"] == "RUNNING"
    assert restarted["worker_started"] is True
    assert restarted["execution_routed"] is False
    assert restarted["operator_control"]["armed"] is True
    runtime.stop_paper()


def test_paper_readiness_uses_exchange_local_date_for_expiry(monkeypatch) -> None:
    import app.runtime as runtime_module

    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(2026, 12, 8, 22, 30, tzinfo=timezone.utc)
            return value.astimezone(tz) if tz is not None else value.replace(tzinfo=None)

    monkeypatch.setattr(runtime_module, "datetime", FrozenDateTime)
    symbol = "RIH7@RTSX"
    runtime = FuturesRuntime(
        order_flow_units={
            "RIH7": {
                "finam_symbol": symbol,
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 1,
                "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
                "price_tick": "10",
            }
        },
        paper_config={"enabled": False},
        session_calendars={symbol: {
            "timezone": "Europe/Moscow",
            "source": "TEST_VERIFIED_FINAM_SESSION",
            "verified": True,
            "weekly_sessions": {
                str(day): [{"start": "00:00", "end": "23:59"}]
                for day in range(7)
            },
        }},
    )
    runtime.registry.replace([FuturesContractSpec(
        symbol=symbol, exchange="RTSX", currency="RUB",
        price_tick=Decimal("10"), tick_value=Decimal("10"),
        tick_value_source="FINAM_GET_ASSET",
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("1000"), initial_margin_short=Decimal("1000"),
        expiration_date=date(2027, 3, 18), last_trade_date=date(2026, 12, 8),
        is_tradable=True,
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )])
    runtime._active_market_symbols = frozenset({symbol})
    runtime._on_market_event(_valid_book_event(time.monotonic()))
    runtime.market_manager = type("ReadyMarket", (), {
        "status": lambda self: {
            "status": "RUNNING", "connected": True, "queue_depth": 0,
            "symbol_health": {symbol: {"ready_for_paper": True, "readiness_reasons": []}},
        },
    })()

    readiness = runtime.status()["paper"]["readiness"]
    contract = readiness["contracts"][0]
    # UTC is still December 8 here, but the verified Moscow exchange date
    # has crossed into December 9, so last-trade-date December 8 is expired.
    assert contract["exchange_date"] == "2026-12-09"
    assert "CONTRACT_EXPIRED" in contract["reasons"]
    assert contract["ready"] is False
    assert readiness["ready_contract_count"] == 0


def test_paper_readiness_blocks_ambiguous_session_calendar_runtime(monkeypatch) -> None:
    import app.runtime as runtime_module

    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(2026, 10, 25, 0, 30, tzinfo=timezone.utc)
            return value.astimezone(tz) if tz is not None else value.replace(tzinfo=None)

    monkeypatch.setattr(runtime_module, "datetime", FrozenDateTime)
    symbol = "RIH7@RTSX"
    runtime = FuturesRuntime(
        paper_config={"enabled": False},
        session_calendars={symbol: {
            "timezone": "Europe/Berlin",
            "source": "TEST_VERIFIED_SESSION",
            "verified": True,
            "weekly_sessions": {"6": [{"start": "02:30", "end": "04:00"}]},
        }},
    )
    runtime.registry.replace([FuturesContractSpec(
        symbol=symbol, exchange="RTSX", currency="RUB",
        price_tick=Decimal("10"), tick_value=Decimal("10"),
        tick_value_source="FINAM_GET_ASSET",
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("1000"), initial_margin_short=Decimal("1000"),
        expiration_date=date(2027, 3, 18), last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )])
    readiness = runtime.status()["paper"]["readiness"]
    assert readiness["ready_contract_count"] == 0
    assert "SESSION_TIME_AMBIGUOUS_IN_TIMEZONE" in readiness["contracts"][0]["reasons"]


def test_paper_readiness_is_exposed_and_fails_closed_without_book_and_verified_profiles() -> None:
    runtime = FuturesRuntime(
        paper_config={
            "enabled": False, "fees": {}, "execution_profiles": {}, "exit_profiles": {},
        },
        session_calendars={},
    )
    runtime.registry.replace([
        FuturesContractSpec(
            symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
            price_tick=Decimal("10"), tick_value=None,
        ),
    ])
    readiness = runtime.status()["paper"]["readiness"]
    assert readiness["status"] == "DISABLED"
    assert readiness["ready_contract_count"] == 0
    assert readiness["execution_started"] is False
    assert readiness["execution_routed"] is False
    reasons = readiness["contracts"][0]["reasons"]
    assert "FRESH_CONTRACTS_BOOK_MISSING" in reasons
    assert "PAPER_POLICY_DISABLED" in reasons
    assert runtime.status()["paper"]["status"] == "DISARMED"


def test_paper_readiness_reports_missing_contract_metadata_before_start() -> None:
    runtime = FuturesRuntime(paper_config={"enabled": False})
    readiness = runtime.status()["paper"]["readiness"]
    assert readiness["status"] == "DISABLED"
    assert "CONTRACT_METADATA_NOT_REFRESHED" in readiness["reasons"]


def _valid_book_event(received: float) -> dict:
    from datetime import datetime, timezone
    return {
        "event_type": "ORDER_BOOK",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "bid_levels": [[100, 2], [90, 4]],
        "ask_levels": [[110, 3], [120, 5]],
        "book_valid": True,
        "received_monotonic": received,
        "order_book_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def test_paper_readiness_consumes_only_fresh_exactly_mapped_contract_book() -> None:
    import time

    runtime = FuturesRuntime(
        order_flow_units={
            "RIH7": {
                "finam_symbol": "RIH7@RTSX",
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
                "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
                "price_tick": "10",
            }
        },
        market_data_config={"max_book_age_sec": 1.5},
    )
    runtime.registry.replace([
        FuturesContractSpec(
            symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
            price_tick=Decimal("10"), tick_value=None,
        ),
    ])
    runtime._on_market_event(_valid_book_event(time.monotonic()))
    readiness = runtime.status()["paper"]["readiness"]
    reasons = readiness["contracts"][0]["reasons"]
    assert "FRESH_CONTRACTS_BOOK_MISSING" not in reasons
    assert "BOOK_STALE" not in reasons
    assert "BOOK_INVALID" not in reasons
    assert readiness["contracts"][0]["contract_and_book_ready"] is False


def test_paper_readiness_rejects_stale_book_and_disconnect_clears_snapshot() -> None:
    import time

    runtime = FuturesRuntime(
        order_flow_units={
            "RIH7": {
                "finam_symbol": "RIH7@RTSX",
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
                "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
                "price_tick": "10",
            }
        },
        market_data_config={"max_book_age_sec": 1.5},
    )
    runtime.registry.replace([
        FuturesContractSpec(
            symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
            price_tick=Decimal("10"), tick_value=None,
        ),
    ])
    runtime._on_market_event(_valid_book_event(time.monotonic() - 5))
    stale = runtime.status()["paper"]["readiness"]["contracts"][0]["reasons"]
    assert "BOOK_STALE" in stale
    runtime._on_market_event(_valid_book_event(time.monotonic()))
    runtime._on_market_data_disconnect()
    disconnected = runtime.status()["paper"]["readiness"]["contracts"][0]["reasons"]
    assert "FRESH_CONTRACTS_BOOK_MISSING" in disconnected



def test_runtime_research_and_feed_recover_as_one_disconnect_lifecycle() -> None:
    import asyncio
    from datetime import datetime, timezone
    from app.market_data import FuturesMarketDataManager

    symbol = "RIH7@RTSX"
    runtime = FuturesRuntime(order_flow_units={
        "RIH7": {
            "finam_symbol": symbol,
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        }
    })
    runtime.broker = FakeBroker(token="test-token", is_demo=True)
    runtime.broker.jwt_token = "fake-jwt"
    # This test injects already-reconstructed manager events directly and
    # intentionally bypasses the Finam parser that owns snapshot recovery.
    runtime.broker._order_book_snapshot_required = set()
    runtime._connected = True
    runtime._active_market_symbols = frozenset({symbol})
    manager = FuturesMarketDataManager(
        runtime.broker,
        runtime._on_market_event,
        on_disconnect=runtime._on_market_data_disconnect,
    )
    manager.symbols = (symbol,)
    manager._symbol_event_monotonic = {symbol: {"order_book": None, "trades": None}}
    manager._connected = True
    manager._disconnect_callback_active = True
    manager._status = "RUNNING"
    runtime.market_manager = manager

    assert runtime._on_market_event(_valid_book_event(time.monotonic())) is True
    assert runtime.research.latest_book(symbol) is not None

    async def scenario() -> None:
        await manager._enqueue(_valid_book_event(time.monotonic()), replaceable=True)
        assert manager.queue.qsize() == 1
        await manager._notify_disconnect()
        disconnected = manager.status()
        assert disconnected["connected"] is False
        assert disconnected["ready_for_paper"] is False
        assert disconnected["counts"]["session_dropped"] == 1
        assert manager.queue.empty()
        assert runtime.research.latest_book(symbol) is None
        assert runtime.paper_worker.status()["running"] is False
        assert runtime.paper_control.status()["armed"] is False

        manager._connected = True
        manager._disconnect_invalidated = False
        manager._disconnect_callback_active = True
        manager._status = "RUNNING"
        manager._reset_subscription_diagnostics()
        for kind in ("ORDER_BOOK", "INSTRUMENT_TRADES"):
            manager._subscription_requested[kind].add(symbol)
        assert manager.status()["ready_for_paper"] is False

        manager._stop = asyncio.Event()
        consumer = asyncio.create_task(manager._consume())
        await manager._enqueue(_valid_book_event(time.monotonic()), replaceable=True)
        await manager._enqueue({
            "event_type": "INSTRUMENT_TRADE",
            "ticker": "RIH7",
            "symbol": symbol,
            "price": "100",
            "size": "1",
            "side": "BUY",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "received_monotonic": time.monotonic(),
        }, replaceable=False)
        await asyncio.wait_for(manager.queue.join(), timeout=1.0)
        recovered = manager.status()
        assert recovered["ready_for_paper"] is True
        assert recovered["symbol_health"][symbol]["ready_for_paper"] is True
        assert runtime.research.latest_book(symbol) is not None
        assert runtime.paper_worker.status()["running"] is False
        assert runtime.paper_control.status()["armed"] is False

        manager._stop.set()
        consumer.cancel()
        try:
            await consumer
        except asyncio.CancelledError:
            pass

    asyncio.run(scenario())

def test_runtime_accepts_plural_instrument_trades_transport_alias() -> None:
    import time

    runtime = FuturesRuntime()
    runtime._active_market_symbols = frozenset({"RIH7@RTSX"})
    event = {
        "event_type": "INSTRUMENT_TRADES",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "price": "100",
        "size": "1",
        "side": "BUY",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "received_monotonic": time.monotonic(),
    }
    assert runtime._on_market_event(event) is True
    assert runtime.status()["research"]["feed_validation"] == {
        "received": 1, "accepted": 1, "unexpected_symbol": 0, "malformed": 0,
        "duplicate_trade_id": 0, "research_rejected": 0,
        "last_research_rejection_reason": None,
        "research_rejection_reasons": {},
    }


def test_research_rejected_trade_does_not_count_as_accepted_feed_event() -> None:
    import time

    runtime = FuturesRuntime(order_flow_units={
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        }
    })
    event = {
        "event_type": "INSTRUMENT_TRADE",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "price": "100",
        "size": "1.5",
        "side": "BUY",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "received_monotonic": time.monotonic(),
    }
    assert runtime._on_market_event(event) is False
    counters = runtime.status()["research"]["feed_validation"]
    assert counters["received"] == 1
    assert counters["accepted"] == 0
    assert counters["malformed"] == 1


@pytest.mark.smoke
def test_duplicate_provider_trade_is_not_counted_as_malformed_feed_data() -> None:
    import time

    runtime = FuturesRuntime(order_flow_units={
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        }
    })
    captured_volume_samples = []
    runtime.volume_diagnostics.record = lambda event: captured_volume_samples.append(dict(event))
    event = {
        "event_type": "INSTRUMENT_TRADE", "ticker": "RIH7",
        "symbol": "RIH7@RTSX", "price": "100", "size": "1",
        "side": "BUY", "trade_id": "same-provider-trade",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "received_monotonic": time.monotonic(),
    }
    assert runtime._on_market_event(event) is True
    assert len(captured_volume_samples) == 1
    duplicate = {**event, "received_monotonic": event["received_monotonic"] + 0.01}
    assert runtime._on_market_event(duplicate) is False
    assert len(captured_volume_samples) == 1
    assert captured_volume_samples[0]["trade_id"] == "same-provider-trade"
    counters = runtime.status()["research"]["feed_validation"]
    assert counters["malformed"] == 0
    assert counters["duplicate_trade_id"] == 1
    assert counters["research_rejected"] == 1


def test_invalid_book_update_invalidates_previous_fresh_snapshot() -> None:
    import time

    runtime = FuturesRuntime(order_flow_units={
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        }
    })
    runtime._on_market_event(_valid_book_event(time.monotonic()))
    invalid = _valid_book_event(time.monotonic())
    invalid["book_valid"] = False
    runtime._on_market_event(invalid)
    assert runtime.research.latest_book("RIH7@RTSX") is None



def test_market_events_are_validated_against_active_exact_subscriptions() -> None:
    import time

    runtime = FuturesRuntime(order_flow_units={
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        }
    })
    runtime._active_market_symbols = frozenset({"RIH7@RTSX"})
    valid = _valid_book_event(time.monotonic())
    runtime._on_market_event(valid)
    runtime._on_market_data_disconnect()
    assert runtime._active_market_symbols == frozenset({"RIH7@RTSX"})
    unexpected = {**valid, "ticker": "RIH7", "symbol": "RIH7@OTHER"}
    runtime._on_market_event(unexpected)
    malformed = {**valid, "received_monotonic": 0}
    runtime._on_market_event(malformed)
    counters = runtime.status()["research"]["feed_validation"]
    assert counters == {
        "received": 3, "accepted": 1, "unexpected_symbol": 1, "malformed": 1,
        "duplicate_trade_id": 0, "research_rejected": 0,
        "last_research_rejection_reason": None,
        "research_rejection_reasons": {},
    }


def test_contract_refresh_is_blocked_while_market_feed_is_connected() -> None:
    runtime = FuturesRuntime(finam_token="test-token", broker_factory=FakeBroker)
    runtime.market_manager = type("Manager", (), {
        "status": lambda self: {"connected": True, "status": "RUNNING"},
    })()

    async def run():
        await runtime.connect_finam()
        try:
            await runtime.refresh_contracts()
        except RuntimeError as exc:
            assert "Stop Futures market data" in str(exc)
        else:
            raise AssertionError("metadata refresh must not race an active feed")

    asyncio.run(run())


def test_unit_map_rejects_inferred_symbols_and_unknown_units() -> None:
    from app.runtime import validate_order_flow_units

    valid, invalid = validate_order_flow_units({
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        },
        "SIH7": {
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "1",
        },
        "NGH7": {
            "finam_symbol": "NGH7@RTSX",
            "quantity_unit": "LOTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "0.1",
        },
        "BRH7": {
            "finam_symbol": "BRH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 0,
            "price_tick": "0",
        },
    })
    assert list(valid) == ["RIH7"]
    assert {item["symbol"] for item in invalid} == {"SIH7", "NGH7", "BRH7"}


def test_unit_map_rejects_all_duplicate_roots_after_case_normalization() -> None:
    from app.runtime import validate_order_flow_units

    valid_spec = {
        "finam_symbol": "RIH7@RTSX",
        "quantity_unit": "CONTRACTS",
        "book_lot_size": 1,
        "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
        "price_tick": "10",
    }
    valid, invalid = validate_order_flow_units({
        "RIH7": valid_spec,
        "rih7": valid_spec,
    })

    assert valid == {}
    assert len(invalid) == 2
    assert {item["symbol"] for item in invalid} == {"RIH7"}
    assert all(
        "UNIT_MAP_DUPLICATE_NORMALIZED_ROOT" in item["reasons"]
        for item in invalid
    )


def test_unit_map_rejects_non_string_contract_root_keys() -> None:
    from app.runtime import validate_order_flow_units

    valid, invalid = validate_order_flow_units({
        123: {
            "finam_symbol": "123@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        },
    })

    assert valid == {}
    assert len(invalid) == 1
    assert invalid[0]["symbol"] == "123"
    assert "UNIT_MAP_ROOT_MUST_BE_STRING" in invalid[0]["reasons"]


def test_variable_tick_bands_are_normalized_and_overlap_is_rejected() -> None:
    from app.runtime import validate_order_flow_units

    valid, invalid = validate_order_flow_units({
        "SIH7": {
            "finam_symbol": "SIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "1",
            "price_tick_bands": [
                {"min_price": None, "max_price": "100", "tick": "1"},
                {"min_price": "100", "max_price": None, "tick": "0.5"},
            ],
        },
        "NGH7": {
            "finam_symbol": "NGH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "0.1",
            "price_tick_bands": [
                {"min_price": None, "max_price": "101", "tick": "0.1"},
                {"min_price": "100", "max_price": None, "tick": "0.05"},
            ],
        },
    })
    assert list(valid) == ["SIH7"]
    assert valid["SIH7"]["price_tick_bands"] == (
        {"min_price": None, "max_price": "100", "tick": "1"},
        {"min_price": "100", "max_price": None, "tick": "0.5"},
    )
    assert invalid == [{"symbol": "NGH7", "reasons": ["PRICE_TICK_BANDS_INVALID"]}]


def test_trade_size_multiplier_is_optional_but_never_inferred() -> None:
    from app.runtime import validate_order_flow_units

    valid, invalid = validate_order_flow_units({
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        },
    })
    assert not invalid
    assert valid["RIH7"].get("trade_size_multiplier") is None
    runtime = FuturesRuntime(order_flow_units={
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        },
    })
    mapping = runtime.status()["research"]["unit_mapping"]
    assert mapping["trade_size_unconfigured"] == ["RIH7"]


def test_raw_volume_diagnostics_run_without_research_unit_mapping() -> None:
    import time

    runtime = FuturesRuntime(order_flow_units="")
    runtime._active_market_symbols = frozenset({"RIH7@RTSX"})
    event = _valid_book_event(time.monotonic())
    event["symbol"] = "RIH7@RTSX"
    runtime._on_market_event(event)
    status = runtime.status()["research"]
    assert status["enabled"] is False
    assert status["feed_validation"]["accepted"] == 1
    rows = status["raw_volume_observations"]["contracts_event_types"]
    assert len(rows) == 1
    assert rows[0]["symbol"] == "RIH7@RTSX"
    assert rows[0]["event_type"] == "ORDER_BOOK"
    assert rows[0]["quantity_count"] == 4
    assert status["raw_volume_observations"]["feeds_into_research_or_paper"] is False


def test_diagnostic_subscription_requires_exact_configured_catalog_symbol() -> None:
    runtime = FuturesRuntime(
        order_flow_units="",
        market_data_config={"diagnostic_symbols": ["RIH7@RTSX", "RIH7", "SBER@MISX"]},
    )
    runtime.registry.replace([
        FuturesContractSpec(
            symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
            price_tick=Decimal("10"), tick_value=None,
        ),
        FuturesContractSpec(
            symbol="SBER@MISX", exchange="MISX", currency="RUB",
            price_tick=Decimal("0.01"), tick_value=None,
        ),
    ])
    assert runtime.diagnostic_subscription_symbols() == ("RIH7@RTSX",)


def test_unit_map_requires_controlled_evidence_for_every_conversion() -> None:
    from app.runtime import validate_order_flow_units

    valid, invalid = validate_order_flow_units({
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "price_tick": "10",
        },
        "SIH7": {
            "finam_symbol": "SIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "price_tick": "1",
        },
    })
    assert valid == {}
    reasons = {item["symbol"]: set(item["reasons"]) for item in invalid}
    assert "BOOK_LOT_SIZE_CONTROLLED_RECONCILIATION_REQUIRED" in reasons["RIH7"]
    assert "TRADE_SIZE_MULTIPLIER_CONTROLLED_RECONCILIATION_REQUIRED" in reasons["SIH7"]



def test_paper_readiness_is_blocked_until_live_market_feed_is_healthy() -> None:
    runtime = FuturesRuntime(
        paper_config={"enabled": False},
        order_flow_units=_selected_runtime_units(),
    )
    runtime.registry.replace([
        FuturesContractSpec(
            symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
            price_tick=Decimal("10"), tick_value=None,
        ),
    ])
    readiness = runtime.status()["paper"]["readiness"]
    assert readiness["market_data_ready"] is False
    assert readiness["market_data_reasons"] == ["MARKET_DATA_NOT_STARTED"]
    assert "MARKET_DATA_NOT_READY" in readiness["reasons"]
    assert "MARKET_DATA_NOT_STARTED" in readiness["contracts"][0]["reasons"]
    assert readiness["ready_contract_count"] == 0


def test_paper_readiness_uses_configured_market_queue_threshold() -> None:
    def runtime_with_threshold(threshold: int):
        runtime = FuturesRuntime(
            paper_config={"enabled": False},
            order_flow_units=_selected_runtime_units(),
            market_data_config={"max_queue_depth_for_ready": threshold},
        )
        runtime.registry.replace([
            FuturesContractSpec(
                symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
                price_tick=Decimal("10"), tick_value=None,
            ),
        ])
        runtime.market_manager = type("Manager", (), {
            "status": lambda self: {
                "status": "RUNNING", "connected": True, "ready_for_paper": True,
                "queue_depth": 120,
                "symbol_health": {
                    "RIH7@RTSX": {"ready_for_paper": True, "readiness_reasons": []},
                },
                "readiness_reasons": [],
            },
        })()
        return runtime

    assert runtime_with_threshold(150)._paper_readiness()["market_data_ready"] is True
    assert runtime_with_threshold(100)._paper_readiness()["market_data_ready"] is False
    try:
        FuturesRuntime(market_data_config={"queue_capacity": 10, "max_queue_depth_for_ready": 11})
    except ValueError as exc:
        assert "cannot exceed queue_capacity" in str(exc)
    else:
        raise AssertionError("runtime accepted a ready threshold above queue capacity")


def test_paper_readiness_uses_market_manager_feed_health() -> None:
    runtime = FuturesRuntime(
        paper_config={"enabled": False},
        order_flow_units=_selected_runtime_units(),
    )
    runtime.registry.replace([
        FuturesContractSpec(
            symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
            price_tick=Decimal("10"), tick_value=None,
        ),
    ])
    runtime.market_manager = type("Manager", (), {
        "status": lambda self: {
            "status": "RUNNING", "connected": True, "ready_for_paper": False,
            "readiness_reasons": ["TRADES_NOT_FRESH", "MARKET_DATA_QUEUE_BACKLOG"],
        },
    })()
    readiness = runtime.status()["paper"]["readiness"]
    assert readiness["market_data_ready"] is False
    assert readiness["market_data_reasons"] == [
        "TRADES_NOT_FRESH", "MARKET_DATA_QUEUE_BACKLOG",
    ]
    assert readiness["ready_contract_count"] == 0
    assert all(
        reason in readiness["contracts"][0]["reasons"]
        for reason in ("TRADES_NOT_FRESH", "MARKET_DATA_QUEUE_BACKLOG")
    )


def test_paper_readiness_looks_up_health_by_exact_market_symbol() -> None:
    runtime = FuturesRuntime(
        paper_config={"enabled": False},
        order_flow_units=_selected_runtime_units(),
    )
    runtime.registry.replace([
        FuturesContractSpec(
            symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
            price_tick=Decimal("10"), tick_value=None,
        ),
    ])
    runtime.market_manager = type("Manager", (), {
        "status": lambda self: {
            "status": "RUNNING", "connected": True, "queue_depth": 0,
            "symbol_health": {
                "RIH7@RTSX": {
                    "ready_for_paper": False,
                    "readiness_reasons": ["TRADES_NOT_FRESH"],
                },
            },
        },
    })()
    readiness = runtime.status()["paper"]["readiness"]
    contract = readiness["contracts"][0]
    assert "TRADES_NOT_FRESH" in contract["reasons"]
    assert "CONTRACT_MARKET_DATA_NOT_SUBSCRIBED" not in contract["reasons"]
    assert readiness["market_data_ready"] is False


def test_paper_readiness_requires_explicit_market_health_contract() -> None:
    runtime = FuturesRuntime(paper_config={"enabled": True})
    runtime.market_manager = type("Manager", (), {
        "status": lambda self: {"status": "RUNNING", "connected": True},
    })()
    readiness = runtime.status()["paper"]["readiness"]
    assert readiness["market_data_ready"] is False
    assert readiness["market_data_reasons"] == ["MARKET_DATA_HEALTH_UNAVAILABLE"]




def test_priority_metadata_starts_selected_feed_before_full_catalog_is_published(monkeypatch):
    symbol = "RIH7@RTSX"
    priority_spec = FuturesContractSpec(
        symbol=symbol,
        exchange="RTSX",
        currency="RUB",
        price_tick=Decimal("10"),
        tick_value=Decimal("10"),
        tick_value_source="FINAM_GET_ASSET_PRICE_COST",
        quantity_step=1,
        minimum_quantity=1,
        initial_margin_long=Decimal("1000"),
        initial_margin_short=Decimal("1000"),
        expiration_date=date(2027, 3, 18),
        last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )

    class PriorityBroker(FakeBroker):
        async def get_futures_contract_specs(self):
            diagnostics = {
                "status": "ENRICHING_METADATA",
                "catalog_complete": True,
                "metadata_enrichment": {
                    "processed_candidates": 1,
                    "remaining_candidates": 1,
                },
                "priority_metadata": {
                    "status": "COMPLETE",
                    "completed_symbols": [symbol],
                },
            }
            self._futures_contract_discovery_diagnostics = diagnostics
            await self._futures_priority_specs_callback([priority_spec], diagnostics)
            diagnostics.update({
                "status": "COMPLETE",
                "catalog_complete": True,
                "full_catalog_enrichment_pending": False,
            })
            if isinstance(diagnostics.get("priority_market_data"), dict):
                diagnostics["priority_market_data"]["catalog_enrichment_pending"] = False
            return [priority_spec]

    broker = PriorityBroker(token="test-token", is_demo=True)
    runtime = FuturesRuntime(
        finam_token="test-token",
        order_flow_units=_selected_runtime_units(),
        market_data_config={"diagnostic_symbols": [symbol]},
        broker_factory=lambda **_: broker,
    )
    runtime._connected = True
    runtime.broker = broker
    feed_started = []

    class ReadyMarketManager:
        def __init__(self, broker, on_event, **kwargs):
            self.broker = broker
            self.on_event = on_event
            self.state = {
                "status": "STARTING", "connected": False,
                "symbols": [], "counts": {}, "queue_depth": 0,
            }

        async def start(self, symbols):
            assert runtime.registry.diagnostics()["catalog_complete"] is False
            assert tuple(symbols) == (symbol,)
            assert "CONTRACT_CATALOG_INCOMPLETE" in runtime.registry.readiness(
                symbol
            ).reasons
            feed_started.extend(symbols)
            self.state.update(
                status="RUNNING", connected=True, symbols=list(symbols),
            )
            return dict(self.state)

        def status(self):
            return dict(self.state)

    monkeypatch.setattr(
        "app.runtime.FuturesMarketDataManager", ReadyMarketManager
    )

    # refresh_contracts owns the Finam control-plane lock. The callback must
    # start the feed through the lock-free internal method, not re-enter the
    # decorated public start_market_data method. A timeout makes deadlocks
    # deterministic and visible in CI.
    result = asyncio.run(asyncio.wait_for(runtime.refresh_contracts(), timeout=2))

    assert feed_started == [symbol]
    assert result["registered"] == 1
    assert result["catalog_complete"] is True
    assert result["discovery"]["priority_market_data"]["status"] == "STARTED"
    assert result["discovery"]["full_catalog_enrichment_pending"] is False
    assert runtime.registry.diagnostics()["catalog_complete"] is True
    assert runtime.registry.readiness(symbol).ready is True
    assert not hasattr(broker, "_futures_priority_specs_callback")




def test_priority_feed_is_stopped_if_full_catalog_discovery_fails(monkeypatch):
    symbol = "RIH7@RTSX"
    priority_spec = FuturesContractSpec(
        symbol=symbol,
        exchange="RTSX",
        currency="RUB",
        price_tick=Decimal("10"),
        tick_value=Decimal("10"),
        tick_value_source="FINAM_GET_ASSET_PRICE_COST",
        quantity_step=1,
        minimum_quantity=1,
        initial_margin_long=Decimal("1000"),
        initial_margin_short=Decimal("1000"),
        expiration_date=date(2027, 3, 18),
        last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )

    class FailingPriorityBroker(FakeBroker):
        async def get_futures_contract_specs(self):
            diagnostics = {
                "status": "ENRICHING_METADATA",
                "catalog_complete": False,
                "metadata_enrichment": {
                    "processed_candidates": 1,
                    "remaining_candidates": 1,
                },
                "priority_metadata": {
                    "status": "COMPLETE",
                    "completed_symbols": [symbol],
                },
            }
            self._futures_contract_discovery_diagnostics = diagnostics
            await self._futures_priority_specs_callback([priority_spec], diagnostics)
            raise RuntimeError("remaining catalog unavailable")

    class ReadyMarketManager:
        instances = []

        def __init__(self, broker, on_event, **kwargs):
            self.state = {
                "status": "STARTING", "connected": False,
                "symbols": [], "counts": {}, "queue_depth": 0,
            }
            self.stop_calls = 0
            self.instances.append(self)

        async def start(self, symbols):
            self.state.update(
                status="RUNNING", connected=True, symbols=list(symbols),
            )
            return dict(self.state)

        def status(self):
            return dict(self.state)

        async def stop(self):
            self.stop_calls += 1
            self.state.update(status="STOPPED", connected=False)
            return dict(self.state)

    monkeypatch.setattr(
        "app.runtime.FuturesMarketDataManager", ReadyMarketManager
    )
    broker = FailingPriorityBroker(token="test-token", is_demo=True)
    runtime = FuturesRuntime(
        finam_token="test-token",
        order_flow_units=_selected_runtime_units(),
        market_data_config={"diagnostic_symbols": [symbol]},
        broker_factory=lambda **_: broker,
    )
    runtime._connected = True
    runtime.broker = broker

    async def run():
        with pytest.raises(RuntimeError, match="remaining catalog unavailable"):
            await asyncio.wait_for(runtime.refresh_contracts(), timeout=2)

    asyncio.run(run())

    assert ReadyMarketManager.instances[-1].stop_calls == 1
    assert ReadyMarketManager.instances[-1].status()["status"] == "STOPPED"
    assert runtime.market_manager is None
    assert runtime._active_market_symbols == frozenset()
    diagnostics = runtime.registry.diagnostics()
    assert diagnostics["count"] == 0
    assert diagnostics["catalog_complete"] is False
    assert diagnostics["discovery"]["status"] == "REFRESH_FAILED"
    assert diagnostics["discovery"]["priority_feed_cleanup_status"] == "STOPPED"
    assert runtime.paper_worker.status()["running"] is False
    assert runtime.paper_control.status()["armed"] is False



def test_failed_contract_refresh_invalidates_previous_metadata():
    from futures.contract_registry import FuturesContractRegistry

    broker = FakeBroker(token="test-token", is_demo=True)

    async def fail_discovery():
        raise RuntimeError("provider unavailable")

    broker.get_futures_contract_specs = fail_discovery
    runtime = FuturesRuntime(
        finam_token="test-token",
        broker_factory=lambda **_: broker,
    )
    spec = FuturesContractSpec(
        symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("10"), tick_value=Decimal("10"),
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("1000"), initial_margin_short=Decimal("1000"),
        expiration_date=date(2027, 3, 18), last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )
    runtime.registry.replace([spec], catalog_complete=True)

    async def run():
        await runtime.connect_finam()
        try:
            await runtime.refresh_contracts()
        except RuntimeError as exc:
            assert "provider unavailable" in str(exc)
        else:
            raise AssertionError("failed discovery must propagate its error")

    asyncio.run(run())
    diagnostics = runtime.registry.diagnostics()
    assert diagnostics["count"] == 0
    assert diagnostics["catalog_complete"] is False
    assert diagnostics["discovery"]["status"] == "REFRESH_FAILED"
    assert diagnostics["discovery"]["error_kind"] == "RuntimeError"
    assert runtime.subscription_symbols() == ()


def test_application_recovers_interrupted_paper_execution_before_worker_start(tmp_path):
    from futures.paper_execution import FuturesPaperExecutionReport, FuturesPaperFill
    from futures.paper_service import FuturesPaperExecutionService

    symbol = "RIH7@RTSX"
    unit_map = {
        "RIH7": {
            "finam_symbol": symbol, "quantity_unit": "CONTRACTS",
            "book_lot_size": 1, "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        }
    }
    paper_config = {
        "enabled": True, "starting_equity": "50000",
        "risk_per_trade_pct": "0.01", "max_daily_loss_pct": "0.02",
        "max_margin_utilization_pct": "0.25", "max_consecutive_losses": 3,
        "max_open_positions": 1,
        "fees": {symbol: {
            "currency": "RUB",
            "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "2", "execution_per_contract": "1",
            "exit_per_contract": "1", "source": "TEST_VERIFIED", "verified": True,
        }},
        "execution_profiles": {symbol: {
            "stop_distance_ticks": 5, "slippage_ticks_per_side": "0.1",
            "latency_ms": "5", "adverse_selection_ticks": "0",
            "source": "TEST_VERIFIED", "verified": True,
        }},
        "exit_profiles": {symbol: {
            "stop_distance_ticks": 5, "take_profit_r": "2",
            "breakeven_arm_r": "0.75", "breakeven_buffer_ticks": 0,
            "trailing_arm_r": "1.5", "trailing_distance_r": "0.75",
            "partial_profit_arm_r": "0.5", "partial_profit_fraction": "0.5",
            "retry_interval_sec": "2", "source": "TEST_VERIFIED", "verified": True,
        }},
    }
    sessions = {symbol: {
        "timezone": "UTC", "source": "TEST_VERIFIED", "verified": True,
        "weekly_sessions": {
            str(day): [{"start": "00:00", "end": "23:59"}]
            for day in range(7)
        },
    }}
    runtime = FuturesRuntime(
        finam_token="test-token",
        order_flow_units=unit_map,
        paper_config=paper_config,
        session_calendars=sessions,
        market_data_config={
            "paper_state_database_path": str(tmp_path / "paper.sqlite"),
            "max_book_age_sec": 1.5,
        },
    )
    spec = FuturesContractSpec(
        symbol=symbol, exchange="RTSX", currency="RUB",
        price_tick=Decimal("10"), tick_value=Decimal("10"),
        tick_value_source="FINAM_GET_ASSET",
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("1000"), initial_margin_short=Decimal("1000"),
        expiration_date=date(2027, 3, 18), last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )
    runtime.registry.replace([spec])
    runtime._connected = True
    runtime.broker = object()
    runtime.market_manager = type("ReadyMarket", (), {
        "status": lambda self: {
            "status": "RUNNING", "connected": True, "queue_depth": 0,
            "symbol_health": {symbol: {"ready_for_paper": True, "readiness_reasons": []}},
        },
    })()
    runtime._on_market_event(_valid_book_event(time.monotonic()))

    # Persist an immutable two-fill report, then simulate process death after
    # only its first fill has reached the durable ledger.
    report = FuturesPaperExecutionReport(
        symbol=symbol,
        side="BUY",
        requested_quantity=2,
        filled_quantity=2,
        remaining_quantity=0,
        status="FILLED",
        average_price=Decimal("120"),
        total_fee=Decimal("2"),
        fills=(
            FuturesPaperFill(1, Decimal("120"), Decimal("1"), "BOOK_DEPTH", exchange_fee=Decimal("1"), broker_commission=Decimal("0")),
            FuturesPaperFill(1, Decimal("120"), Decimal("1"), "BOOK_DEPTH", exchange_fee=Decimal("1"), broker_commission=Decimal("0")),
        ),
        latency_ms=Decimal("5"),
        adverse_selection_ticks=Decimal("0"),
        reason="RECOVERY_TEST",
        slippage_ticks=Decimal("0"),
    )
    service = FuturesPaperExecutionService(runtime.paper_state)
    original_apply = runtime.paper_state.apply_fill
    calls = 0

    def interrupt_before_second_fill(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated process crash between fills")
        return original_apply(**kwargs)

    runtime.paper_state.apply_fill = interrupt_before_second_fill
    try:
        try:
            service.commit_report(
                spec=spec, order_id="app-startup-recovery", report=report,
            )
        except RuntimeError as exc:
            assert "between fills" in str(exc)
        else:
            raise AssertionError("the simulated interruption must occur")
    finally:
        runtime.paper_state.apply_fill = original_apply

    interrupted = runtime.paper_state.get_order("app-startup-recovery")
    assert interrupted.status == "PARTIAL"
    assert interrupted.filled_quantity == 1
    assert runtime.paper_state.get_position(symbol).quantity == 1
    assert runtime.paper_state.audit_ledger().consistent

    # Start-up must recover the missing immutable-report fill before arming.
    # Allow both wall-clock event time and the monotonic receive clock to advance
    # before the replacement snapshot; the feed rejects duplicate/out-of-order books.
    previous_book = runtime.research.latest_book(symbol)
    assert previous_book is not None, {
        "feed_validation": runtime._feed_validation,
        "research": runtime.research.diagnostics(),
    }
    time.sleep(0.02)
    refresh_event = _valid_book_event(time.monotonic())
    assert refresh_event["received_monotonic"] > previous_book.received_monotonic
    runtime._on_market_event(refresh_event)
    assert runtime.research.latest_book(symbol) is not None, {
        "feed_validation": runtime._feed_validation,
        "research": runtime.research.diagnostics(),
    }
    readiness_before_recovery = runtime._paper_readiness()
    assert (
        readiness_before_recovery["status"] == "READY_FOR_EXPLICIT_START"
        and readiness_before_recovery["market_data_ready"] is True
    ), readiness_before_recovery
    started = runtime.start_paper()
    recovered = runtime.paper_state.get_order("app-startup-recovery")
    position = runtime.paper_state.get_position(symbol)
    assert recovered.status == "FILLED"
    assert recovered.filled_quantity == 2
    assert position.quantity == 2
    assert runtime.paper_state.portfolio_totals()["fees_total"] == Decimal("2")
    assert runtime.paper_state.audit_ledger().consistent
    assert started["worker_started"] is True
    assert started["execution_routed"] is False
    assert started["execution_mode"] == "LOCAL_PAPER_SIMULATOR_ONLY"
    assert runtime.paper_control.status()["armed"] is True
    runtime.stop_paper()
    assert runtime.paper_control.status()["armed"] is False


def test_finam_control_plane_serializes_concurrent_account_snapshots(tmp_path):
    class ConcurrentBroker:
        jwt_token = "stable-jwt"

        def __init__(self):
            self.active = 0
            self.max_active = 0
            self.calls = []

        async def _track(self, name):
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            self.calls.append(name)
            await asyncio.sleep(0.01)
            self.active -= 1

        async def discover_accounts(self):
            await self._track("discover")
            return "DEMO-1001"

        async def get_account(self, account_id):
            assert account_id == "DEMO-1001"
            await self._track("account")
            return {"account_id": account_id, "positions": []}

        async def get_orders(self, account_id):
            assert account_id == "DEMO-1001"
            await self._track("orders")
            return {"account_id": account_id, "orders": []}

    broker = ConcurrentBroker()
    runtime = FuturesRuntime(
        finam_token="test-token",
        market_data_config={
            "paper_state_database_path": str(tmp_path / "paper.sqlite"),
        },
    )
    runtime.broker = broker
    runtime._connected = True

    async def run():
        first, second = await asyncio.gather(
            runtime.reconcile_account(),
            runtime.reconcile_account(),
        )
        return first, second

    first, second = asyncio.run(run())
    assert first["snapshot_complete"] is True
    assert second["snapshot_complete"] is True
    assert first["account_scope"] == second["account_scope"] == "MATCHED"
    assert first["consistent"] is True and second["consistent"] is True
    assert broker.max_active == 1
    assert broker.calls == [
        "discover", "account", "orders",
        "discover", "account", "orders",
    ]
    assert runtime.paper_state.audit_ledger().consistent


def test_application_manages_partial_and_final_exit_through_worker(tmp_path):
    from types import SimpleNamespace
    from futures.research import FuturesResearchObservation
    from futures.scenarios import FuturesScenario

    symbol = "RIH7@RTSX"
    unit_map = {
        "RIH7": {
            "finam_symbol": symbol, "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        }
    }
    paper_config = {
        "enabled": True, "starting_equity": "50000",
        "risk_per_trade_pct": "0.005", "max_daily_loss_pct": "0.02",
        "max_margin_utilization_pct": "0.25", "max_consecutive_losses": 3,
        "max_open_positions": 1,
        "fees": {symbol: {
            "currency": "RUB",
            "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "2",
            "execution_per_contract": "1",
            "exit_per_contract": "1",
            "source": "TEST_VERIFIED", "verified": True,
        }},
        "execution_profiles": {symbol: {
            "stop_distance_ticks": 5, "slippage_ticks_per_side": "0",
            "latency_ms": "5", "adverse_selection_ticks": "0",
            "source": "TEST_VERIFIED", "verified": True,
        }},
        "exit_profiles": {symbol: {
            "stop_distance_ticks": 5, "take_profit_r": "2",
            "breakeven_arm_r": "0.75", "breakeven_buffer_ticks": 0,
            "trailing_arm_r": "1.5", "trailing_distance_r": "0.75",
            "partial_profit_arm_r": "0.5", "partial_profit_fraction": "0.5",
            "retry_interval_sec": "2", "source": "TEST_VERIFIED", "verified": True,
        }},
    }
    sessions = {symbol: {
        "timezone": "UTC", "source": "TEST_VERIFIED", "verified": True,
        "weekly_sessions": {
            str(day): [{"start": "00:00", "end": "23:59"}]
            for day in range(7)
        },
    }}
    runtime = FuturesRuntime(
        finam_token="test-token",
        order_flow_units=unit_map,
        paper_config=paper_config,
        session_calendars=sessions,
        market_data_config={
            "paper_state_database_path": str(tmp_path / "paper.sqlite"),
            "max_book_age_sec": 1.5,
        },
    )
    spec = FuturesContractSpec(
        symbol=symbol, exchange="RTSX", currency="RUB",
        price_tick=Decimal("10"), tick_value=Decimal("10"),
        tick_value_source="FINAM_GET_ASSET",
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("1000"), initial_margin_short=Decimal("1000"),
        expiration_date=date(2027, 3, 18), last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )
    runtime.registry.replace([spec])
    runtime._connected = True
    runtime.broker = object()
    runtime.market_manager = type("ReadyMarket", (), {
        "status": lambda self: {
            "status": "RUNNING", "connected": True, "queue_depth": 0,
            "symbol_health": {symbol: {"ready_for_paper": True, "readiness_reasons": []}},
        },
    })()

    # Each synthetic snapshot gets a fresh exchange timestamp. A timestamp
    # anchored once at test startup can become stale during the multi-step
    # exit/recovery scenario and correctly be rejected by the 1.5 s gate.
    book_event_exchange_time = datetime.now(timezone.utc) - timedelta(milliseconds=10)
    book_event_receive_sequence = 0

    def book_event(bids, asks):
        nonlocal book_event_exchange_time, book_event_receive_sequence
        event_time = datetime.now(timezone.utc)
        if event_time <= book_event_exchange_time:
            event_time = book_event_exchange_time + timedelta(milliseconds=1)
        book_event_exchange_time = event_time
        book_event_receive_sequence += 1
        return {
            "event_type": "ORDER_BOOK", "ticker": "RIH7", "symbol": symbol,
            "bid_levels": bids, "ask_levels": asks, "book_valid": True,
            "received_monotonic": time.monotonic(),
            "receive_sequence": book_event_receive_sequence,
            "order_book_timestamp": event_time.isoformat(),
        }

    runtime._on_market_event(book_event([[100, 10]], [[110, 10]]))
    assert runtime._paper_readiness()["status"] == "READY_FOR_EXPLICIT_START"
    runtime.start_paper()

    observation = FuturesResearchObservation(
        symbol=symbol, status="SHADOW_READY", reason="CONTROLLED_EXIT_E2E",
        closed_bar_count=12,
        structure=SimpleNamespace(reason="TEST_STRUCTURE", atr=Decimal("10")),
        order_flow=SimpleNamespace(
            valid=True, quantity_unit="CONTRACTS", trade_quantity_unit="CONTRACTS",
            spread_ticks=Decimal("1"), queue_imbalance=0.8,
            order_flow_imbalance=3.0, trade_imbalance=0.5,
            classified_trade_ratio=1.0,
        ),
        scenario=FuturesScenario(
            symbol=symbol, setup="TREND_CONTINUATION", direction="BUY",
            status="SHADOW_READY", reason="CONTROLLED_EXIT_E2E",
            evidence=("SPREAD_ACCEPTABLE", "QUEUE_IMBALANCE_SUPPORTS_DIRECTION"),
            blockers=(), order_flow_source="TEST", structure_source="TEST",
        ),
    )
    original_ingest = runtime.research.ingest

    def controlled_ingest(event):
        original_ingest(event)
        book = runtime.research.latest_book(symbol)
        return replace(
            observation,
            received_monotonic=float(event["received_monotonic"]),
            book_received_monotonic=book.received_monotonic if book is not None else None,
        )

    runtime.research.ingest = controlled_ingest
    try:
        # The first snapshot stages an entry. A second fresh snapshot after
        # the configured 5 ms latency deadline permits the simulated fill.
        runtime._on_market_event(book_event([[100, 10]], [[110, 10]]))
        assert runtime.paper_state.get_position(symbol) is None
        assert runtime.paper_worker.status()["counts"]["latency_pending"] == 1
        pending = runtime.paper_worker.status()["pending_entries"]
        assert len(pending) == 1, runtime.paper_worker.status()
        deadline = float(pending[0]["deadline_monotonic"])
        while time.monotonic() <= deadline + 0.01:
            time.sleep(0.001)
        runtime._on_market_event(book_event([[100, 10]], [[110, 10]]))
        # Entry: four contracts are filled at the same tick-aligned ask.
        position = runtime.paper_state.get_position(symbol)
        assert position is not None
        assert position.side == "BUY"
        assert position.quantity == 4
        assert runtime.paper_state.audit_ledger().consistent

        # At +0.6R the configured half-position profit action is armed.
        # The valid two-level book fully fills that partial-position exit.
        partial_exit_book = [[140, 1], [130, 1]]
        runtime._on_market_event(book_event(partial_exit_book, [[150, 10], [160, 10]]))
        observed_exit_book = runtime.research.latest_book(symbol)
        assert observed_exit_book is not None
        assert observed_exit_book.bids[0].price == Decimal("140")
        position = runtime.paper_state.get_position(symbol)
        assert position is not None, runtime._paper_exit_manager.status()
        assert position.quantity == 4, runtime._paper_exit_manager.status()
        pending_exits = runtime._paper_exit_manager.status()["pending_latency_exits"]
        assert len(pending_exits) == 1
        assert pending_exits[0]["reason"] == "PARTIAL_PROFIT"

        # No fill is committed until a fresh post-deadline book arrives.
        time.sleep(0.01)
        runtime._on_market_event(book_event(partial_exit_book, [[150, 10], [160, 10]]))
        position = runtime.paper_state.get_position(symbol)
        assert position is not None, runtime._paper_exit_manager.status()
        assert position.quantity == 2, runtime._paper_exit_manager.status()
        exit_orders = [
            order for order in runtime.paper_state.list_orders()
            if order.order_id.startswith("paper-exit-")
        ]
        assert len(exit_orders) == 1
        assert exit_orders[0].filled_quantity == 2
        assert exit_orders[0].status == "FILLED"
        exit_state = runtime._paper_exit_manager.states.get(symbol)
        assert exit_state["partial_taken"] is True
        assert exit_state["liquidity_limited"] is False
        assert runtime.paper_state.audit_ledger().consistent

        # The target is 2R (210). A later deeper book closes only the
        # remaining two contracts, without a cooldown from the completed partial exit.
        final_exit_book = [[210, 10], [200, 10]]
        runtime._on_market_event(book_event(final_exit_book, [[220, 10], [230, 10]]))
        position = runtime.paper_state.get_position(symbol)
        assert position is not None and position.quantity == 2
        pending_exits = runtime._paper_exit_manager.status()["pending_latency_exits"]
        assert len(pending_exits) == 1
        assert pending_exits[0]["reason"] == "TAKE_PROFIT"
        time.sleep(0.01)
        runtime._on_market_event(book_event(final_exit_book, [[220, 10], [230, 10]]))
        assert runtime.paper_state.get_position(symbol) is None
        exit_orders = [
            order for order in runtime.paper_state.list_orders()
            if order.order_id.startswith("paper-exit-")
        ]
        assert len(exit_orders) == 2
        final_exit = max(exit_orders, key=lambda order: order.created_at)
        assert final_exit.filled_quantity == 2
        assert final_exit.status == "FILLED"
        exit_status = runtime._paper_exit_manager.status()
        assert len(exit_status["recent_outcomes"]) == 1
        assert exit_status["recent_outcomes"][0]["exit_reason"] == "TAKE_PROFIT"
        assert runtime.paper_worker.status()["counts"]["position_exit_fills"] == 2
        assert runtime.paper_worker.status()["counts"]["signals_processed"] == 1
        assert runtime.paper_state.audit_ledger().consistent

        # A continuing READY observation in the same episode cannot reopen
        # the just-closed contract.
        runtime._on_market_event(book_event([[210, 10], [200, 0]], [[220, 10], [230, 0]]))
        assert runtime.paper_state.get_position(symbol) is None
        assert runtime.paper_worker.status()["counts"]["signals_processed"] == 1
        assert len(runtime.paper_state.list_orders()) == 3

        # Simulate a crash after a complete exit fill was committed but before
        # the exit-sidecar outcome could be recorded. The position is flat, so
        # recovery must discover the pending sidecar even without an open row.
        from futures.paper_execution import FuturesPaperExecutionReport, FuturesPaperFill
        exit_manager = runtime._paper_exit_manager
        exit_manager.execution_profiles[symbol] = {
            **exit_manager.execution_profiles[symbol],
            "latency_ms": Decimal("0"),
        }
        opening_report = FuturesPaperExecutionReport(
            symbol=symbol, side="BUY", requested_quantity=1,
            filled_quantity=1, remaining_quantity=0, status="FILLED",
            average_price=Decimal("100"), total_fee=Decimal("1"),
            fills=(FuturesPaperFill(
                1, Decimal("100"), Decimal("1"), "TEST_ENTRY",
                exchange_fee=Decimal("1"), broker_commission=Decimal("0"),
            ),),
            latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
            slippage_ticks=Decimal("0"), reason="TEST_ENTRY",
        )
        exit_manager.execution.commit_report(
            spec=spec, order_id="crash-recovery-open", report=opening_report,
        )
        position = runtime.paper_state.get_position(symbol)
        assert position is not None
        cycle_id = runtime.paper_state.get_position_cycle_id(symbol)
        assert cycle_id
        exit_state = exit_manager._initial_state(
            position, exit_manager.profiles[symbol], spec, cycle_id,
        )
        exit_state["pending_exit"] = {
            "schema_version": 1,
            "order_id": "paper-exit-crash-recovery-test",
            "reason": "TAKE_PROFIT",
            "revision": 0,
            "created_at": datetime(2026, 12, 8, 10, tzinfo=timezone.utc).isoformat(),
            "position_cycle_id": cycle_id,
            "position_side": position.side,
            "position_quantity": position.quantity,
            "exit_side": "SELL",
            "requested_quantity": position.quantity,
        }
        exit_manager.states.save(symbol, exit_state)
        closing_report = FuturesPaperExecutionReport(
            symbol=symbol, side="SELL", requested_quantity=position.quantity,
            filled_quantity=position.quantity, remaining_quantity=0, status="FILLED",
            average_price=Decimal("210"), total_fee=Decimal("1"),
            fills=(FuturesPaperFill(
                position.quantity, Decimal("210"), Decimal("1"), "TEST_EXIT",
                exchange_fee=Decimal("1"), broker_commission=Decimal("0"),
            ),),
            latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
            slippage_ticks=Decimal("0"), reason="TEST_EXIT",
        )
        exit_manager.execution.commit_report(
            spec=spec, order_id="paper-exit-crash-recovery-test",
            report=closing_report,
        )
        assert runtime.paper_state.get_position(symbol) is None

        original_record_outcome = exit_manager.states.record_outcome

        def crash_before_recovered_outcome(_symbol, _outcome):
            raise RuntimeError("simulated crash before exit outcome persistence")

        exit_manager.states.record_outcome = crash_before_recovered_outcome
        with pytest.raises(RuntimeError, match="before exit outcome persistence"):
            exit_manager.process_symbol(
                symbol, now=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
                now_monotonic=time.monotonic(),
            )
        assert runtime.paper_state.get_position(symbol) is None
        assert exit_manager.states.get(symbol)["pending_exit"]["order_id"]
        # The simulated process crash is over; restore the durable store method
        # before exercising recovery on the restarted worker.
        exit_manager.states.record_outcome = original_record_outcome

        # Restart the app-side worker. A fresh market snapshot is supplied
        # while disarmed; the first position-manager pass must recover the
        # completed exit and clear the sidecar without creating another order.
        runtime.stop_paper()
        runtime._on_market_event(book_event(final_exit_book, [[220, 10], [230, 10]]))
        restart_readiness = runtime._paper_readiness()
        assert restart_readiness["status"] == "READY_FOR_EXPLICIT_START", restart_readiness
        assert restart_readiness["market_data_ready"] is True, restart_readiness
        restarted = runtime.start_paper()
        assert restarted["worker_started"] is True
        recovered = runtime.paper_worker._position_manager(observation)
        assert recovered["status"] == "EXIT_RECOVERED"
        assert runtime.paper_state.get_position(symbol) is None
        assert runtime._paper_exit_manager.states.get(symbol) is None
        outcomes = runtime._paper_exit_manager.states.list_outcomes()
        assert any(
            item.get("paper_order_id") == recovered["paper_order_id"]
            for item in outcomes
        )
        assert len(runtime.paper_state.list_orders()) == 5
    finally:
        runtime.research.ingest = original_ingest
        runtime.stop_paper()



def test_market_data_start_stop_control_plane_is_serialized_and_restartable(monkeypatch) -> None:
    from app import runtime as runtime_module

    created = []
    start_entered = asyncio.Event()
    release_start = asyncio.Event()

    class ControlledMarketManager:
        def __init__(self, broker, on_event, **kwargs):
            self.state = "CREATED"
            self.start_calls = 0
            self.stop_calls = 0
            created.append(self)

        async def start(self, symbols):
            self.start_calls += 1
            self.state = "STARTING"
            start_entered.set()
            await release_start.wait()
            self.state = "RUNNING"
            return self.status()

        async def stop(self):
            self.stop_calls += 1
            self.state = "STOPPED"
            return self.status()

        def status(self):
            return {"status": self.state, "connected": self.state == "RUNNING"}

    monkeypatch.setattr(runtime_module, "FuturesMarketDataManager", ControlledMarketManager)
    runtime = FuturesRuntime(finam_token="test-token", broker_factory=FakeBroker)
    runtime.subscription_symbols = lambda: ("RIH7@RTSX",)
    runtime.diagnostic_subscription_symbols = lambda: ()

    async def scenario():
        await runtime.connect_finam()
        first_start = asyncio.create_task(runtime.start_market_data())
        await start_entered.wait()
        second_start = asyncio.create_task(runtime.start_market_data())
        stop = asyncio.create_task(runtime.stop_market_data())
        await asyncio.sleep(0)
        assert len(created) == 1
        assert created[0].start_calls == 1
        release_start.set()

        first_status, second_status, stopped_status = await asyncio.gather(
            first_start, second_start, stop
        )
        assert first_status["status"] == "RUNNING"
        assert second_status["status"] == "RUNNING"
        assert stopped_status["status"] == "STOPPED"
        assert len(created) == 1
        assert created[0].start_calls == 1
        assert created[0].stop_calls == 1

        restarted = await runtime.start_market_data()
        assert restarted["status"] == "RUNNING"
        assert len(created) == 2
        assert created[1] is runtime.market_manager
        assert created[1] is not created[0]
        assert created[1].start_calls == 1
        assert created[0].state == "STOPPED"

        await runtime.stop_market_data()
        await runtime.close()

    asyncio.run(scenario())

def test_closed_runtime_rejects_new_finam_and_market_data_work():
    created = []

    def broker_factory(**kwargs):
        created.append(kwargs)
        return FakeBroker(**kwargs)

    runtime = FuturesRuntime(
        finam_token="test-token",
        broker_factory=broker_factory,
    )

    async def scenario():
        await runtime.close()
        connected = await runtime.connect_finam()
        assert connected["finam"]["jwt_available"] is False
        for operation in (runtime.refresh_contracts, runtime.start_market_data):
            try:
                await operation()
            except RuntimeError as exc:
                assert str(exc) == "FUTURES_RUNTIME_CLOSED"
            else:
                raise AssertionError("closed runtime must reject new control-plane work")
        assert created == []
        assert runtime.market_manager is None
        assert runtime.broker is None

    asyncio.run(scenario())


def test_runtime_close_is_safe_after_manual_paper_stop():
    runtime = FuturesRuntime()
    runtime.stop_paper()

    async def scenario():
        await runtime.close()
        assert runtime._closed is True
        assert runtime.paper_worker.status()["running"] is False
        assert runtime.paper_control.status()["armed"] is False
        assert runtime.broker is None

    asyncio.run(scenario())


def test_runtime_close_is_serialized_and_idempotent():
    runtime = FuturesRuntime()
    calls = []

    class SlowMarketManager:
        def status(self):
            return {"status": "RUNNING"}

        async def stop(self):
            calls.append("stop")
            await asyncio.sleep(0.01)
            return {"status": "STOPPED"}

    runtime.market_manager = SlowMarketManager()
    runtime.broker = object()
    runtime._connected = True

    async def scenario():
        await asyncio.gather(runtime.close(), runtime.close(), runtime.close())
        await runtime.close()
        assert calls == ["stop"]
        assert runtime._close_complete is True
        assert runtime._closed is True
        assert runtime._connected is False
        assert runtime.broker is None
        assert runtime.paper_control.status()["armed"] is False

    asyncio.run(scenario())


def test_runtime_close_retries_feed_stop_after_failure():
    runtime = FuturesRuntime()
    calls = []

    class RecoveringMarketManager:
        def status(self):
            return {"status": "RUNNING"}

        async def stop(self):
            calls.append("stop")
            if len(calls) == 1:
                raise RuntimeError("temporary stop failure")
            return {"status": "STOPPED"}

    runtime.market_manager = RecoveringMarketManager()
    runtime.broker = object()
    runtime._connected = True

    async def scenario():
        try:
            await runtime.close()
        except RuntimeError as exc:
            assert "temporary stop failure" in str(exc)
        else:
            raise AssertionError("first stop attempt must propagate its failure")
        assert runtime._closed is True
        assert runtime._close_complete is False
        assert runtime.broker is None
        await runtime.close()
        assert calls == ["stop", "stop"]
        assert runtime._close_complete is True

    asyncio.run(scenario())



def test_runtime_rejects_malformed_optional_trade_fields_before_feed_acceptance() -> None:
    import time

    runtime = FuturesRuntime(order_flow_units={
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "CONTROLLED_RECONCILIATION",
            "price_tick": "10",
        }
    })
    event = {
        "event_type": "INSTRUMENT_TRADE",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "price": "100",
        "size": "1",
        "side": 7,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "received_monotonic": time.monotonic(),
    }
    assert runtime._on_market_event(event) is False
    counters = runtime.status()["research"]["feed_validation"]
    assert counters["received"] == 1
    assert counters["accepted"] == 0
    assert counters["malformed"] == 1

def test_failed_finam_schedule_refresh_invalidates_stale_verified_profile():
    from futures.session_calendar import FuturesSessionCalendar

    class ScheduleBroker:
        async def get_asset_schedule(self, symbol):
            if symbol == "RIH7@RTSX":
                raise TimeoutError("Finam schedule timeout")
            return {
                "symbol": symbol,
                "sessions": [{
                    "type": "TRADE",
                    "interval": {
                        "start_time": "2026-12-15T10:00:00+03:00",
                        "end_time": "2026-12-15T18:50:00+03:00",
                    },
                }],
            }

    runtime = FuturesRuntime()
    runtime.broker = ScheduleBroker()
    runtime._connected = True
    stale = {
        "timezone": "Europe/Moscow",
        "source": "FINAM_ASSET_SCHEDULE",
        "verified": True,
        "weekly_sessions": {},
        "holidays": [],
        "special_sessions": {
            "2026-12-15": [{"start": "10:00", "end": "18:50"}],
        },
    }
    runtime._session_calendars = {
        "RIH7@RTSX": stale,
        "SIH7@RTSX": stale,
    }

    result = asyncio.run(runtime._refresh_finam_session_calendars(
        ("RIH7@RTSX", "SIH7@RTSX")
    ))

    assert result["loaded"] == 1
    assert result["blocked"] == 1
    assert "RIH7@RTSX" not in runtime._session_calendars
    assert "SIH7@RTSX" in runtime._session_calendars
    assert FuturesSessionCalendar(runtime._session_calendars).profile_status(
        "RIH7@RTSX"
    )["reason"] == "SESSION_CALENDAR_MISSING"




def test_exchange_time_guard_rejects_stale_order_book_before_research_mutation() -> None:
    from datetime import datetime, timedelta, timezone
    import time

    runtime = FuturesRuntime(market_data_config={
        "validate_exchange_timestamps": True,
        "max_exchange_book_age_sec": 5,
    })
    symbol = "RIH7@RTSX"
    runtime._active_market_symbols = frozenset({symbol})
    event = _valid_book_event(time.monotonic())
    event["order_book_timestamp"] = (
        datetime.now(timezone.utc) - timedelta(seconds=10)
    ).isoformat()

    assert runtime._on_market_event(event) is False
    validation = runtime.status()["research"]["exchange_time_validation"]
    assert validation["rejected_stale_order_book"] == 1
    assert validation["last_rejection"] == "STALE_EXCHANGE_TIMESTAMP"
    assert runtime.research is None or runtime.research.latest_book(symbol) is None


def test_exchange_time_guard_rejects_late_trade_and_future_timestamp() -> None:
    from datetime import datetime, timedelta, timezone
    import time

    runtime = FuturesRuntime(market_data_config={
        "validate_exchange_timestamps": True,
        "max_exchange_trade_age_sec": 30,
        "max_exchange_future_skew_sec": 2,
    })
    runtime._active_market_symbols = frozenset({"RIH7@RTSX"})
    base = {
        "event_type": "INSTRUMENT_TRADE",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "price": "100",
        "size": "1",
        "side": "BUY",
        "received_monotonic": time.monotonic(),
    }
    late = {
        **base,
        "timestamp": (datetime.now(timezone.utc) - timedelta(minutes=2)).isoformat(),
    }
    future = {
        **base,
        "timestamp": (datetime.now(timezone.utc) + timedelta(seconds=10)).isoformat(),
    }

    assert runtime._on_market_event(late) is False
    assert runtime._on_market_event(future) is False
    validation = runtime.status()["research"]["exchange_time_validation"]
    assert validation["rejected_stale_trades"] == 1
    assert validation["rejected_future"] == 1
    assert validation["event_age_buckets"]["trades"]["FUTURE_BEYOND_TOLERANCE"] == 1



def test_small_future_exchange_clock_skew_is_labeled_tolerated_not_rejected() -> None:
    from datetime import datetime, timedelta, timezone
    import time

    runtime = FuturesRuntime(market_data_config={
        "validate_exchange_timestamps": True,
        "max_exchange_future_skew_sec": 2,
    })
    symbol = "RIH7@RTSX"
    runtime._active_market_symbols = frozenset({symbol})
    received_at = datetime.now(timezone.utc)
    event = {
        "event_type": "INSTRUMENT_TRADE",
        "symbol": symbol,
        "ticker": "RIH7",
        "price": "100",
        "size": "1",
        "trade_id": "future-skew-within-tolerance",
        "timestamp": (received_at + timedelta(milliseconds=250)).isoformat(),
        "received_at_utc": received_at.isoformat(),
        "received_monotonic": time.monotonic(),
    }

    assert runtime._on_market_event(event) is True
    validation = runtime.status()["research"]["exchange_time_validation"]
    assert validation["rejected_future"] == 0
    assert validation["event_age_buckets"]["trades"]["FUTURE_WITHIN_TOLERANCE"] == 1
    assert (
        validation["socket_ingress_age_buckets"]["trades"][
            "PROVIDER_TIMESTAMP_AHEAD_OF_INGRESS"
        ] == 1
    )



def test_exchange_time_guard_fails_closed_on_missing_or_invalid_timestamp() -> None:
    import time

    runtime = FuturesRuntime(market_data_config={
        "validate_exchange_timestamps": True,
    })
    runtime._active_market_symbols = frozenset({"RIH7@RTSX"})
    base = _valid_book_event(time.monotonic())
    missing = {key: value for key, value in base.items() if key != "order_book_timestamp"}
    invalid = {**base, "order_book_timestamp": "not-an-exchange-time"}

    assert runtime._on_market_event(missing) is False
    assert runtime._on_market_event(invalid) is False
    validation = runtime.status()["research"]["exchange_time_validation"]
    assert validation["rejected_missing_or_invalid"] == 2


def test_exchange_time_guard_is_enabled_by_default_and_can_be_explicitly_disabled() -> None:
    enabled = FuturesRuntime()
    disabled = FuturesRuntime(market_data_config={"validate_exchange_timestamps": False})
    assert enabled.status()["research"]["exchange_time_validation"]["enabled"] is True
    assert disabled.status()["research"]["exchange_time_validation"]["enabled"] is False



def test_runtime_session_refresh_reports_non_trade_finam_intervals() -> None:
    class ScheduleBroker:
        async def get_asset_schedule(self, symbol: str):
            return {
                "symbol": symbol,
                "sessions": [
                    {
                        "type": "TRADE",
                        "interval": {
                            "start_time": "2026-12-15T10:00:00+03:00",
                            "end_time": "2026-12-15T12:00:00+03:00",
                        },
                    },
                    {
                        "type": "CLEARING",
                        "interval": {
                            "start_time": "2026-12-15T12:00:00+03:00",
                            "end_time": "2026-12-15T13:00:00+03:00",
                        },
                    },
                    {
                        "type": "TRADE",
                        "interval": {
                            "start_time": "2026-12-15T13:00:00+03:00",
                            "end_time": "2026-12-15T18:50:00+03:00",
                        },
                    },
                ],
            }

    runtime = FuturesRuntime(finam_token="test-token")
    runtime._connected = True
    runtime.broker = ScheduleBroker()

    result = asyncio.run(runtime._refresh_finam_session_calendars(("RIH7@RTSX",)))

    assert result["loaded"] == 1
    assert result["blocked"] == 0
    assert result["excluded_session_types"] == {"CLEARING": 1}
    assert runtime._automatic_data_state["session_profiles_excluded_types"] == {
        "CLEARING": 1
    }
    assert runtime._session_calendar.resolve(
        "RIH7@RTSX", datetime(2026, 12, 15, 9, 30, tzinfo=timezone.utc)
    )["status"] == "CLOSED"



def test_runtime_status_exposes_automation_task_and_operational_log_health(tmp_path):
    runtime = FuturesRuntime(market_data_config={
        "paper_state_database_path": str(tmp_path / "paper-state.sqlite3"),
    })
    report = runtime.status()

    assert report["automation"]["task_state"] == "NOT_STARTED"
    assert "task_error" in report["automation"]
    logs = report["operational_logs"]
    assert isinstance(logs["configured"], bool)
    assert isinstance(logs["healthy"], bool)
    assert logs["expected_stream_count"] == 2
    assert isinstance(logs["streams"], list)



def test_http_api_rejects_cross_site_state_changes():
    from fastapi.testclient import TestClient

    class StubRuntime:
        async def startup(self):
            return {}

        async def close(self):
            return None

        def resume_paper_automation(self):
            return {"status": "RESUME_REQUESTED"}

        def pause_paper_entries(self):
            return {"status": "ENTRIES_PAUSED"}

        def stop_paper(self):
            return {"status": "DISARMED"}

    app = create_app(runtime_factory=StubRuntime)
    with TestClient(app) as client:
        rejected = client.post(
            "/api/v1/futures/paper/stop",
            headers={
                "Origin": "https://untrusted.example",
                "Sec-Fetch-Site": "cross-site",
            },
        )
        assert rejected.status_code == 403

        rejected_pause = client.post(
            "/api/v1/futures/paper/pause",
            headers={
                "Origin": "https://untrusted.example",
                "Sec-Fetch-Site": "cross-site",
            },
        )
        assert rejected_pause.status_code == 403

        same_origin = {
            "Origin": "http://testserver",
            "Sec-Fetch-Site": "same-origin",
        }
        manual_start = client.post(
            "/api/v1/futures/paper/start",
            headers=same_origin,
        )
        assert manual_start.status_code == 200
        assert manual_start.json()["status"] == "RESUME_REQUESTED"

        paused = client.post(
            "/api/v1/futures/paper/pause",
            headers=same_origin,
        )
        assert paused.status_code == 200
        assert paused.json()["status"] == "ENTRIES_PAUSED"

        accepted = client.post(
            "/api/v1/futures/paper/stop",
            headers=same_origin,
        )
        assert accepted.status_code == 200
        assert accepted.json()["status"] == "DISARMED"



def test_contract_refresh_does_not_invent_external_exchange_fees(tmp_path):
    symbol = "RIH7@RTSX"
    spec = FuturesContractSpec(
        symbol=symbol, exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("1"),
        tick_value_source="FINAM_GET_ASSET",
        price_cost=Decimal("10"), price_cost_source="FINAM_GET_ASSET",
        is_tradable=True,
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )

    class FeeBroker:
        async def get_futures_contract_specs(self):
            return [spec]

    paper_config = {
        "enabled": True, "starting_equity": "50000",
        "risk_per_trade_pct": "0.0025", "max_daily_loss_pct": "0.01",
        "max_margin_utilization_pct": "0.20", "max_consecutive_losses": 3,
        "max_open_positions": 1,
        "broker_commission": {
            "mode": "TURNOVER_RATE", "rate": "0.0001", "currency": "RUB",
            "source": "FINAM_TARIFF_STRATEG_USER_PROVIDED", "verified": True,
        },
        "fees": {},
    }
    runtime = FuturesRuntime(
        paper_config=paper_config,
        market_data_config={
            "research_journal_path": str(tmp_path / "research.sqlite3"),
            "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
        },
    )
    runtime._connected = True
    runtime.broker = FeeBroker()
    result = asyncio.run(runtime.refresh_contracts())
    assert result["configured_fee_symbols"] == []
    assert runtime._paper_config["fees"] == {}
    from futures.paper_policy import FuturesPaperPolicyError, FuturesPaperRiskConfig
    policy = FuturesPaperRiskConfig.from_mapping(runtime._paper_config)
    try:
        policy.fee_for(symbol)
    except FuturesPaperPolicyError:
        pass
    else:
        raise AssertionError("unverified exchange fees must continue to block PAPER")


def test_raw_volume_diagnostics_capture_event_before_research_unit_rejection():
    received_at = datetime.now(timezone.utc).isoformat()
    runtime = FuturesRuntime()
    captured = []

    class RejectingResearch:
        last_ingest_accepted = False

        def ingest(self, event):
            return None

    runtime.research = RejectingResearch()
    runtime.volume_diagnostics.record = lambda event: captured.append(dict(event))
    event = {
        "event_type": "INSTRUMENT_TRADE",
        "symbol": "RIH7@RTSX",
        "price": "100000",
        "size": "2",
        "trade_id": "provider-trade-42",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "received_at_utc": received_at,
        "received_monotonic": time.monotonic(),
    }

    assert runtime._on_market_event(event) is False
    assert len(captured) == 1
    assert captured[0]["trade_id"] == "provider-trade-42"
    assert captured[0]["received_at_utc"] == received_at



def test_research_order_book_rejection_does_not_reset_valid_provider_delta_chain() -> None:
    class InvalidatingBroker(FakeBroker):
        def __init__(self) -> None:
            super().__init__(token="test-token", is_demo=True)
            self.invalidations = []

        def invalidate_order_book_stream_state(self, symbol, *, reason):
            self.invalidations.append((symbol, reason))
            return True

    class RejectingResearch:
        last_ingest_accepted = False
        last_ingest_rejection_reason = "OUT_OF_ORDER_EXCHANGE_TIMESTAMP"

        def ingest(self, event):
            return None

    runtime = FuturesRuntime()
    broker = InvalidatingBroker()
    runtime.broker = broker
    runtime.research = RejectingResearch()
    runtime.research_journal.record_market_event = lambda *_args, **_kwargs: None

    event = _valid_book_event(time.monotonic())
    assert runtime._on_market_event(event) is False
    assert broker.invalidations == []
    assert event["_research_rejection_reason"] == "OUT_OF_ORDER_EXCHANGE_TIMESTAMP"
    assert runtime._feed_validation["research_rejected"] == 1
    assert runtime._feed_validation["last_research_rejection_reason"] == (
        "OUT_OF_ORDER_EXCHANGE_TIMESTAMP"
    )
    assert runtime._feed_validation["research_rejection_reasons"] == {
        "OUT_OF_ORDER_EXCHANGE_TIMESTAMP": 1,
    }



def test_runtime_blocks_unknown_finam_session_labels_and_exposes_provider_diagnostics() -> None:
    class ScheduleBroker:
        async def get_asset_schedule(self, symbol: str):
            return {
                "symbol": symbol,
                "sessions": [
                    {
                        "type": "TRADE_SESSION",
                        "interval": {
                            "start_time": "2026-12-15T10:00:00+03:00",
                            "end_time": "2026-12-15T18:50:00+03:00",
                        },
                    },
                    {
                        "type": "CLEARING",
                        "interval": {
                            "start_time": "2026-12-15T18:50:00+03:00",
                            "end_time": "2026-12-15T19:00:00+03:00",
                        },
                    },
                ],
            }

    runtime = FuturesRuntime(finam_token="test-token")
    runtime._connected = True
    runtime.broker = ScheduleBroker()

    result = asyncio.run(
        runtime._refresh_finam_session_calendars(("RIH7@RTSX",))
    )

    assert result["loaded"] == 0
    assert result["blocked"] == 1
    blocked = result["blocked_symbols"][0]
    assert blocked["reason"] == "FINAM_SCHEDULE_TRADE_INTERVALS_MISSING"
    assert blocked["provider_diagnostics"]["session_types"] == {
        "CLEARING": 1, "TRADE_SESSION": 1,
    }
    assert runtime._automatic_data_state["session_profiles_loaded"] == 0
    assert runtime._automatic_data_state["session_profiles_blocked"] == 1
    assert runtime._automatic_data_state["session_profiles_blocked_details"][0][
        "provider_diagnostics"
    ]["interval_shapes"] == {"end_time+start_time": 2}
    assert runtime._session_calendar.resolve(
        "RIH7@RTSX", datetime(2026, 12, 15, 8, 0, tzinfo=timezone.utc)
    )["is_open"] is False



@pytest.mark.smoke
def test_feed_rejection_diagnostics_separate_pipeline_and_exchange_timestamp_reasons():
    diagnostics = FuturesRuntime._build_feed_rejection_diagnostics(
        {
            "received": 100,
            "accepted": 80,
            "malformed": 2,
            "unexpected_symbol": 3,
            "research_rejected": 15,
            "duplicate_trade_id": 6,
        },
        {
            "rejected_stale_order_book": 4,
            "rejected_stale_trades": 5,
            "rejected_future": 1,
            "rejected_missing_or_invalid": 2,
        },
    )

    assert diagnostics == {
        "event_validation": {
            "malformed": 2,
            "unexpected_symbol": 3,
            "research_rejected": 15,
        },
        "deduplication": {"duplicate_trade_id": 6},
        "exchange_timestamps": {
            "rejected_stale_order_book": 4,
            "rejected_stale_trades": 5,
            "rejected_future": 1,
            "rejected_missing_or_invalid": 2,
        },
    }
    assert FuturesRuntime._build_feed_rejection_diagnostics({}, {}) == {
        "event_validation": {},
        "deduplication": {},
        "exchange_timestamps": {},
    }


def test_finam_market_data_units_remain_provisional_without_documented_scale():
    raw = {
        "SIH7": {
            "finam_symbol": "SIH7@RTSX",
            "quantity_unit": "RAW_FEED_UNITS",
            "trade_quantity_unit": "RAW_FEED_UNITS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "PROVISIONAL_FINAM_RTSX_CONTRACT_UNIT_ASSUMPTION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "PROVISIONAL_FINAM_RTSX_CONTRACT_UNIT_ASSUMPTION",
            "price_tick": "1",
        }
    }
    accepted, rejected = validate_order_flow_units(raw, allow_provisional_research=True)
    assert rejected == []
    profile = accepted["SIH7"]
    assert profile["quantity_unit"] == "RAW_FEED_UNITS"
    assert profile["trade_quantity_unit"] == "RAW_FEED_UNITS"
    assert profile["book_unit_status"] == "PROVISIONAL"
    assert profile["trade_unit_status"] == "PROVISIONAL"
    assert profile["unit_mapping_status"] == "PROVISIONAL"


def test_provisional_raw_units_still_cannot_be_promoted_to_contracts():
    raw = {
        "SIH7": {
            "finam_symbol": "SIH7@RTSX",
            "quantity_unit": "RAW_FEED_UNITS",
            "trade_quantity_unit": "RAW_FEED_UNITS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "PROVISIONAL_FINAM_RTSX_CONTRACT_UNIT_ASSUMPTION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "PROVISIONAL_FINAM_RTSX_CONTRACT_UNIT_ASSUMPTION",
            "price_tick": "1",
        }
    }
    accepted, rejected = validate_order_flow_units(raw, allow_provisional_research=False)
    assert accepted == {}
    assert rejected

def test_calendar_refresh_publishes_incremental_progress_during_finam_requests():
    class SlowScheduleBroker:
        def __init__(self):
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def get_asset_schedule(self, symbol: str):
            self.started.set()
            await self.release.wait()
            return {
                "symbol": symbol,
                "sessions": [{
                    "type": "TRADE",
                    "interval": {
                        "start_time": "2026-12-15T10:00:00+03:00",
                        "end_time": "2026-12-15T18:50:00+03:00",
                    },
                }],
            }

    runtime = FuturesRuntime(finam_token="test-token")
    runtime._connected = True
    broker = SlowScheduleBroker()
    runtime.broker = broker

    async def scenario():
        task = asyncio.create_task(runtime._refresh_finam_session_calendars(
            ("RIH7@RTSX", "SIH7@RTSX")
        ))
        await asyncio.wait_for(broker.started.wait(), timeout=1.0)
        await asyncio.sleep(0)
        progress = runtime.status()["automation"]["session_refresh_progress"]
        assert progress["status"] == "RUNNING"
        assert progress["total"] == 2
        assert progress["completed"] == 0
        assert progress["in_flight"] >= 1
        assert progress["queued"] <= 1

        broker.release.set()
        result = await task
        final_progress = runtime.status()["automation"]["session_refresh_progress"]
        assert result["loaded"] == 2
        assert final_progress["status"] == "COMPLETE"
        assert final_progress["completed"] == 2
        assert final_progress["loaded"] == 2
        assert final_progress["blocked"] == 0
        assert final_progress["progress_pct"] == 100
        assert final_progress["eta_seconds"] == 0.0

    asyncio.run(scenario())

def test_paper_status_distinguishes_verified_broker_turnover_fee_from_missing_exchange_fee():
    runtime = FuturesRuntime(
        paper_config={
            "enabled": False,
            "fees": {},
            "broker_commission": {
                "mode": "TURNOVER_RATE",
                "rate": "0.0001",
                "currency": "RUB",
                "source": "FINAM_TARIFF_STRATEG_USER_PROVIDED",
                "verified": True,
            },
        },
    )
    status = runtime._paper_status()
    commission = status["readiness"]["commission_diagnostics"]
    assert commission["broker_commission"]["verified"] is True
    assert commission["broker_commission"]["rate"] == "0.0001"
    assert commission["exchange_fee_schedules"]["configured_symbols"] == []


def test_official_finam_rtsx_lot_semantics_are_verified_contract_units():
    raw = {
        "SIH7": {
            "finam_symbol": "SIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "trade_quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE,
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE,
            "market_data_source_unit": "LOTS",
            "price_tick": "1",
            "source": "FINAM_OFFICIAL_RTSX_FUTURES_MARKET_DATA_LOTS",
        }
    }
    accepted, rejected = validate_order_flow_units(
        raw, allow_provisional_research=False
    )
    assert rejected == []
    profile = accepted["SIH7"]
    assert profile["quantity_unit"] == "CONTRACTS"
    assert profile["trade_quantity_unit"] == "CONTRACTS"
    assert profile["book_unit_status"] == "VERIFIED"
    assert profile["trade_unit_status"] == "VERIFIED"
    assert profile["unit_mapping_status"] == "VERIFIED"
    assert profile["book_lot_size"] == 1
    assert profile["trade_size_multiplier"] == 1


def test_official_finam_rtsx_unit_evidence_cannot_be_reused_for_other_mics_or_scales():
    evidence = FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE
    base = {
        "quantity_unit": "CONTRACTS",
        "trade_quantity_unit": "CONTRACTS",
        "book_lot_size": 1,
        "book_lot_size_evidence": evidence,
        "trade_size_multiplier": 1,
        "trade_size_multiplier_evidence": evidence,
        "price_tick": "1",
    }
    wrong_mic, wrong_mic_errors = validate_order_flow_units({
        "SBER": {"finam_symbol": "SBER@MISX", **base}
    })
    wrong_scale, wrong_scale_errors = validate_order_flow_units({
        "SIH7": {"finam_symbol": "SIH7@RTSX", **{**base, "book_lot_size": 2}}
    })
    raw_unit, raw_unit_errors = validate_order_flow_units({
        "SIH7": {"finam_symbol": "SIH7@RTSX", **{**base, "quantity_unit": "RAW_FEED_UNITS"}}
    })
    assert wrong_mic == {}
    assert wrong_scale == {}
    assert raw_unit == {}
    assert wrong_mic_errors and wrong_scale_errors and raw_unit_errors


def _verified_rtsx_future_spec(**overrides):
    values = {
        "symbol": "SIH7@RTSX",
        "exchange": "RTSX",
        "currency": "RUB",
        "price_tick": Decimal("1"),
        "tick_value": Decimal("1"),
        "tick_value_source": "FINAM_GET_ASSET_PRICE_COST",
        "price_cost": Decimal("1"),
        "price_cost_source": "FINAM_GET_ASSET_PRICE_COST",
        "contract_size": Decimal("1000"),
        "contract_size_source": "FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        "exchange_lot_size": Decimal("1000"),
        "exchange_lot_size_source": "FINAM_GET_ASSET_LOT_SIZE",
        "quantity_step": 1,
        "quantity_step_source": "FINAM_GET_ASSET_PARAMS_TRADE_LOT_SIZE",
        "minimum_quantity": 1,
        "initial_margin_long": Decimal("12000"),
        "initial_margin_short": Decimal("12500"),
        "expiration_date": date(2027, 3, 18),
        "last_trade_date": date(2027, 3, 18),
        "is_tradable": True,
        "metadata_source": "FINAM_GET_ASSET+GET_ASSET_PARAMS",
    }
    values.update(overrides)
    return FuturesContractSpec(**values)


def test_finam_rtsx_futures_profile_uses_one_to_one_lot_mapping():
    profile = build_finam_rtsx_futures_unit_profile(_verified_rtsx_future_spec())
    assert profile is not None
    assert profile["finam_symbol"] == "SIH7@RTSX"
    assert profile["quantity_unit"] == "CONTRACTS"
    assert profile["trade_quantity_unit"] == "CONTRACTS"
    assert profile["market_data_source_unit"] == "LOTS"
    assert profile["lot_to_contract_multiplier"] == 1
    assert profile["book_lot_size"] == 1
    assert profile["trade_size_multiplier"] == 1
    assert profile["book_lot_size_evidence"] == FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE
    assert profile["trade_size_multiplier_evidence"] == FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE


def test_finam_rtsx_futures_profile_requires_exact_rtsx_and_positive_sourced_lot_metadata():
    from types import SimpleNamespace

    assert build_finam_rtsx_futures_unit_profile(
        _verified_rtsx_future_spec(symbol="SIH7@MISX", exchange="MISX")
    ) is None
    for invalid_lot in (None, Decimal("0")):
        assert build_finam_rtsx_futures_unit_profile(SimpleNamespace(
            symbol="SIH7@RTSX", exchange="RTSX", is_tradable=True,
            metadata_conflicts=(), price_tick=Decimal("1"),
            exchange_lot_size=invalid_lot,
            exchange_lot_size_source="FINAM_GET_ASSET_LOT_SIZE",
        )) is None
    assert build_finam_rtsx_futures_unit_profile(
        _verified_rtsx_future_spec(exchange_lot_size_source="unknown")
    ) is None
    assert build_finam_rtsx_futures_unit_profile(
        _verified_rtsx_future_spec(is_tradable=False)
    ) is None
    assert build_finam_rtsx_futures_unit_profile(
        _verified_rtsx_future_spec(metadata_conflicts=("PRICE_TICK_CONFLICT",))
    ) is None

    # GetAsset.lot_size describes the underlying quantity of an exchange lot.
    # It is not the Finam order-book/trade size multiplier.
    profile = build_finam_rtsx_futures_unit_profile(
        _verified_rtsx_future_spec(exchange_lot_size=Decimal("1000"))
    )
    assert profile is not None
    assert profile["exchange_lot_size_metadata"] == "1000"
    assert profile["exchange_lot_size_metadata_source"] == "FINAM_GET_ASSET_LOT_SIZE"
    assert profile["book_lot_size"] == 1
    assert profile["trade_size_multiplier"] == 1
    assert profile["exchange_lot_size_used_as_market_data_multiplier"] is False


def test_refresh_applies_official_rtsx_unit_profile_without_provisional_research_flag():
    symbol = "SIH7@RTSX"
    spec = FuturesContractSpec(
        symbol=symbol,
        exchange="RTSX",
        currency="RUB",
        price_tick=Decimal("1"),
        tick_value=Decimal("1"),
        tick_value_source="FINAM_GET_ASSET_PRICE_COST",
        price_cost=Decimal("1"),
        price_cost_source="FINAM_GET_ASSET_PRICE_COST",
        exchange_lot_size=Decimal("1000"),
        exchange_lot_size_source="FINAM_GET_ASSET_LOT_SIZE",
        quantity_step=1,
        quantity_step_source="FINAM_GET_ASSET_PARAMS_TRADE_LOT_SIZE",
        minimum_quantity=1,
        is_tradable=True,
    )

    class UnitBroker:
        async def get_futures_contract_specs(self):
            return [spec]

    runtime = FuturesRuntime(
        paper_config={
            "enabled": True,
            "fees": {},
            "execution_profiles": {symbol: {"source": "TEST"}},
            "exit_profiles": {symbol: {"source": "TEST"}},
        },
        market_data_config={
            "allow_provisional_market_data_units_for_research": False,
            "allow_provisional_market_data_units_for_paper": False,
        },
    )
    runtime._connected = True
    runtime.broker = UnitBroker()
    asyncio.run(runtime.refresh_contracts())

    profile = runtime.units["SIH7"]
    assert profile["finam_symbol"] == symbol
    assert profile["quantity_unit"] == "CONTRACTS"
    assert profile["trade_quantity_unit"] == "CONTRACTS"
    assert profile["unit_mapping_status"] == "VERIFIED"
    assert profile["book_lot_size"] == 1
    assert profile["trade_size_multiplier"] == 1
    assert profile["book_lot_size_evidence"] == FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE
    assert profile["trade_size_multiplier_evidence"] == FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE


def test_resume_paper_automation_reuses_existing_warmup_gates_without_direct_start():
    runtime = FuturesRuntime(
        market_data_config={"auto_start_paper": True},
        paper_config={"enabled": True},
    )
    runtime._paper_auto_paused = True
    calls = []

    def gated_check():
        calls.append("gates_checked")
        return {"status": "COLLECTING_STRATEGY_HISTORY"}

    runtime._maybe_auto_start_paper = gated_check
    runtime._paper_status = lambda: {
        "worker_started": False,
        "auto_start": {"status": "COLLECTING_STRATEGY_HISTORY"},
    }
    result = runtime.resume_paper_automation()

    assert runtime._paper_auto_paused is False
    assert calls == ["gates_checked"]
    assert result["worker_started"] is False
    assert result["auto_start"]["status"] == "COLLECTING_STRATEGY_HISTORY"

def test_resume_existing_paper_worker_requires_strategy_warmup_and_ledger_check():
    from types import SimpleNamespace

    runtime = FuturesRuntime(
        paper_config={"enabled": True},
        market_data_config={"auto_start_paper": True},
    )
    readiness = {
        "status": "READY_FOR_EXPLICIT_START",
        "enabled": True,
        "market_data_ready": True,
        "ready_contract_count": 2,
        "contracts": [
            {"symbol": "SIH7@RTSX", "ready": True, "selected_for_paper": True},
            {"symbol": "CRH7@RTSX", "ready": True, "selected_for_paper": True},
        ],
    }
    runtime.paper_worker.start(
        armed=True,
        readiness=readiness,
        processor=lambda item: {"status": "PAPER_FILLED"},
        position_manager=lambda item: {"status": "NO_OPEN_POSITION"},
        started_at="test",
    )
    runtime.paper_worker.pause_entries()
    runtime._paper_auto_paused = True
    runtime.paper_control.disarm(changed_at="test")
    runtime._paper_readiness = lambda: readiness
    runtime._paper_ledger_audit = {"consistent": True}
    runtime._refresh_paper_ledger_audit = lambda: None
    runtime.research = SimpleNamespace(
        diagnostics=lambda: {"closed_bar_counts": {
            "SIH7@RTSX": 8, "CRH7@RTSX": 7,
        }},
        structure_policy=SimpleNamespace(min_bars=8),
    )
    runtime.research_journal.record_paper_event = lambda *args, **kwargs: None
    runtime._paper_status = lambda: {"worker": runtime.paper_worker.status()}

    with pytest.raises(RuntimeError, match="PAPER_STRATEGY_WARMUP_INCOMPLETE"):
        runtime.resume_paper_automation()
    assert runtime.paper_worker.status()["entries_enabled"] is False
    assert runtime.paper_control.status()["armed"] is False

    runtime.research = SimpleNamespace(
        diagnostics=lambda: {"closed_bar_counts": {
            "SIH7@RTSX": 8, "CRH7@RTSX": 8,
        }},
        structure_policy=SimpleNamespace(min_bars=8),
    )
    result = runtime.resume_paper_automation()
    assert result["worker"]["running"] is True
    assert result["worker"]["entries_enabled"] is True
    assert result["worker"]["position_management_active"] is True
    assert runtime.paper_control.status()["armed"] is True
    assert runtime._paper_auto_paused is False

def test_runtime_pause_entries_preserves_worker_position_management_and_disarms_new_entries():
    runtime = FuturesRuntime()
    readiness = {
        "status": "READY_FOR_EXPLICIT_START",
        "enabled": True,
        "ready_contract_count": 1,
    }
    runtime.paper_control.arm(readiness, changed_at="test")
    runtime.paper_worker.start(
        armed=True,
        readiness=readiness,
        processor=lambda item: {"status": "PAPER_FILLED"},
        position_manager=lambda item: {"status": "NO_OPEN_POSITION"},
        started_at="test",
    )
    runtime.research_journal.record_paper_event = lambda *args, **kwargs: None
    runtime._paper_status = lambda: {"worker": runtime.paper_worker.status()}

    result = runtime.pause_paper_entries()

    assert runtime.paper_worker.status()["running"] is True
    assert result["worker"]["entries_enabled"] is False
    assert result["worker"]["position_management_active"] is True
    assert runtime.paper_control.status()["armed"] is False
    assert runtime._paper_auto_paused is True



def test_market_event_journal_persists_bounded_exchange_rejection_reason():
    class InvalidatingBroker(FakeBroker):
        def invalidate_order_book_stream_state(self, symbol, *, reason):
            return True

    runtime = FuturesRuntime()
    runtime.broker = InvalidatingBroker(token="test-token", is_demo=True)
    runtime.broker.jwt_token = "test-jwt"
    runtime._active_market_symbols = frozenset({"RIH7@RTSX"})
    captured = []
    runtime.research_journal.record_market_event = (
        lambda event, outcome: captured.append((dict(event), outcome)) or True
    )
    event = _valid_book_event(time.monotonic())
    event["order_book_timestamp"] = (
        datetime.now(timezone.utc) - timedelta(seconds=2)
    ).isoformat()

    assert runtime._on_market_event(event) is False
    assert len(captured) == 1
    persisted_event, outcome = captured[0]
    assert outcome == "REJECTED_STALE_EXCHANGE_TIMESTAMP"
    assert persisted_event["_diagnostic_rejection_reason"] == "STALE_EXCHANGE_TIMESTAMP"


def test_automatic_paper_state_journals_only_meaningful_transitions():
    runtime = FuturesRuntime()
    recorded = []
    runtime.research_journal.record_runtime_event = (
        lambda level, event_type, payload: recorded.append(
            (level, event_type, dict(payload))
        ) or True
    )

    runtime._set_automatic_paper_state(
        "WAITING_FOR_MARKET_READINESS",
        "first message",
        ["MARKET_DATA_NOT_READY"],
    )
    runtime._set_automatic_paper_state(
        "WAITING_FOR_MARKET_READINESS",
        "updated user-facing wording",
        ["MARKET_DATA_NOT_READY"],
    )
    # A transient freshness reason can change while the state remains
    # waiting; the live state changes but the journal is not spammed.
    runtime._set_automatic_paper_state(
        "WAITING_FOR_MARKET_READINESS",
        "transient book freshness change",
        ["ORDER_BOOK_NOT_FRESH"],
    )
    assert runtime._paper_auto_start_state["reasons"] == ["ORDER_BOOK_NOT_FRESH"]
    assert runtime._paper_auto_start_state["transient_reason_changes_suppressed"] == 1

    runtime._set_automatic_paper_state(
        "BLOCKED_CONFIGURATION",
        "blocked by verified fee schedule",
        ["VERIFIED_FEE_SCHEDULE_MISSING"],
    )

    assert len(recorded) == 2
    assert recorded[0][1] == "PAPER_AUTO_START_STATE_CHANGED"
    assert recorded[0][2]["status"] == "WAITING_FOR_MARKET_READINESS"
    assert recorded[1][0] == "WARNING"
    assert recorded[1][2]["reasons"] == ["VERIFIED_FEE_SCHEDULE_MISSING"]


def test_system_metrics_include_compact_paper_readiness_and_automation_state():
    runtime = FuturesRuntime()
    captured = []
    runtime._paper_readiness = lambda: {
        "status": "BLOCKED",
        "enabled": True,
        "ready_contract_count": 0,
        "contract_count": 2,
        "reasons": ["VERIFIED_FEE_SCHEDULE_MISSING"],
        "market_data_ready": False,
        "market_data_reasons": ["TRADES_NOT_FRESH"],
        "contracts": [
            {
                "symbol": "SIH7@RTSX",
                "ready": False,
                "selected_for_paper": True,
                "reasons": ["VERIFIED_FEE_SCHEDULE_MISSING"],
            },
            {
                "symbol": "CRH7@RTSX",
                "ready": False,
                "selected_for_paper": True,
                "reasons": ["TRADES_NOT_FRESH"],
            },
        ],
    }
    runtime._paper_auto_start_state.update({
        "enabled": True,
        "status": "WAITING_FOR_MARKET_READINESS",
        "reasons": ["MARKET_DATA_NOT_READY"],
        "updated_at": "2026-12-21T19:00:00Z",
    })
    runtime._automatic_data_state.update({
        "status": "COLLECTING_MARKET_DATA",
        "last_error": None,
        "last_catalog_refresh_at": "2026-12-21T18:00:00Z",
    })
    runtime.research_journal.status = lambda: {
        "running": True, "queue_depth": 0, "counts": {},
    }
    runtime.research_journal.record_system_metrics = (
        lambda component, payload: captured.append((component, dict(payload))) or True
    )
    runtime.resource_monitor.snapshot = lambda: {}

    runtime._record_system_metrics()

    assert len(captured) == 1
    component, payload = captured[0]
    assert component == "FUTURES_RUNTIME"
    assert payload["paper_readiness"]["status"] == "BLOCKED"
    assert payload["paper_readiness"]["ready_contract_count"] == 0
    assert payload["paper_readiness"]["total_contract_count"] == 2
    assert payload["paper_readiness"]["market_data_reasons"] == ["TRADES_NOT_FRESH"]
    assert {
        item["symbol"] for item in payload["paper_readiness"]["selected_contracts"]
    } == {"SIH7@RTSX", "CRH7@RTSX"}
    assert payload["paper_auto_start"]["status"] == "WAITING_FOR_MARKET_READINESS"
    assert payload["automatic_data"]["status"] == "COLLECTING_MARKET_DATA"
    assert payload["paper"]["execution_routed"] is False


def test_feed_without_research_engine_is_reported_as_disabled_research():
    import time

    runtime = FuturesRuntime()
    assert runtime.research is None
    assert runtime._on_market_event(_valid_book_event(time.monotonic())) is True

    research_status = runtime.status()["research"]
    pipeline = research_status["pipeline"]
    assert research_status["enabled"] is False
    assert pipeline["state"] == "DISABLED"
    assert pipeline["initialized"] is False
    assert pipeline["initialization_reason"] == "RESEARCH_UNIT_PROFILES_UNAVAILABLE"
    assert pipeline["counters"]["events_without_engine"] == 1
    assert pipeline["counters"]["ingest_attempted"] == 0


def test_refresh_builds_provisional_research_profile_for_explicit_symbol_only():
    import asyncio
    import time

    symbol = "RIH7@RTSX"

    class ProvisionalBroker(FakeBroker):
        async def get_futures_contract_specs(self):
            return [
                FuturesContractSpec(
                    symbol=symbol, exchange="RTSX", currency="RUB",
                    price_tick=Decimal("10"), tick_value=None,
                    is_tradable=True, exchange_lot_size=None,
                ),
            ]

    runtime = FuturesRuntime(
        finam_token="test-token",
        broker_factory=ProvisionalBroker,
        paper_config={
            "enabled": True,
            "starting_equity": "50000",
            "risk_per_trade_pct": "0.0025",
            "max_daily_loss_pct": "0.01",
            "max_margin_utilization_pct": "0.2",
            "max_consecutive_losses": 3,
            "max_open_positions": 1,
            "broker_commission": {
                "mode": "TURNOVER_RATE",
                "rate": "0.0001",
                "currency": "RUB",
                "source": "FINAM_TARIFF_STRATEG_USER_PROVIDED",
                "verified": True,
            },
            "execution_profiles": {},
            "exit_profiles": {},
            "fees": {},
        },
        market_data_config={
            "allow_provisional_market_data_units_for_research": True,
            "research_symbols": [symbol],
        },
    )

    async def refresh():
        await runtime.connect_finam()
        return await runtime.refresh_contracts()

    result = asyncio.run(refresh())

    assert result["finam_unit_profiles"]["research_initialized"] is True
    assert result["finam_unit_profiles"]["provisional_research_only_profile_count"] == 1
    assert runtime.research is not None
    assert runtime.subscription_symbols() == (symbol,)
    profile = runtime.units["RIH7"]
    assert profile["quantity_unit"] == "RAW_FEED_UNITS"
    assert profile["trade_quantity_unit"] == "RAW_FEED_UNITS"
    assert profile["unit_mapping_status"] == "PROVISIONAL"
    assert runtime.status()["research"]["pipeline"]["provisional_research_only_symbols"] == [symbol]

    runtime.research_journal.record_strategy_decision = lambda _observation: True
    assert runtime._on_market_event(_valid_book_event(time.monotonic())) is True
    counters = runtime.status()["research"]["pipeline"]["counters"]
    assert counters["ingest_attempted"] == 1
    assert counters["observations_emitted"] == 1
    assert counters["decision_records_accepted"] == 1
    assert counters["observation_reason_counts"]["WAITING_FOR_CLOSED_BARS"] == 1

    readiness = runtime._paper_readiness()
    contract = next(item for item in readiness["contracts"] if item["symbol"] == symbol)
    assert contract["book_units_verified"] is False
    assert contract["trade_units_verified"] is False
    assert "FINAM_BOOK_QUANTITY_UNITS_UNVERIFIED" in contract["reasons"]
    assert "FINAM_TRADE_QUANTITY_UNVERIFIED" in contract["reasons"]
    with pytest.raises(RuntimeError, match="FUTURES_PAPER_READINESS_BLOCKED"):
        runtime.start_paper()


def test_provisional_research_profile_is_not_created_when_explicit_flag_is_off():
    import asyncio

    symbol = "RIH7@RTSX"

    class ProvisionalBroker(FakeBroker):
        async def get_futures_contract_specs(self):
            return [
                FuturesContractSpec(
                    symbol=symbol, exchange="RTSX", currency="RUB",
                    price_tick=Decimal("10"), tick_value=None,
                    is_tradable=True, exchange_lot_size=None,
                ),
            ]

    runtime = FuturesRuntime(
        finam_token="test-token",
        broker_factory=ProvisionalBroker,
        paper_config={"enabled": False, "execution_profiles": {}, "exit_profiles": {}},
        market_data_config={
            "allow_provisional_market_data_units_for_research": False,
            "research_symbols": [symbol],
        },
    )

    async def refresh():
        await runtime.connect_finam()
        return await runtime.refresh_contracts()

    asyncio.run(refresh())
    assert runtime.research is None
    assert runtime.units == {}
    assert runtime.status()["research"]["pipeline"]["initialization_reason"] == (
        "RESEARCH_UNIT_PROFILES_UNAVAILABLE"
    )
