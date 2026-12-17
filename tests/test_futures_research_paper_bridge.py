from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from futures.contracts import FuturesContractSpec
from futures.order_flow import BookLevel, OrderBookState
from futures.paper_pipeline import FuturesPaperPipeline
from futures.portfolio_state import FuturesPaperStateStore
from futures.research import FuturesResearchObservation
from futures.research_paper_bridge import FuturesResearchPaperBridge
from futures.scenarios import FuturesScenario


def _contract():
    return FuturesContractSpec(
        symbol="Si-3.27@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("10"),
        tick_value_source="OFFICIAL_TEST", quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("12000"), initial_margin_short=Decimal("12500"),
        is_perpetual=True, is_tradable=True, metadata_source="TEST",
    )


def _book():
    return OrderBookState(
        symbol="SI-3.27@RTSX",
        bids=(BookLevel(Decimal("100"), Decimal("5")),),
        asks=(BookLevel(Decimal("101"), Decimal("5")),),
        event_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        received_monotonic=100.0,
        quantity_unit="CONTRACTS",
        is_snapshot=True,
        source="TEST",
    )


def _observation(status="SHADOW_READY"):
    scenario = FuturesScenario(
        symbol="SI-3.27@RTSX", setup="TREND_CONTINUATION",
        direction="BUY", status=status, reason="TEST",
        evidence=("SPREAD_ACCEPTABLE",), blockers=(),
        order_flow_source="TEST", structure_source="TEST",
    )
    return FuturesResearchObservation(
        symbol="SI-3.27@RTSX", status=status, reason="TEST",
        closed_bar_count=10, structure=SimpleNamespace(context=object()),
        order_flow=SimpleNamespace(
            valid=True, quantity_unit="CONTRACTS", trade_quantity_unit="CONTRACTS"
        ),
        scenario=scenario,
    )


def _run(bridge, observation, *, include_exit_fee=True):
    contract = _contract()
    return bridge.process_observation(
        observation,
        signal_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        contract=contract,
        quantity=2,
        stop_distance_ticks=2,
        fee_round_trip_per_contract=Decimal("4"),
        slippage_ticks_per_side=Decimal("1"),
        execution_fee_per_contract=Decimal("2"),
        books={contract.symbol: _book()},
        contracts={contract.symbol: contract},
        exit_fee_per_contract=(
            {contract.symbol: Decimal("2")} if include_exit_fee else {}
        ),
        starting_equity=Decimal("100000"),
        session_start=datetime(2026, 12, 8, 0, tzinfo=timezone.utc),
        session_end=datetime(2026, 12, 9, 0, tzinfo=timezone.utc),
        today=date(2026, 12, 8),
        session_open=True,
        now_monotonic=100.5,
    )


def test_non_ready_research_observation_stays_shadow_only(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    bridge = FuturesResearchPaperBridge(FuturesPaperPipeline(store=store))

    result = _run(bridge, _observation(status="BLOCKED"))

    assert result.status == "SHADOW_ONLY"
    assert "SCENARIO_NOT_SHADOW_READY" in result.reasons
    assert store.list_orders() == ()
    assert store.list_positions() == ()


def test_ready_observation_runs_through_paper_pipeline(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    bridge = FuturesResearchPaperBridge(FuturesPaperPipeline(store=store))

    result = _run(bridge, _observation())

    assert result.status == "PAPER_FILLED"
    assert result.decision.eligible
    assert result.report.filled_quantity == 2
    assert store.get_position("SI-3.27@RTSX").quantity == 2


def test_ready_observation_without_exit_fee_schedule_is_blocked(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    bridge = FuturesResearchPaperBridge(FuturesPaperPipeline(store=store))

    result = _run(bridge, _observation(), include_exit_fee=False)

    assert result.status == "BLOCKED"
    assert result.reasons == ("ROUND_TRIP_FEE_SCHEDULE_MISSING_OR_INCONSISTENT",)
    assert store.list_orders() == ()
    assert store.list_positions() == ()


def test_repeated_observation_uses_same_candidate_lifecycle(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    bridge = FuturesResearchPaperBridge(FuturesPaperPipeline(store=store))
    observation = _observation()

    first = _run(bridge, observation)
    second = _run(bridge, observation)

    assert first.status == "PAPER_FILLED"
    assert second.status == "ALREADY_PROCESSED"
    assert store.get_position("SI-3.27@RTSX").quantity == 2


def test_ready_observation_with_different_mic_is_rejected(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    bridge = FuturesResearchPaperBridge(FuturesPaperPipeline(store=store))
    observation = _observation()
    observation = FuturesResearchObservation(
        symbol="SI-3.27@OTHER", status=observation.status, reason=observation.reason,
        closed_bar_count=observation.closed_bar_count, structure=observation.structure,
        order_flow=observation.order_flow, scenario=observation.scenario,
    )
    try:
        _run(bridge, observation)
    except ValueError as exc:
        assert "symbols must match" in str(exc)
    else:
        raise AssertionError("different MIC must be rejected")
    assert store.list_orders() == ()
    assert store.list_positions() == ()


def test_naive_signal_time_is_rejected(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    bridge = FuturesResearchPaperBridge(FuturesPaperPipeline(store=store))
    contract = _contract()

    try:
        bridge.process_observation(
            _observation(),
            signal_time=datetime(2026, 12, 8, 10),
            contract=contract,
            quantity=1,
            stop_distance_ticks=1,
            fee_round_trip_per_contract=1,
            slippage_ticks_per_side=1,
            execution_fee_per_contract=1,
            books={contract.symbol: _book()},
            contracts={contract.symbol: contract},
            exit_fee_per_contract={},
            starting_equity=100000,
            session_start=datetime(2026, 12, 8, 0, tzinfo=timezone.utc),
            session_end=datetime(2026, 12, 9, 0, tzinfo=timezone.utc),
            today=date(2026, 12, 8),
            session_open=True,
            now_monotonic=100.5,
        )
    except ValueError as exc:
        assert "timezone-aware" in str(exc)
    else:
        raise AssertionError("naive signal_time must be rejected")



@pytest.mark.smoke
def test_raw_feed_unit_observation_remains_shadow_only(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    bridge = FuturesResearchPaperBridge(FuturesPaperPipeline(store=store))
    observation = _observation()
    observation = FuturesResearchObservation(
        symbol=observation.symbol,
        status=observation.status,
        reason=observation.reason,
        closed_bar_count=observation.closed_bar_count,
        structure=observation.structure,
        order_flow=SimpleNamespace(
            valid=True, quantity_unit="RAW_FEED_UNITS",
            trade_quantity_unit="RAW_FEED_UNITS",
        ),
        scenario=observation.scenario,
    )

    result = _run(bridge, observation)

    assert result.status == "SHADOW_ONLY"
    assert "PAPER_ORDER_FLOW_UNITS_UNVERIFIED" in result.reasons
    assert store.list_orders() == ()
    assert store.list_positions() == ()
