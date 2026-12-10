from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from futures.contracts import FuturesContractSpec
from futures.order_flow import BookLevel, OrderBookState
from futures.paper_pipeline import (
    FuturesPaperCandidate,
    FuturesPaperPipeline,
)
from futures.portfolio_state import FuturesPaperStateStore
from futures.scenarios import FuturesScenario


def make_contract():
    return FuturesContractSpec(
        symbol="Si-3.27@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("10"),
        tick_value_source="OFFICIAL_TEST", quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("12000"), initial_margin_short=Decimal("12500"),
        is_perpetual=True, is_tradable=True, metadata_source="TEST",
    )


def make_book(received=100.0, ask_size=5):
    return OrderBookState(
        symbol="SI-3.27@RTSX",
        bids=(BookLevel(Decimal("100"), Decimal("5")),),
        asks=(BookLevel(Decimal("101"), Decimal(str(ask_size))),),
        event_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        received_monotonic=received,
        quantity_unit="CONTRACTS",
        is_snapshot=True,
        source="TEST",
    )


def make_candidate():
    contract = make_contract()
    scenario = FuturesScenario(
        symbol=contract.symbol, setup="TREND_CONTINUATION", direction="BUY",
        status="SHADOW_READY", reason="TEST",
        evidence=("SPREAD_ACCEPTABLE", "QUEUE_IMBALANCE_SUPPORTS_DIRECTION"),
        blockers=(), order_flow_source="TEST", structure_source="TEST",
    )
    return FuturesPaperCandidate(
        candidate_id="candidate-001",
        signal_time=datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc),
        contract=contract, scenario=scenario, quantity=2,
        stop_distance_ticks=2,
        fee_round_trip_per_contract=Decimal("4"),
        slippage_ticks_per_side=Decimal("1"),
        execution_fee_per_contract=Decimal("2"),
    )


def run(pipeline, candidate, book):
    return pipeline.process_candidate(
        candidate=candidate,
        books={candidate.contract.symbol: book},
        contracts={candidate.contract.symbol: candidate.contract},
        exit_fee_per_contract={"SI-3.27@RTSX": "2"},
        starting_equity=Decimal("100000"),
        session_start=datetime(2026, 12, 8, 0, tzinfo=timezone.utc),
        session_end=datetime(2026, 12, 9, 0, tzinfo=timezone.utc),
        today=date(2026, 12, 8),
        session_open=True,
        now_monotonic=100.5,
    )


def test_pipeline_simulates_and_commits_eligible_candidate(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()

    result = run(pipeline, candidate, make_book())

    assert result.status == "PAPER_FILLED"
    assert result.decision.eligible
    assert result.report.filled_quantity == 2
    assert result.commit.order.status == "FILLED"
    assert store.get_position(candidate.contract.symbol).quantity == 2


def test_pipeline_blocks_inconsistent_round_trip_fee_before_creating_order(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()
    candidate = FuturesPaperCandidate(candidate_id=candidate.candidate_id, signal_time=candidate.signal_time, contract=candidate.contract, scenario=candidate.scenario, quantity=candidate.quantity, stop_distance_ticks=candidate.stop_distance_ticks, fee_round_trip_per_contract=Decimal("5"), slippage_ticks_per_side=candidate.slippage_ticks_per_side, execution_fee_per_contract=candidate.execution_fee_per_contract)
    result = run(pipeline, candidate, make_book())
    assert result.status == "BLOCKED"
    assert result.reasons == ("ROUND_TRIP_FEE_SCHEDULE_MISSING_OR_INCONSISTENT",)
    assert store.list_orders() == ()


def test_pipeline_rejects_stale_book_before_gate_or_ledger_mutation(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()

    result = run(pipeline, candidate, make_book(received=90.0))

    assert result.status == "BLOCKED"
    assert result.reasons == ("CANDIDATE_BOOK_INVALID_OR_STALE",)
    assert store.list_orders() == ()
    assert store.list_positions() == ()


def test_pipeline_does_not_replay_candidate_lifecycle_with_new_book(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()

    first = run(pipeline, candidate, make_book())
    second = run(pipeline, candidate, make_book(ask_size=10))

    assert first.status == "PAPER_FILLED"
    assert second.status == "ALREADY_PROCESSED"
    assert store.get_position(candidate.contract.symbol).quantity == 2


def test_pipeline_rejects_candidate_book_from_another_mic(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()
    wrong_book = OrderBookState(
        symbol="SI-3.27@OTHER",
        bids=(BookLevel(Decimal("100"), Decimal("5")),),
        asks=(BookLevel(Decimal("101"), Decimal("5")),),
        event_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        received_monotonic=100.0,
        quantity_unit="CONTRACTS", is_snapshot=True, source="TEST",
    )
    result = run(pipeline, candidate, wrong_book)
    assert result.status == "BLOCKED"
    assert result.reasons == ("CANDIDATE_BOOK_SYMBOL_OR_UNIT_INVALID",)
    assert store.list_orders() == ()


def test_pipeline_rejects_scenario_from_another_mic(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()
    candidate = FuturesPaperCandidate(
        candidate_id=candidate.candidate_id,
        signal_time=candidate.signal_time,
        contract=candidate.contract,
        scenario=FuturesScenario(
            symbol="SI-3.27@OTHER", setup="TREND_CONTINUATION", direction="BUY",
            status="SHADOW_READY", reason="TEST", evidence=("FLOW",),
            blockers=(), order_flow_source="TEST", structure_source="TEST",
        ),
        quantity=candidate.quantity,
        stop_distance_ticks=candidate.stop_distance_ticks,
        fee_round_trip_per_contract=candidate.fee_round_trip_per_contract,
        slippage_ticks_per_side=candidate.slippage_ticks_per_side,
        execution_fee_per_contract=candidate.execution_fee_per_contract,
    )
    try:
        run(pipeline, candidate, make_book())
    except ValueError as exc:
        assert "symbols differ" in str(exc)
    else:
        raise AssertionError("different MIC scenario must be rejected")
    assert store.list_orders() == ()


def test_pipeline_blocks_non_shadow_scenario_without_order(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()
    candidate = FuturesPaperCandidate(
        candidate_id=candidate.candidate_id,
        signal_time=candidate.signal_time,
        contract=candidate.contract,
        scenario=FuturesScenario(
            symbol=candidate.contract.symbol, setup=None, direction=None,
            status="OBSERVE", reason="NO_SETUP", evidence=(),
            blockers=("NO_CONFIRMED_SETUP",),
            order_flow_source="TEST", structure_source="TEST",
        ),
        quantity=candidate.quantity,
        stop_distance_ticks=candidate.stop_distance_ticks,
        fee_round_trip_per_contract=candidate.fee_round_trip_per_contract,
        slippage_ticks_per_side=candidate.slippage_ticks_per_side,
        execution_fee_per_contract=candidate.execution_fee_per_contract,
    )

    result = run(pipeline, candidate, make_book())

    assert result.status == "BLOCKED"
    assert store.list_orders() == ()
