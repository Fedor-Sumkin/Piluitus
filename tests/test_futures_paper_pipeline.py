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


def test_pipeline_blocks_non_finite_and_future_book_receive_clocks_before_ledger_mutation(tmp_path):
    for index, received in enumerate((0.0, float("nan"), float("inf"), float("-inf"), 100.6)):
        store = FuturesPaperStateStore(tmp_path / f"paper-invalid-clock-{index}.sqlite")
        pipeline = FuturesPaperPipeline(store=store)
        candidate = make_candidate()

        result = run(pipeline, candidate, make_book(received=received))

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


def test_pipeline_recovers_interrupted_report_without_resimulating_new_book(tmp_path, monkeypatch):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()
    original_book = OrderBookState(
        symbol="SI-3.27@RTSX",
        bids=(BookLevel(Decimal("100"), Decimal("5")),),
        asks=(
            BookLevel(Decimal("101"), Decimal("1")),
            BookLevel(Decimal("102"), Decimal("1")),
        ),
        event_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        received_monotonic=100.0,
        quantity_unit="CONTRACTS", is_snapshot=True, source="TEST",
    )
    original_apply = store.apply_fill
    calls = 0

    def crash_before_second_fill(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated process crash")
        return original_apply(**kwargs)

    monkeypatch.setattr(store, "apply_fill", crash_before_second_fill)
    try:
        run(pipeline, candidate, original_book)
    except RuntimeError as exc:
        assert "simulated process crash" in str(exc)
    else:
        raise AssertionError("the simulated crash must interrupt the first commit")

    order_id = store.list_orders()[0].order_id
    assert store.get_order(order_id).status == "PARTIAL"
    assert store.get_position(candidate.contract.symbol).quantity == 1
    assert store.get_execution_report(order_id) is not None

    restarted_store = FuturesPaperStateStore(path)
    restarted_pipeline = FuturesPaperPipeline(store=restarted_store)
    # This book is stale and has a different ask. Recovery must use the stored
    # simulator report and must not validate or execute against this new book.
    changed_book = make_book(received=1.0, ask_size=10)
    recovered = run(restarted_pipeline, candidate, changed_book)
    assert recovered.status == "PAPER_FILLED"
    assert recovered.reasons == ("PAPER_EXECUTION_RECOVERED",)
    assert recovered.report.fills[0].price == Decimal("102")
    assert recovered.report.fills[1].price == Decimal("103")
    assert recovered.report.slippage_ticks == Decimal("1")
    assert restarted_store.get_position(candidate.contract.symbol).quantity == 2
    assert restarted_store.get_position(candidate.contract.symbol).average_entry_price == Decimal("102.5")
    assert restarted_store.audit_ledger().consistent

    repeated = run(restarted_pipeline, candidate, changed_book)
    assert repeated.status == "ALREADY_PROCESSED"
    assert restarted_store.get_position(candidate.contract.symbol).quantity == 2


def test_pipeline_recovers_older_pending_order_before_new_candidate(tmp_path, monkeypatch):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    pipeline = FuturesPaperPipeline(store=store)
    first_candidate = make_candidate()
    split_book = OrderBookState(
        symbol="SI-3.27@RTSX",
        bids=(BookLevel(Decimal("100"), Decimal("5")),),
        asks=(
            BookLevel(Decimal("101"), Decimal("1")),
            BookLevel(Decimal("102"), Decimal("1")),
        ),
        event_time=datetime(2026, 12, 8, 10, tzinfo=timezone.utc),
        received_monotonic=100.0,
        quantity_unit="CONTRACTS", is_snapshot=True, source="TEST",
    )
    original_apply = store.apply_fill
    calls = 0

    def crash_before_second_fill(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated crash")
        return original_apply(**kwargs)

    monkeypatch.setattr(store, "apply_fill", crash_before_second_fill)
    try:
        run(pipeline, first_candidate, split_book)
    except RuntimeError as exc:
        assert "simulated crash" in str(exc)
    else:
        raise AssertionError("first execution must be interrupted")
    pending_id = store.list_orders()[0].order_id
    assert store.get_order(pending_id).status == "PARTIAL"

    restarted_store = FuturesPaperStateStore(path)
    restarted = FuturesPaperPipeline(store=restarted_store)
    later = FuturesPaperCandidate(
        candidate_id="candidate-002",
        signal_time=first_candidate.signal_time + timedelta(minutes=1),
        contract=first_candidate.contract,
        scenario=first_candidate.scenario,
        quantity=first_candidate.quantity,
        stop_distance_ticks=first_candidate.stop_distance_ticks,
        fee_round_trip_per_contract=first_candidate.fee_round_trip_per_contract,
        slippage_ticks_per_side=first_candidate.slippage_ticks_per_side,
        execution_fee_per_contract=first_candidate.execution_fee_per_contract,
    )
    result = run(restarted, later, make_book())

    assert result.status == "PAPER_RECOVERY_COMPLETED"
    assert result.reasons == ("PAPER_PENDING_ORDER_RECOVERED",)
    assert result.order_id == pending_id
    assert result.commit.order.status == "FILLED"
    assert len(restarted_store.list_orders()) == 1
    assert restarted_store.get_position(later.contract.symbol).quantity == 2

    # The next candidate is evaluated against the recovered portfolio and
    # correctly blocked by the portfolio-wide margin limit.
    fresh = run(restarted, later, make_book())
    assert fresh.status == "BLOCKED"
    assert "PROJECTED_PORTFOLIO_MARGIN_LIMIT_EXCEEDED" in fresh.reasons
    assert len(restarted_store.list_orders()) == 1


def test_pipeline_blocks_new_candidate_when_pending_order_has_no_report(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(
        order_id="legacy-pending-order",
        symbol="SI-3.27@RTSX",
        side="BUY", quantity=2,
    )
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()
    result = run(pipeline, candidate, make_book())
    assert result.status == "RECOVERY_BLOCKED"
    assert result.order_id == "legacy-pending-order"
    assert result.reasons == ("PAPER_ORDER_RECOVERY_FAILED:FuturesPaperServiceError",)
    assert len(store.list_orders()) == 1
    assert store.list_orders()[0].status == "NEW"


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



def test_pipeline_rejects_boolean_monotonic_inputs_before_any_ledger_mutation(tmp_path):
    import pytest
    from futures.paper_pipeline import FuturesPaperPipelineError
    for field in ("now_monotonic", "max_book_age_sec"):
        store = FuturesPaperStateStore(tmp_path / f"bool-{field}.sqlite")
        pipeline = FuturesPaperPipeline(store=store)
        candidate = make_candidate()
        kwargs = dict(candidate=candidate, books={candidate.contract.symbol: make_book()}, contracts={candidate.contract.symbol: candidate.contract}, exit_fee_per_contract={"SI-3.27@RTSX": "2"}, starting_equity="100000", session_start=datetime(2026, 12, 8, 0, tzinfo=timezone.utc), session_end=datetime(2026, 12, 9, 0, tzinfo=timezone.utc), today=date(2026, 12, 8), session_open=True, now_monotonic=100.5)
        kwargs[field] = True
        with pytest.raises(FuturesPaperPipelineError, match="monotonic time"):
            pipeline.process_candidate(**kwargs)
        assert store.list_orders() == ()
        assert store.list_positions() == ()


def test_pipeline_rejects_boolean_book_receive_clock(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()
    result = run(pipeline, candidate, make_book(received=True))
    assert result.status == "BLOCKED"
    assert result.reasons == ("CANDIDATE_BOOK_INVALID_OR_STALE",)
    assert store.list_orders() == ()


def test_pipeline_rejects_malformed_candidate_fields_before_access(tmp_path):
    import pytest
    from dataclasses import replace
    from futures.paper_pipeline import FuturesPaperPipelineError
    pipeline = FuturesPaperPipeline(store=FuturesPaperStateStore(tmp_path / "paper.sqlite"))
    candidate = make_candidate()
    for malformed in (replace(candidate, signal_time="2026-12-08T10:00:00+00:00"), replace(candidate, contract=None), replace(candidate, scenario=None), replace(candidate, candidate_id=None)):
        with pytest.raises(FuturesPaperPipelineError):
            pipeline.process_candidate(
                candidate=malformed,
                books={candidate.contract.symbol: make_book()},
                contracts={candidate.contract.symbol: candidate.contract},
                exit_fee_per_contract={"SI-3.27@RTSX": "2"},
                starting_equity="100000",
                session_start=datetime(2026, 12, 8, 0, tzinfo=timezone.utc),
                session_end=datetime(2026, 12, 9, 0, tzinfo=timezone.utc),
                today=date(2026, 12, 8),
                session_open=True,
                now_monotonic=100.5,
            )



def test_strateg_turnover_commission_is_preserved_through_entry_mark_and_exit(tmp_path):
    from dataclasses import replace

    from futures.paper_execution import simulate_futures_market_order

    contract = replace(
        make_contract(),
        price_cost=Decimal("10"),
        price_cost_source="OFFICIAL_TEST",
    )
    candidate = replace(
        make_candidate(),
        contract=contract,
        fee_round_trip_per_contract=Decimal("4.21"),
        broker_commission_rate=Decimal("0.0001"),
    )
    store = FuturesPaperStateStore(tmp_path / "paper-strateg.sqlite")
    pipeline = FuturesPaperPipeline(store=store)

    entry = run(pipeline, candidate, make_book())

    assert entry.status == "PAPER_FILLED"
    # Two contracts filled at 102 after one tick of adverse slippage:
    # exchange fee 2.00 + 0.01% * (102 * RUB 10 price cost) per contract.
    assert [fill.fee for fill in entry.report.fills] == [Decimal("4.204")]
    assert store.portfolio_totals()["fees_total"] == Decimal("4.204")

    from futures.portfolio_risk import mark_to_market_portfolio

    mark = mark_to_market_portfolio(
        store=store,
        contracts={contract.symbol: contract},
        books={contract.symbol: make_book(received=100.5)},
        exit_fee_per_contract={contract.symbol: Decimal("2")},
        starting_equity=Decimal("100000"),
        broker_commission_rate=Decimal("0.0001"),
        now_monotonic=100.6,
    )
    assert mark.positions[0].mark_price == Decimal("100")
    assert mark.positions[0].estimated_exit_fee == Decimal("4.2")
    assert mark.positions[0].gross_unrealized_pnl == Decimal("-40")
    assert mark.positions[0].net_unrealized_pnl == Decimal("-48.404")
    assert mark.equity == Decimal("99951.596")

    close_order_id = "strateg-close-order"
    store.record_order(
        order_id=close_order_id,
        symbol=contract.symbol,
        side="SELL",
        quantity=2,
    )
    close_report = simulate_futures_market_order(
        spec=contract,
        book=make_book(received=100.5),
        side="SELL",
        quantity=2,
        fee_per_contract=Decimal("2"),
        broker_commission_rate=Decimal("0.0001"),
        slippage_ticks=Decimal("1"),
        now_monotonic=100.6,
    )
    assert close_report.status == "FILLED"
    assert close_report.fills[0].price == Decimal("99")
    assert close_report.total_fee == Decimal("4.198")
    pipeline.execution.commit_report(
        spec=contract,
        order_id=close_order_id,
        report=close_report,
    )

    totals = store.portfolio_totals()
    completed = store.completed_trade_totals()
    assert store.list_positions() == ()
    assert totals["fees_total"] == Decimal("8.402")
    assert totals["realized_pnl"] == Decimal("-68.402")
    assert completed == {
        "count": 1,
        "realized_pnl": Decimal("-68.402"),
    }
    assert store.audit_ledger().consistent


def test_pipeline_uses_one_snapshot_for_mark_to_market_and_session_risk(tmp_path, monkeypatch):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    pipeline = FuturesPaperPipeline(store=store)
    candidate = make_candidate()
    original_read = store.read_portfolio_snapshot
    calls = []

    def tracked_read(**kwargs):
        calls.append(kwargs)
        return original_read(**kwargs)

    monkeypatch.setattr(store, "read_portfolio_snapshot", tracked_read)
    result = run(pipeline, candidate, make_book())

    assert result.status == "PAPER_FILLED"
    assert len(calls) == 1
    assert calls[0]["session_start"] == datetime(2026, 12, 8, 0, tzinfo=timezone.utc)
    assert calls[0]["session_end"] == datetime(2026, 12, 9, 0, tzinfo=timezone.utc)
