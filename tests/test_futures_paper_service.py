from datetime import datetime, timezone
from dataclasses import replace
import json
import sqlite3
from decimal import Decimal

import pytest

from futures.contracts import FuturesContractSpec
from futures.order_flow import BookLevel, OrderBookState
from futures.paper_execution import FuturesPaperExecutionReport, FuturesPaperFill
from futures.paper_service import FuturesPaperExecutionService, FuturesPaperServiceError
from futures.portfolio_state import FuturesPaperStateError, FuturesPaperStateStore


def make_spec():
    return FuturesContractSpec(
        symbol="SI-3.27@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("10"),
        tick_value_source="OFFICIAL_TEST", quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("12000"), initial_margin_short=Decimal("12500"),
        is_tradable=True, metadata_source="TEST",
    )


def make_report(status="FILLED"):
    fills = (
        FuturesPaperFill(1, Decimal("100"), Decimal("2"), "BOOK_DEPTH", exchange_fee=Decimal("2"), broker_commission=Decimal("0")),
        FuturesPaperFill(1, Decimal("101"), Decimal("2"), "BOOK_DEPTH", exchange_fee=Decimal("2"), broker_commission=Decimal("0")),
    ) if status != "UNFILLED" else ()
    filled = sum(x.quantity for x in fills)
    requested = 2 if status == "FILLED" else 3 if status == "PARTIAL" else 1
    remaining = requested - filled
    if status == "PARTIAL":
        requested = 3
        remaining = 1
    return FuturesPaperExecutionReport(
        symbol="SI-3.27@RTSX", side="BUY", requested_quantity=requested,
        filled_quantity=filled, remaining_quantity=remaining, status=status,
        average_price=Decimal("100.5") if fills else None,
        total_fee=sum((x.fee for x in fills), Decimal(0)), fills=fills,
        latency_ms=Decimal("20"), adverse_selection_ticks=Decimal("0"),
        reason="TEST",
    )


@pytest.mark.parametrize("order_id", [None, "", "   ", 123, True])
def test_commit_rejects_invalid_order_id_before_persistence(tmp_path, order_id):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperServiceError, match="order_id"):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id=order_id, report=make_report(),
        )
    assert store.list_orders() == ()
    assert store.list_positions() == ()
    assert store.audit_ledger().consistent


@pytest.mark.parametrize("report", [None, object()])
def test_commit_rejects_invalid_report_object_before_persistence(tmp_path, report):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperServiceError, match="execution report"):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id="invalid-report-object", report=report,
        )
    assert store.list_orders() == ()
    assert store.get_execution_report("invalid-report-object") is None
    assert store.audit_ledger().consistent


def test_commit_rejects_invalid_contract_spec_before_persistence(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperServiceError, match="contract specification"):
        FuturesPaperExecutionService(store).commit_report(
            spec=object(), order_id="invalid-spec", report=make_report(),
        )
    assert store.list_orders() == ()
    assert store.audit_ledger().consistent


@pytest.mark.parametrize("order_id", [None, "", "   ", 123, True])
def test_recovery_rejects_invalid_order_id_before_database_lookup(tmp_path, monkeypatch, order_id):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")

    def unexpected_lookup(_order_id):
        raise AssertionError("database lookup must not run for invalid order_id")

    monkeypatch.setattr(store, "get_execution_report", unexpected_lookup)
    with pytest.raises(FuturesPaperServiceError, match="order_id"):
        FuturesPaperExecutionService(store).recover_report(
            spec=make_spec(), order_id=order_id,
        )


def test_recovery_rejects_invalid_contract_spec_before_database_lookup(tmp_path, monkeypatch):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")

    def unexpected_lookup(_order_id):
        raise AssertionError("database lookup must not run for invalid contract spec")

    monkeypatch.setattr(store, "get_execution_report", unexpected_lookup)
    with pytest.raises(FuturesPaperServiceError, match="contract specification"):
        FuturesPaperExecutionService(store).recover_report(
            spec=object(), order_id="valid-order",
        )


def test_execution_report_rows_are_append_only(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    FuturesPaperExecutionService(store).commit_report(
        spec=make_spec(), order_id="immutable-report-row", report=make_report(),
    )
    with sqlite3.connect(store.database_path) as db:
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute(
                "UPDATE paper_execution_reports SET report_json='{}' WHERE order_id=?",
                ("immutable-report-row",),
            )
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute(
                "DELETE FROM paper_execution_reports WHERE order_id=?",
                ("immutable-report-row",),
            )
    assert store.audit_ledger().consistent


@pytest.mark.parametrize(
    ("field", "value"),
    [("symbol", "OTHER@RTSX"), ("side", "SELL"), ("requested_quantity", 99)],
)
def test_store_rejects_execution_report_identity_mismatch(tmp_path, field, value):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    payload = json.loads(json.dumps({
        "symbol": make_spec().symbol,
        "side": "BUY",
        "requested_quantity": 2,
    }))
    payload[field] = value
    with pytest.raises(FuturesPaperStateError, match="identity"):
        store.record_order(
            order_id="mismatched-report-identity",
            symbol=make_spec().symbol, side="BUY", quantity=2,
            execution_report_json=json.dumps(payload),
        )
    assert store.get_order("mismatched-report-identity") is None
    assert store.get_execution_report("mismatched-report-identity") is None


def test_simulated_fills_are_committed_and_restart_replay_is_idempotent(tmp_path):
    path = tmp_path / "paper.sqlite"
    service = FuturesPaperExecutionService(FuturesPaperStateStore(path))
    report = make_report()
    first = service.commit_report(spec=make_spec(), order_id="paper-order-1", report=report)
    assert first.order.status == "FILLED"
    assert first.order.filled_quantity == 2
    assert all(not x.duplicate for x in first.fills)

    restarted = FuturesPaperExecutionService(FuturesPaperStateStore(path))
    replay = restarted.commit_report(spec=make_spec(), order_id="paper-order-1", report=report)
    assert replay.replayed
    assert all(x.duplicate for x in replay.fills)
    assert restarted.store.get_position("SI-3.27@RTSX").quantity == 2
    assert restarted.store.portfolio_totals()["fees_total"] == Decimal("4")


def test_partial_commit_recovers_missing_fill_after_restart(tmp_path, monkeypatch):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    service = FuturesPaperExecutionService(store)
    report = make_report()
    original_apply = store.apply_fill
    calls = 0

    def crash_before_second_fill(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated process crash")
        return original_apply(**kwargs)

    monkeypatch.setattr(store, "apply_fill", crash_before_second_fill)
    with pytest.raises(RuntimeError, match="simulated process crash"):
        service.commit_report(spec=make_spec(), order_id="crash-after-first-fill", report=report)

    interrupted = store.get_order("crash-after-first-fill")
    assert interrupted.status == "PARTIAL"
    assert interrupted.filled_quantity == 1
    assert store.get_position("SI-3.27@RTSX").quantity == 1
    assert store.get_execution_report("crash-after-first-fill") is not None
    assert store.audit_ledger().consistent

    restarted_store = FuturesPaperStateStore(path)
    restarted = FuturesPaperExecutionService(restarted_store)
    recovered = restarted.recover_report(
        spec=make_spec(), order_id="crash-after-first-fill",
    )
    assert recovered.order.status == "FILLED"
    assert recovered.order.filled_quantity == 2
    assert recovered.fills[0].duplicate
    assert not recovered.fills[1].duplicate
    assert restarted_store.get_position("SI-3.27@RTSX").quantity == 2
    assert restarted_store.portfolio_totals()["fees_total"] == Decimal("4")
    assert restarted_store.audit_ledger().consistent

    replay = restarted.recover_report(
        spec=make_spec(), order_id="crash-after-first-fill",
    )
    assert replay.replayed
    assert restarted_store.get_position("SI-3.27@RTSX").quantity == 2
    assert restarted_store.portfolio_totals()["fees_total"] == Decimal("4")


def test_report_is_persisted_atomically_before_any_fill(tmp_path, monkeypatch):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    service = FuturesPaperExecutionService(store)

    def crash_before_first_fill(**kwargs):
        raise RuntimeError("simulated process crash before fill")

    monkeypatch.setattr(store, "apply_fill", crash_before_first_fill)
    with pytest.raises(RuntimeError, match="before fill"):
        service.commit_report(
            spec=make_spec(), order_id="crash-before-first-fill",
            report=make_report(),
        )
    interrupted = store.get_order("crash-before-first-fill")
    assert interrupted.status == "NEW"
    assert interrupted.filled_quantity == 0
    assert store.get_execution_report("crash-before-first-fill") is not None

    restarted = FuturesPaperExecutionService(FuturesPaperStateStore(path))
    recovered = restarted.recover_report(
        spec=make_spec(), order_id="crash-before-first-fill",
    )
    assert recovered.order.status == "FILLED"
    assert restarted.store.get_position("SI-3.27@RTSX").quantity == 2
    assert restarted.store.audit_ledger().consistent


def test_partial_exit_commit_recovers_fees_and_realized_pnl_after_restart(tmp_path, monkeypatch):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    service = FuturesPaperExecutionService(store)
    spec = make_spec()

    opening = FuturesPaperExecutionReport(
        symbol=spec.symbol, side="BUY", requested_quantity=3,
        filled_quantity=3, remaining_quantity=0, status="FILLED",
        average_price=Decimal("100"), total_fee=Decimal("3"),
        fills=(FuturesPaperFill(
            3, Decimal("100"), Decimal("3"), "BOOK_DEPTH",
            exchange_fee=Decimal("3"), broker_commission=Decimal("0"),
        ),),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
        reason="TEST_OPEN",
    )
    service.commit_report(spec=spec, order_id="open-three", report=opening)
    assert store.get_position(spec.symbol).quantity == 3

    closing = FuturesPaperExecutionReport(
        symbol=spec.symbol, side="SELL", requested_quantity=2,
        filled_quantity=2, remaining_quantity=0, status="FILLED",
        average_price=Decimal("101.5"), total_fee=Decimal("0.2"),
        fills=(
            FuturesPaperFill(
                1, Decimal("101"), Decimal("0.1"), "BOOK_DEPTH",
                exchange_fee=Decimal("0.1"), broker_commission=Decimal("0"),
            ),
            FuturesPaperFill(
                1, Decimal("102"), Decimal("0.1"), "BOOK_DEPTH",
                exchange_fee=Decimal("0.1"), broker_commission=Decimal("0"),
            ),
        ),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
        reason="TEST_PARTIAL_EXIT",
    )

    original_apply = store.apply_fill
    calls = 0

    def crash_before_second_exit_fill(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated crash during partial exit")
        return original_apply(**kwargs)

    monkeypatch.setattr(store, "apply_fill", crash_before_second_exit_fill)
    with pytest.raises(RuntimeError, match="during partial exit"):
        service.commit_report(
            spec=spec, order_id="close-two", report=closing,
        )

    interrupted = store.get_position(spec.symbol)
    assert interrupted is not None
    assert interrupted.quantity == 2
    assert interrupted.entry_fees_remaining == Decimal("2")
    assert interrupted.realized_pnl == Decimal("8.9")
    assert store.portfolio_totals()["realized_pnl"] == Decimal("8.9")
    assert store.portfolio_totals()["fees_total"] == Decimal("3.1")
    assert store.audit_ledger(require_execution_reports=True, require_fee_breakdown=True).consistent

    restarted = FuturesPaperExecutionService(FuturesPaperStateStore(path))
    recovered = restarted.recover_report(spec=spec, order_id="close-two")

    position = restarted.store.get_position(spec.symbol)
    assert recovered.order.status == "FILLED"
    assert recovered.order.filled_quantity == 2
    assert recovered.fills[0].duplicate
    assert not recovered.fills[1].duplicate
    assert position is not None
    assert position.quantity == 1
    assert position.side == "BUY"
    assert position.average_entry_price == Decimal("100")
    assert position.entry_fees_remaining == Decimal("1")
    assert position.realized_pnl == Decimal("27.8")
    assert restarted.store.portfolio_totals() == {
        "realized_pnl": Decimal("27.8"),
        "fees_total": Decimal("3.2"),
        "margin_reserved": Decimal("12000"),
    }
    assert restarted.store.completed_trade_totals() == {
        "count": 0, "realized_pnl": Decimal("0"),
    }
    assert restarted.store.audit_ledger(
        require_execution_reports=True, require_fee_breakdown=True,
    ).consistent

    replay = restarted.recover_report(spec=spec, order_id="close-two")
    assert replay.replayed
    assert restarted.store.get_position(spec.symbol) == position
    assert restarted.store.portfolio_totals()["realized_pnl"] == Decimal("27.8")
    assert restarted.store.portfolio_totals()["fees_total"] == Decimal("3.2")


def test_reversal_report_recovers_across_zero_with_fee_attribution(tmp_path, monkeypatch):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    service = FuturesPaperExecutionService(store)
    spec = make_spec()

    opening = FuturesPaperExecutionReport(
        symbol=spec.symbol, side="BUY", requested_quantity=2,
        filled_quantity=2, remaining_quantity=0, status="FILLED",
        average_price=Decimal("100"), total_fee=Decimal("2"),
        fills=(FuturesPaperFill(
            2, Decimal("100"), Decimal("2"), "BOOK_DEPTH",
            exchange_fee=Decimal("2"), broker_commission=Decimal("0"),
        ),),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
        reason="TEST_OPEN_LONG",
    )
    service.commit_report(spec=spec, order_id="reversal-open-long", report=opening)

    reversal = FuturesPaperExecutionReport(
        symbol=spec.symbol, side="SELL", requested_quantity=3,
        filled_quantity=3, remaining_quantity=0, status="FILLED",
        average_price=Decimal("110.6666666666666666666666667"),
        total_fee=Decimal("3"),
        fills=(
            FuturesPaperFill(
                1, Decimal("110"), Decimal("1"), "BOOK_DEPTH",
                exchange_fee=Decimal("1"), broker_commission=Decimal("0"),
            ),
            FuturesPaperFill(
                2, Decimal("111"), Decimal("2"), "BOOK_DEPTH",
                exchange_fee=Decimal("2"), broker_commission=Decimal("0"),
            ),
        ),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
        reason="TEST_REVERSAL",
    )

    original_apply = store.apply_fill
    calls = 0

    def crash_before_second_reversal_fill(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated crash during reversal")
        return original_apply(**kwargs)

    monkeypatch.setattr(store, "apply_fill", crash_before_second_reversal_fill)
    with pytest.raises(RuntimeError, match="during reversal"):
        service.commit_report(spec=spec, order_id="reversal-order", report=reversal)

    interrupted = store.get_position(spec.symbol)
    assert interrupted is not None
    assert interrupted.side == "BUY"
    assert interrupted.quantity == 1
    assert interrupted.entry_fees_remaining == Decimal("1")
    assert store.audit_ledger(
        require_execution_reports=True, require_fee_breakdown=True,
    ).consistent

    restarted = FuturesPaperExecutionService(FuturesPaperStateStore(path))
    recovered = restarted.recover_report(spec=spec, order_id="reversal-order")
    position = restarted.store.get_position(spec.symbol)
    assert recovered.order.status == "FILLED"
    assert recovered.order.filled_quantity == 3
    assert recovered.fills[0].duplicate
    assert not recovered.fills[1].duplicate
    assert position is not None
    assert position.side == "SELL"
    assert position.quantity == 1
    assert position.average_entry_price == Decimal("111")
    assert position.entry_fees_remaining == Decimal("1")
    # The reversal closes the old LONG trade and opens a fresh SHORT position.
    # Its position-local realized PnL starts at zero; closed PnL belongs to account/trade ledger.
    assert position.realized_pnl == Decimal("0")
    assert restarted.store.portfolio_totals() == {
        "realized_pnl": Decimal("206"),
        "fees_total": Decimal("5"),
        "margin_reserved": Decimal("12500"),
    }
    assert restarted.store.completed_trade_totals() == {
        "count": 1, "realized_pnl": Decimal("206"),
    }
    assert restarted.store.audit_ledger(
        require_execution_reports=True, require_fee_breakdown=True,
    ).consistent

    cover = FuturesPaperExecutionReport(
        symbol=spec.symbol, side="BUY", requested_quantity=1,
        filled_quantity=1, remaining_quantity=0, status="FILLED",
        average_price=Decimal("105"), total_fee=Decimal("1"),
        fills=(FuturesPaperFill(
            1, Decimal("105"), Decimal("1"), "BOOK_DEPTH",
            exchange_fee=Decimal("1"), broker_commission=Decimal("0"),
        ),),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
        reason="TEST_CLOSE_SHORT",
    )
    closed = restarted.commit_report(
        spec=spec, order_id="reversal-close-short", report=cover,
    )
    assert closed.order.status == "FILLED"
    assert restarted.store.get_position(spec.symbol) is None
    assert restarted.store.portfolio_totals() == {
        "realized_pnl": Decimal("264"),
        "fees_total": Decimal("6"),
        "margin_reserved": Decimal("0"),
    }
    assert restarted.store.completed_trade_totals() == {
        "count": 2, "realized_pnl": Decimal("264"),
    }
    completed = restarted.store.list_completed_trades()
    assert len(completed) == 2
    assert {item["realized_pnl"] for item in completed} == {"206", "58"}
    assert restarted.store.audit_ledger(
        require_execution_reports=True, require_fee_breakdown=True,
    ).consistent


def test_partial_simulation_persists_fills_and_cancels_unfilled_remainder(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = FuturesPaperExecutionService(store).commit_report(
        spec=make_spec(), order_id="partial-order", report=make_report("PARTIAL"),
    )
    assert result.order.status == "CANCELLED"
    assert result.order.filled_quantity == 2
    assert store.get_position("SI-3.27@RTSX").quantity == 2


def test_unfilled_simulation_records_cancelled_order_without_position(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = FuturesPaperExecutionService(store).commit_report(
        spec=make_spec(), order_id="empty-order", report=make_report("UNFILLED"),
    )
    assert result.order.status == "CANCELLED"
    assert result.order.filled_quantity == 0
    assert store.list_positions() == ()


def test_report_fill_accepts_price_aligned_to_variable_tick_band(tmp_path):
    from futures.contracts import PriceTickBand

    base = make_spec()
    spec = FuturesContractSpec(
        symbol=base.symbol, exchange=base.exchange, currency=base.currency,
        price_tick=Decimal("1"), tick_value=None,
        tick_value_source="unknown", price_cost=Decimal("10"),
        price_cost_source="OFFICIAL_TEST",
        price_tick_bands=(
            PriceTickBand(Decimal("0"), Decimal("100"), Decimal("1")),
            PriceTickBand(Decimal("100"), None, Decimal("0.5")),
        ),
        quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("12000"), initial_margin_short=Decimal("12500"),
        is_tradable=True, metadata_source="TEST",
    )
    report = FuturesPaperExecutionReport(
        symbol=spec.symbol, side="BUY", requested_quantity=1,
        filled_quantity=1, remaining_quantity=0, status="FILLED",
        average_price=Decimal("100.5"), total_fee=Decimal("1"),
        fills=(FuturesPaperFill(1, Decimal("100.5"), Decimal("1"), "BOOK_DEPTH", exchange_fee=Decimal("1"), broker_commission=Decimal("0")),),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"), reason="band tick",
    )
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = FuturesPaperExecutionService(store).commit_report(
        spec=spec, order_id="band-tick-order", report=report,
    )
    assert result.order.status == "FILLED"
    assert store.get_position(spec.symbol).average_entry_price == Decimal("100.5")


def test_invalid_fill_price_is_rejected_before_order_creation(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    invalid = FuturesPaperExecutionReport(
        symbol="SI-3.27@RTSX", side="BUY", requested_quantity=1,
        filled_quantity=1, remaining_quantity=0, status="FILLED",
        average_price=Decimal("100.5"), total_fee=Decimal("1"),
        fills=(FuturesPaperFill(1, Decimal("100.5"), Decimal("1"), "BOOK_DEPTH", exchange_fee=Decimal("1"), broker_commission=Decimal("0")),),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"), reason="bad price",
    )
    with pytest.raises(FuturesPaperServiceError, match="off-tick"):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id="bad-price-order", report=invalid,
        )
    assert store.list_orders() == ()
    assert store.list_positions() == ()


def test_same_order_id_cannot_be_reused_for_different_report(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    service = FuturesPaperExecutionService(store)
    service.commit_report(spec=make_spec(), order_id="paper-order", report=make_report())
    changed = FuturesPaperExecutionReport(
        symbol="SI-3.27@RTSX", side="SELL", requested_quantity=2,
        filled_quantity=2, remaining_quantity=0, status="FILLED",
        average_price=Decimal("100"), total_fee=Decimal("2"),
        fills=(FuturesPaperFill(2, Decimal("100"), Decimal("2"), "BOOK_DEPTH", exchange_fee=Decimal("2"), broker_commission=Decimal("0")),),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"), reason="changed",
    )
    with pytest.raises(FuturesPaperServiceError, match="different PAPER order"):
        service.commit_report(spec=make_spec(), order_id="paper-order", report=changed)


def test_report_average_price_must_match_weighted_fills(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    report = FuturesPaperExecutionReport(
        symbol="SI-3.27@RTSX", side="BUY", requested_quantity=2,
        filled_quantity=2, remaining_quantity=0, status="FILLED",
        average_price=Decimal("100"), total_fee=Decimal("4"),
        fills=(
            FuturesPaperFill(1, Decimal("100"), Decimal("2"), "BOOK_DEPTH", exchange_fee=Decimal("2"), broker_commission=Decimal("0")),
            FuturesPaperFill(1, Decimal("101"), Decimal("2"), "BOOK_DEPTH", exchange_fee=Decimal("2"), broker_commission=Decimal("0")),
        ),
        latency_ms=Decimal("20"), adverse_selection_ticks=Decimal("0"),
        reason="bad weighted average",
    )
    with pytest.raises(FuturesPaperServiceError, match="average_price does not match"):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id="bad-average-order", report=report,
        )
    assert store.list_orders() == ()
    assert store.get_execution_report("bad-average-order") is None


@pytest.mark.parametrize("average_price", ["not-a-number", object()])
def test_commit_rejects_unparseable_average_price_before_persistence(tmp_path, average_price):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    report = replace(make_report(), average_price=average_price)

    with pytest.raises(FuturesPaperServiceError, match="average_price is invalid"):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id="invalid-average-price", report=report,
        )

    assert store.get_order("invalid-average-price") is None
    assert store.get_execution_report("invalid-average-price") is None
    assert store.list_positions() == ()
    assert store.audit_ledger().consistent


@pytest.mark.parametrize("fill_quantity", [True, 1.5, "1", 0, -1])
def test_commit_rejects_invalid_fill_quantity_before_aggregation(tmp_path, fill_quantity):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    report = replace(
        make_report(),
        fills=(replace(make_report().fills[0], quantity=fill_quantity), make_report().fills[1]),
    )

    with pytest.raises(FuturesPaperServiceError, match="invalid contract quantity"):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id="invalid-fill-quantity", report=report,
        )

    assert store.get_order("invalid-fill-quantity") is None
    assert store.get_execution_report("invalid-fill-quantity") is None
    assert store.list_positions() == ()
    assert store.audit_ledger().consistent


def test_execution_report_rejects_non_finite_latency_and_adverse_selection(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    report = FuturesPaperExecutionReport(
        symbol="SI-3.27@RTSX", side="BUY", requested_quantity=2,
        filled_quantity=2, remaining_quantity=0, status="FILLED",
        average_price=Decimal("100.5"), total_fee=Decimal("4"),
        fills=(
            FuturesPaperFill(1, Decimal("100"), Decimal("2"), "BOOK_DEPTH", exchange_fee=Decimal("2"), broker_commission=Decimal("0")),
            FuturesPaperFill(1, Decimal("101"), Decimal("2"), "BOOK_DEPTH", exchange_fee=Decimal("2"), broker_commission=Decimal("0")),
        ),
        latency_ms=Decimal("NaN"), adverse_selection_ticks=Decimal("0"),
        reason="bad latency",
    )
    with pytest.raises(FuturesPaperServiceError, match="latency_ms is invalid"):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id="bad-latency-order", report=report,
        )
    assert store.list_orders() == ()


def test_invalid_report_is_rejected_before_order_or_position_is_created(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    invalid = FuturesPaperExecutionReport(
        symbol="SI-3.27@RTSX", side="BUY", requested_quantity=2,
        filled_quantity=1, remaining_quantity=0, status="PARTIAL",
        average_price=Decimal("100"), total_fee=Decimal("1"),
        fills=(FuturesPaperFill(1, Decimal("100"), Decimal("1"), "BOOK_DEPTH"),),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"), reason="bad",
    )
    with pytest.raises(FuturesPaperServiceError, match="conservation"):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id="bad-order", report=invalid,
        )
    assert store.list_orders() == ()
    assert store.list_positions() == ()


def test_recovery_rejects_same_root_contract_from_another_mic(tmp_path):
    from dataclasses import replace

    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    service = FuturesPaperExecutionService(store)
    report = make_report()
    service.commit_report(spec=make_spec(), order_id="mic-bound-order", report=report)

    restarted_store = FuturesPaperStateStore(path)
    restarted = FuturesPaperExecutionService(restarted_store)
    other_mic = replace(make_spec(), symbol="SI-3.27@OTHER", exchange="OTHER")
    with pytest.raises(FuturesPaperServiceError, match="does not match contract"):
        restarted.recover_report(spec=other_mic, order_id="mic-bound-order")

    assert restarted_store.get_position("SI-3.27@RTSX").quantity == 2
    assert restarted_store.get_position("SI-3.27@OTHER") is None
    assert restarted_store.audit_ledger().consistent


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [("quantity", True), ("quantity", 1.5), ("price", 100), ("source", "")],
)
def test_recovery_rejects_malformed_persisted_fill_types(tmp_path, monkeypatch, field, bad_value):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    service = FuturesPaperExecutionService(store)

    def interrupt_before_first_fill(**kwargs):
        raise RuntimeError("simulated interruption")

    monkeypatch.setattr(store, "apply_fill", interrupt_before_first_fill)
    with pytest.raises(RuntimeError, match="simulated interruption"):
        service.commit_report(
            spec=make_spec(), order_id="malformed-recovery-report", report=make_report(),
        )

    with sqlite3.connect(path) as db:
        row = db.execute(
            "SELECT report_json FROM paper_execution_reports WHERE order_id=?",
            ("malformed-recovery-report",),
        ).fetchone()
        payload = json.loads(row[0])
        payload["fills"][0][field] = bad_value
        db.execute("DROP TRIGGER trg_paper_execution_reports_no_update")
        db.execute(
            "UPDATE paper_execution_reports SET report_json=? WHERE order_id=?",
            (json.dumps(payload), "malformed-recovery-report"),
        )

    restarted_store = FuturesPaperStateStore(path)
    restarted = FuturesPaperExecutionService(restarted_store)
    with pytest.raises(FuturesPaperServiceError, match="persisted execution report is invalid"):
        restarted.recover_report(
            spec=make_spec(), order_id="malformed-recovery-report",
        )
    assert restarted_store.get_order("malformed-recovery-report").status == "NEW"
    assert restarted_store.list_positions() == ()
    audit = restarted_store.audit_ledger()
    assert not audit.consistent
    assert any("INVALID_PAPER_EXECUTION_REPORT:malformed-recovery-report" == issue for issue in audit.issues)


def test_ledger_audit_detects_persisted_fill_diverging_from_execution_report(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    service = FuturesPaperExecutionService(store)
    service.commit_report(
        spec=make_spec(), order_id="tampered-fill-order", report=make_report(),
    )
    assert store.audit_ledger().consistent

    with sqlite3.connect(store.database_path) as db:
        # Simulate out-of-band database corruption; production triggers stay enabled.
        db.execute("DROP TRIGGER trg_fills_no_update")
        db.execute(
            "UPDATE fills SET price=? WHERE fill_id=?",
            ("102", "tampered-fill-order:fill:0"),
        )

    audit = store.audit_ledger()
    assert not audit.consistent
    assert "INVALID_PAPER_EXECUTION_REPORT:tampered-fill-order" in audit.issues


def test_multiple_unfinished_reports_recover_independently_across_mics(tmp_path, monkeypatch):
    from dataclasses import replace

    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    service = FuturesPaperExecutionService(store)
    primary_spec = make_spec()
    secondary_spec = replace(primary_spec, symbol="SI-3.27@OTHER", exchange="OTHER")
    primary_report = make_report()
    secondary_report = replace(primary_report, symbol=secondary_spec.symbol)

    original_apply = store.apply_fill
    interrupted_orders = {"paper-rtsx", "paper-other"}
    calls = 0

    def interrupt_after_first_fill(**kwargs):
        nonlocal calls
        calls += 1
        if calls in {2, 4}:
            raise RuntimeError("simulated restart between fills")
        return original_apply(**kwargs)

    monkeypatch.setattr(store, "apply_fill", interrupt_after_first_fill)
    with pytest.raises(RuntimeError, match="between fills"):
        service.commit_report(
            spec=primary_spec, order_id="paper-rtsx", report=primary_report,
        )
    with pytest.raises(RuntimeError, match="between fills"):
        service.commit_report(
            spec=secondary_spec, order_id="paper-other", report=secondary_report,
        )

    assert store.get_position(primary_spec.symbol).quantity == 1
    assert store.get_position(secondary_spec.symbol).quantity == 1
    assert store.audit_ledger().consistent

    restarted_store = FuturesPaperStateStore(path)
    restarted = FuturesPaperExecutionService(restarted_store)
    recovered_other = restarted.recover_report(
        spec=secondary_spec, order_id="paper-other",
    )
    recovered_primary = restarted.recover_report(
        spec=primary_spec, order_id="paper-rtsx",
    )

    assert recovered_other.order.status == "FILLED"
    assert recovered_primary.order.status == "FILLED"
    assert restarted_store.get_position(primary_spec.symbol).quantity == 2
    assert restarted_store.get_position(secondary_spec.symbol).quantity == 2
    assert restarted_store.audit_ledger().consistent

    replay_primary = restarted.recover_report(
        spec=primary_spec, order_id="paper-rtsx",
    )
    replay_other = restarted.recover_report(
        spec=secondary_spec, order_id="paper-other",
    )
    assert replay_primary.replayed and replay_other.replayed
    assert restarted_store.get_position(primary_spec.symbol).quantity == 2
    assert restarted_store.get_position(secondary_spec.symbol).quantity == 2
    assert restarted_store.portfolio_totals()["fees_total"] == Decimal("8")


def test_recovery_rejects_same_root_contract_with_wrong_mic_without_mutation(tmp_path):
    from dataclasses import replace

    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    service = FuturesPaperExecutionService(store)
    spec = make_spec()
    service.commit_report(
        spec=spec, order_id="mic-bound-recovery", report=make_report(),
    )
    before = store.export_state()
    wrong_mic = replace(spec, symbol="SI-3.27@OTHER", exchange="OTHER")

    with pytest.raises(FuturesPaperServiceError, match="does not match contract"):
        FuturesPaperExecutionService(FuturesPaperStateStore(path)).recover_report(
            spec=wrong_mic, order_id="mic-bound-recovery",
        )

    assert FuturesPaperStateStore(path).export_state() == before





def test_concurrent_recovery_replays_are_atomic_and_idempotent(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    service = FuturesPaperExecutionService(store)
    report = make_report()
    original_apply = store.apply_fill
    calls = 0

    def interrupt_after_first_fill(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated interruption before second fill")
        return original_apply(**kwargs)

    monkeypatch.setattr(store, "apply_fill", interrupt_after_first_fill)
    with pytest.raises(RuntimeError, match="before second fill"):
        service.commit_report(
            spec=make_spec(), order_id="concurrent-recovery", report=report,
        )

    # Independent service/store instances model simultaneous workers after restart.
    restarted_services = [
        FuturesPaperExecutionService(FuturesPaperStateStore(path))
        for _ in range(8)
    ]

    def recover(candidate):
        return candidate.recover_report(
            spec=make_spec(), order_id="concurrent-recovery",
        )

    with ThreadPoolExecutor(max_workers=len(restarted_services)) as pool:
        results = list(pool.map(recover, restarted_services))

    final_store = FuturesPaperStateStore(path)
    order = final_store.get_order("concurrent-recovery")
    assert order is not None
    assert order.status == "FILLED"
    assert order.filled_quantity == 2
    position = final_store.get_position(make_spec().symbol)
    assert position is not None
    assert position.quantity == 2
    assert final_store.portfolio_totals()["fees_total"] == Decimal("4")
    assert final_store.audit_ledger().consistent
    assert all(result.order.status == "FILLED" for result in results)
    assert all(result.order.filled_quantity == 2 for result in results)


@pytest.mark.parametrize(
    ("field", "bad_value", "message"),
    [
        ("source", "", "fill source"),
        ("source", None, "fill source"),
        ("reason", None, "reason"),
    ],
)
def test_report_rejects_non_recoverable_text_fields_before_persistence(
    tmp_path, field, bad_value, message,
):
    from dataclasses import replace

    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    report = make_report()
    if field == "source":
        fills = (replace(report.fills[0], source=bad_value), *report.fills[1:])
        report = replace(report, fills=fills)
    else:
        report = replace(report, reason=bad_value)

    with pytest.raises(FuturesPaperServiceError, match=message):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id="invalid-text-report", report=report,
        )

    assert store.get_order("invalid-text-report") is None
    assert store.get_execution_report("invalid-text-report") is None
    assert store.list_positions() == ()
    assert store.audit_ledger().consistent



def test_ledger_audit_rejects_non_prefix_report_fill_replay(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    service = FuturesPaperExecutionService(store)
    service.commit_report(
        spec=make_spec(), order_id="non-prefix-fill-order", report=make_report(),
    )

    # A real interrupted commit can only leave fill IDs [0..N), never a later fill alone.
    with sqlite3.connect(store.database_path) as db:
        # Simulate out-of-band database corruption; production triggers stay enabled.
        db.execute("DROP TRIGGER trg_fills_no_delete")
        db.execute(
            "DELETE FROM fills WHERE fill_id=?",
            ("non-prefix-fill-order:fill:0",),
        )
        db.execute(
            "UPDATE orders SET filled_quantity=1, status='PARTIAL' WHERE order_id=?",
            ("non-prefix-fill-order",),
        )
        db.execute("UPDATE account SET fees_total='2' WHERE singleton=1")

    audit = store.audit_ledger()
    assert not audit.consistent
    assert "INVALID_PAPER_EXECUTION_REPORT:non-prefix-fill-order" in audit.issues



def test_replay_rejects_changed_immutable_report_without_mutating_partial_ledger(tmp_path, monkeypatch):
    from dataclasses import replace

    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    service = FuturesPaperExecutionService(store)
    original_report = make_report("PARTIAL")
    original_apply = store.apply_fill
    calls = 0

    def interrupt_after_first_fill(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated interruption after first fill")
        return original_apply(**kwargs)

    monkeypatch.setattr(store, "apply_fill", interrupt_after_first_fill)
    with pytest.raises(RuntimeError, match="after first fill"):
        service.commit_report(
            spec=make_spec(), order_id="immutable-report-order", report=original_report,
        )

    restarted_store = FuturesPaperStateStore(path)
    restarted_service = FuturesPaperExecutionService(restarted_store)
    before = restarted_store.export_state()
    altered_report = replace(original_report, reason="altered after restart")

    with pytest.raises(
        FuturesPaperStateError, match="different persisted execution report",
    ):
        restarted_service.commit_report(
            spec=make_spec(), order_id="immutable-report-order", report=altered_report,
        )

    assert restarted_store.export_state() == before
    assert restarted_store.get_order("immutable-report-order").filled_quantity == 1
    assert restarted_store.get_position(make_spec().symbol).quantity == 1
    assert restarted_store.audit_ledger().consistent

    recovered = restarted_service.recover_report(
        spec=make_spec(), order_id="immutable-report-order",
    )
    assert recovered.order.status == "CANCELLED"
    assert recovered.order.filled_quantity == 2
    assert restarted_store.get_position(make_spec().symbol).quantity == 2
    assert restarted_store.audit_ledger().consistent



@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("requested_quantity", True),
        ("requested_quantity", 2.0),
        ("filled_quantity", True),
        ("filled_quantity", 2.0),
        ("remaining_quantity", False),
        ("remaining_quantity", 0.0),
        ("fills", []),
        ("fills", None),
        ("fills", (object(),)),
    ],
)
def test_commit_rejects_invalid_report_quantity_and_fill_container_before_persistence(
    tmp_path, field, value,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    service = FuturesPaperExecutionService(store)
    before = store.export_state()
    report = replace(make_report(), **{field: value})

    with pytest.raises(FuturesPaperServiceError):
        service.commit_report(
            spec=make_spec(), order_id="invalid-report-shape", report=report,
        )

    assert store.export_state() == before
    assert store.get_order("invalid-report-shape") is None
    assert store.get_execution_report("invalid-report-shape") is None
    assert store.audit_ledger().consistent


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("adverse_selection_ticks", Decimal("0.5")),
        ("slippage_ticks", Decimal("0.5")),
        ("adverse_selection_ticks", Decimal("-1")),
        ("slippage_ticks", Decimal("NaN")),
    ],
)
def test_commit_rejects_invalid_execution_cost_ticks_before_persistence(tmp_path, field, value):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    report = replace(make_report(), **{field: value})

    with pytest.raises(FuturesPaperServiceError, match=field):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id="invalid-execution-cost-ticks", report=report,
        )

    assert store.get_order("invalid-execution-cost-ticks") is None
    assert store.get_execution_report("invalid-execution-cost-ticks") is None
    assert store.list_positions() == ()
    assert store.audit_ledger().consistent


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("total_fee", 4),
        ("latency_ms", 20.0),
        ("adverse_selection_ticks", 0),
        ("slippage_ticks", 1),
        ("average_price", 100.5),
        ("reason", "   "),
    ],
)
def test_ledger_audit_rejects_report_fields_that_recovery_cannot_parse(
    tmp_path, field, value,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    service = FuturesPaperExecutionService(store)
    service.commit_report(
        spec=make_spec(), order_id="tampered-report-schema", report=make_report(),
    )
    with sqlite3.connect(store.database_path) as db:
        row = db.execute(
            "SELECT report_json FROM paper_execution_reports WHERE order_id=?",
            ("tampered-report-schema",),
        ).fetchone()
        payload = json.loads(row[0])
        payload[field] = value
        db.execute("DROP TRIGGER trg_paper_execution_reports_no_update")
        db.execute(
            "UPDATE paper_execution_reports SET report_json=? WHERE order_id=?",
            (json.dumps(payload), "tampered-report-schema"),
        )

    audit = store.audit_ledger()
    assert not audit.consistent
    assert "INVALID_PAPER_EXECUTION_REPORT:tampered-report-schema" in audit.issues


def test_commit_rejects_blank_execution_reason_before_persistence(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    report = replace(make_report(), reason="  ")

    with pytest.raises(FuturesPaperServiceError, match="reason"):
        FuturesPaperExecutionService(store).commit_report(
            spec=make_spec(), order_id="blank-execution-reason", report=report,
        )

    assert store.get_order("blank-execution-reason") is None
    assert store.audit_ledger().consistent


def test_ledger_audit_blocks_terminal_order_with_unapplied_report_fills(tmp_path, monkeypatch):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    service = FuturesPaperExecutionService(store)
    original_apply = store.apply_fill
    calls = 0

    def interrupt_after_first_fill(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated crash before second report fill")
        return original_apply(**kwargs)

    monkeypatch.setattr(store, "apply_fill", interrupt_after_first_fill)
    with pytest.raises(RuntimeError, match="before second report fill"):
        service.commit_report(
            spec=make_spec(), order_id="terminal-incomplete-report",
            report=make_report("PARTIAL"),
        )

    # A legitimate interrupted prefix is recoverable while its order is
    # non-terminal; terminalizing it would make startup skip the report.
    assert store.audit_ledger().consistent
    with sqlite3.connect(store.database_path) as db:
        db.execute(
            "UPDATE orders SET status='CANCELLED' WHERE order_id=?",
            ("terminal-incomplete-report",),
        )

    audit = store.audit_ledger()
    assert not audit.consistent
    assert (
        "TERMINAL_ORDER_REPORT_NOT_FULLY_APPLIED:terminal-incomplete-report:"
        "order_filled=1:report_filled=2"
    ) in audit.issues


def test_commit_rejects_missing_or_inconsistent_fee_breakdown_before_persistence(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    service = FuturesPaperExecutionService(store)
    missing = FuturesPaperExecutionReport(
        symbol="SI-3.27@RTSX", side="BUY", requested_quantity=1,
        filled_quantity=1, remaining_quantity=0, status="FILLED",
        average_price=Decimal("100"), total_fee=Decimal("2"),
        fills=(FuturesPaperFill(1, Decimal("100"), Decimal("2"), "BOOK_DEPTH"),),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"), reason="missing split",
    )
    with pytest.raises(FuturesPaperServiceError, match="fee component breakdown is missing"):
        service.commit_report(spec=make_spec(), order_id="missing-fee-split", report=missing)

    inconsistent = FuturesPaperExecutionReport(
        symbol="SI-3.27@RTSX", side="BUY", requested_quantity=1,
        filled_quantity=1, remaining_quantity=0, status="FILLED",
        average_price=Decimal("100"), total_fee=Decimal("2"),
        fills=(FuturesPaperFill(
            1, Decimal("100"), Decimal("2"), "BOOK_DEPTH",
            exchange_fee=Decimal("1.5"), broker_commission=Decimal("0.25"),
        ),),
        latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"), reason="bad split",
    )
    with pytest.raises(FuturesPaperServiceError, match="fee components do not match fill fee"):
        service.commit_report(spec=make_spec(), order_id="invalid-fee-split", report=inconsistent)

    assert store.list_orders() == ()
    assert store.list_positions() == ()
    assert store.audit_ledger(require_execution_reports=True, require_fee_breakdown=True).consistent


def test_strict_ledger_audit_rejects_legacy_report_without_fee_attribution(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    service = FuturesPaperExecutionService(store)
    service.commit_report(
        spec=make_spec(), order_id="legacy-fee-report", report=make_report(),
    )

    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP TRIGGER trg_paper_execution_reports_no_update")
        row = db.execute(
            "SELECT report_json FROM paper_execution_reports WHERE order_id=?",
            ("legacy-fee-report",),
        ).fetchone()
        payload = json.loads(row[0])
        payload.pop("fee_breakdown_version", None)
        for fill in payload["fills"]:
            fill.pop("exchange_fee", None)
            fill.pop("broker_commission", None)
        db.execute(
            "UPDATE paper_execution_reports SET report_json=? WHERE order_id=?",
            (json.dumps(payload, sort_keys=True, separators=(",", ":")), "legacy-fee-report"),
        )
        db.execute("""
            CREATE TRIGGER trg_paper_execution_reports_no_update
            BEFORE UPDATE ON paper_execution_reports
            BEGIN
                SELECT RAISE(ABORT, 'PAPER execution reports are immutable');
            END;
        """)

    assert store.audit_ledger().consistent
    strict = store.audit_ledger(
        require_execution_reports=True, require_fee_breakdown=True,
    )
    assert not strict.consistent
    assert "INVALID_PAPER_EXECUTION_REPORT:legacy-fee-report" in strict.issues
    with pytest.raises(FuturesPaperServiceError, match="persisted execution report is invalid"):
        service.recover_report(spec=make_spec(), order_id="legacy-fee-report")
