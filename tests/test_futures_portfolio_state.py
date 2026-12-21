from datetime import datetime, timedelta, timezone
from decimal import Decimal
import sqlite3

import pytest

from futures.contracts import FuturesContractSpec
from futures.portfolio_state import FuturesPaperStateError, FuturesPaperStateStore


def make_spec(**overrides):
    values = dict(
        symbol="Si-3.27@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("1"),
        tick_value_source="OFFICIAL_TEST", quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("12000"), initial_margin_short=Decimal("12500"),
        is_tradable=True, metadata_source="TEST",
    )
    values.update(overrides)
    return FuturesContractSpec(**values)


def apply(store, *, fill_id, side, quantity, price, fee="1", order_id=None):
    order_id = order_id or f"test-order:{fill_id}"
    if store.get_order(order_id) is None:
        store.record_order(
            order_id=order_id, symbol=make_spec().symbol,
            side=side, quantity=quantity,
        )
    return store.apply_fill(
        spec=make_spec(), fill_id=fill_id, order_id=order_id, side=side,
        quantity=quantity, price=price, fee=fee,
    )



class _InterleavingCursor:
    """Fetch a read result, then commit a concurrent write before the next query."""

    def __init__(self, cursor, callback):
        self._cursor = cursor
        self._callback = callback

    def fetchall(self):
        rows = self._cursor.fetchall()
        callback, self._callback = self._callback, None
        if callback is not None:
            callback()
        return rows

    def __getattr__(self, name):
        return getattr(self._cursor, name)


class _InterleavingConnection:
    """Connection proxy used to exercise multi-query read snapshot boundaries."""

    def __init__(self, connection, query_fragment, callback):
        self._connection = connection
        self._query_fragment = query_fragment
        self._callback = callback
        self.triggered = False

    def __enter__(self):
        self._connection.__enter__()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return self._connection.__exit__(exc_type, exc_value, traceback)

    def execute(self, statement, parameters=()):
        cursor = self._connection.execute(statement, parameters)
        if not self.triggered and self._query_fragment in statement:
            self.triggered = True
            return _InterleavingCursor(cursor, self._callback)
        return cursor

def test_fill_without_recorded_order_is_rejected_atomically(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperStateError, match="recorded PAPER order"):
        store.apply_fill(
            spec=make_spec(), fill_id="orphan-fill", order_id="missing-order",
            side="BUY", quantity=1, price="100", fee="1",
        )
    assert store.list_positions() == ()
    assert store.list_orders() == ()
    assert store.portfolio_totals() == {
        "realized_pnl": Decimal("0"),
        "fees_total": Decimal("0"),
        "margin_reserved": Decimal("0"),
    }


def test_open_partial_close_and_fee_aware_realized_pnl(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    opened = apply(store, fill_id="f1", side="BUY", quantity=2, price="100", fee="2")
    assert opened.position.quantity == 2
    assert opened.position.average_entry_price == Decimal("100")
    assert opened.position.margin_reserved == Decimal("24000")
    assert opened.position.entry_fees_remaining == Decimal("2")

    partial = apply(store, fill_id="f2", side="SELL", quantity=1, price="105", fee="1")
    assert partial.closed_quantity == 1
    assert partial.realized_pnl_delta == Decimal("3")
    assert partial.position.quantity == 1
    assert partial.position.entry_fees_remaining == Decimal("1")
    assert partial.position.margin_reserved == Decimal("12000")
    assert store.portfolio_totals() == {
        "realized_pnl": Decimal("3"),
        "fees_total": Decimal("3"),
        "margin_reserved": Decimal("12000"),
    }
    assert store.completed_trade_totals() == {
        "count": 0, "realized_pnl": Decimal("0"),
    }
    assert store.list_completed_trades() == ()

    closed = apply(store, fill_id="f3", side="SELL", quantity=1, price="95", fee="1")
    assert closed.position is None
    assert closed.realized_pnl_delta == Decimal("-7")
    assert store.portfolio_totals()["realized_pnl"] == Decimal("-4")
    assert store.portfolio_totals()["margin_reserved"] == Decimal("0")
    assert store.completed_trade_totals() == {
        "count": 1, "realized_pnl": Decimal("-4"),
    }
    completed = store.list_completed_trades()
    assert len(completed) == 1
    assert completed[0]["close_fill_id"] == "f3"
    assert completed[0]["exit_price"] == "95"
    assert completed[0]["realized_pnl"] == "-4"


def test_duplicate_fill_is_idempotent(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    first = apply(store, fill_id="same-fill", side="BUY", quantity=1, price="100", fee="2")
    duplicate = apply(store, fill_id="same-fill", side="BUY", quantity=1, price="100", fee="2")
    assert not first.duplicate
    assert duplicate.duplicate
    assert duplicate.position.quantity == 1
    assert store.portfolio_totals()["fees_total"] == Decimal("2")


def test_state_survives_store_recreation_and_exports(tmp_path):
    path = tmp_path / "persistent" / "paper.sqlite"
    first = FuturesPaperStateStore(path)
    apply(first, fill_id="f1", side="BUY", quantity=2, price="100", fee="0", order_id="o1")
    restarted = FuturesPaperStateStore(path)
    assert restarted.get_position("SI-3.27@RTSX").quantity == 2
    assert restarted.list_orders()[0].order_id == "o1"
    assert restarted.export_state()["totals"]["margin_reserved"] == "24000"


def test_reversal_closes_old_side_and_opens_remainder(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="f1", side="BUY", quantity=2, price="100", fee="2")
    result = apply(store, fill_id="f2", side="SELL", quantity=3, price="110", fee="3")
    assert result.closed_quantity == 2
    assert result.opened_quantity == 1
    assert result.realized_pnl_delta == Decimal("16")
    assert result.position.side == "SELL"
    assert result.position.quantity == 1
    assert result.position.average_entry_price == Decimal("110")
    assert result.position.entry_fees_remaining == Decimal("1")
    assert result.position.margin_reserved == Decimal("12500")


def test_same_side_add_uses_weighted_average_and_reserves_margin(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="f1", side="BUY", quantity=1, price="100", fee="1")
    result = apply(store, fill_id="f2", side="BUY", quantity=3, price="104", fee="3")
    assert result.position.quantity == 4
    assert result.position.average_entry_price == Decimal("103")
    assert result.position.entry_fees_remaining == Decimal("4")
    assert result.position.margin_reserved == Decimal("48000")


def test_order_fill_updates_status_and_terminal_status_is_immutable(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(order_id="o1", symbol="Si-3.27@RTSX", side="BUY", quantity=2)
    apply(store, fill_id="f1", side="BUY", quantity=1, price="100", order_id="o1")
    assert store.list_orders()[0].status == "PARTIAL"
    apply(store, fill_id="f2", side="BUY", quantity=1, price="101", order_id="o1")
    assert store.list_orders()[0].status == "FILLED"
    with pytest.raises(FuturesPaperStateError, match="terminal"):
        store.update_order_status("o1", "WORKING")


def test_reconciliation_detects_missing_and_mismatched_positions(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="f1", side="BUY", quantity=1, price="100", fee="0")
    assert store.reconcile({"SI-3.27@RTSX": ("BUY", 1)}).consistent
    result = store.reconcile({"SI-3.27@RTSX": ("SELL", 1), "OTHER@RTSX": ("BUY", 2)})
    assert not result.consistent
    assert len(result.issues) == 2


def test_recent_order_history_is_bounded_and_newest_first(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    for order_id in ("old", "middle", "new"):
        store.record_order(
            order_id=order_id, symbol="SI-3.27@RTSX", side="BUY", quantity=1,
        )
    rows = store.list_recent_orders(limit=2)
    assert [row.order_id for row in rows] == ["new", "middle"]
    with pytest.raises(FuturesPaperStateError, match="between 1 and 500"):
        store.list_recent_orders(limit=501)


def test_stuck_order_detection_ignores_terminal_orders(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(
        order_id="old", symbol="Si-3.27@RTSX", side="BUY", quantity=1,
        created_at=(datetime.now(timezone.utc) - timedelta(hours=1)).isoformat(),
    )
    with sqlite3.connect(store.database_path) as db:
        db.execute(
            "UPDATE orders SET updated_at=? WHERE order_id='old'",
            ((datetime.now(timezone.utc) - timedelta(hours=1)).isoformat(),),
        )
    store.record_order(order_id="done", symbol="Si-3.27@RTSX", side="SELL", quantity=1)
    store.update_order_status("done", "CANCELLED")
    stuck = store.find_stuck_orders(now=datetime.now(timezone.utc), max_age_seconds=300)
    assert [order.order_id for order in stuck] == ["old"]


def test_stuck_order_detection_fails_closed_on_invalid_or_naive_timestamps(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    now = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
    for order_id in ("old", "naive", "malformed", "fresh", "terminal"):
        store.record_order(
            order_id=order_id, symbol="SI-3.27@RTSX", side="BUY", quantity=1,
        )
    with sqlite3.connect(store.database_path) as db:
        db.execute(
            "UPDATE orders SET updated_at=? WHERE order_id='old'",
            ((now - timedelta(hours=1)).isoformat(),),
        )
        db.execute(
            "UPDATE orders SET updated_at=? WHERE order_id='naive'",
            (datetime(2026, 12, 10, 9).isoformat(),),
        )
        db.execute(
            "UPDATE orders SET updated_at='not-a-timestamp' WHERE order_id='malformed'"
        )
        db.execute(
            "UPDATE orders SET updated_at=? WHERE order_id='fresh'",
            ((now - timedelta(seconds=1)).isoformat(),),
        )
        db.execute(
            "UPDATE orders SET updated_at=? WHERE order_id='terminal'",
            ((now - timedelta(hours=1)).isoformat(),),
        )
    store.update_order_status("terminal", "CANCELLED")
    stuck = store.find_stuck_orders(now=now, max_age_seconds=300)
    assert {order.order_id for order in stuck} == {"old", "naive", "malformed"}

    with pytest.raises(FuturesPaperStateError, match="timezone-aware"):
        store.find_stuck_orders(
            now=datetime(2026, 12, 10, 12, 0), max_age_seconds=300,
        )


def test_variable_tick_contract_requires_verified_price_cost_for_pnl(tmp_path):
    from futures.contracts import PriceTickBand

    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    bands = (
        PriceTickBand(Decimal("0"), Decimal("100"), Decimal("1")),
        PriceTickBand(Decimal("100"), None, Decimal("0.5")),
    )
    incomplete = make_spec(
        tick_value=Decimal("1"), tick_value_source="OFFICIAL_TEST",
        price_tick_bands=bands,
    )
    assert not incomplete.has_complete_pnl_spec
    with pytest.raises(FuturesPaperStateError, match="price_cost/tick_value"):
        store.apply_fill(
            spec=incomplete, fill_id="incomplete-band-fill", order_id="incomplete",
            side="BUY", quantity=1, price="100", fee="0",
        )
    assert store.list_positions() == ()

    verified = make_spec(
        tick_value=None, tick_value_source="unknown", price_tick_bands=bands,
        price_cost=Decimal("10"), price_cost_source="FINAM_GET_ASSET_PRICE_COST",
    )
    store.record_order(
        order_id="band-open-order", symbol=verified.symbol, side="BUY", quantity=1,
    )
    store.apply_fill(
        spec=verified, fill_id="band-open", order_id="band-open-order",
        side="BUY", quantity=1, price="100", fee="0",
    )
    store.record_order(
        order_id="band-close-order", symbol=verified.symbol, side="SELL", quantity=1,
    )
    closed = store.apply_fill(
        spec=verified, fill_id="band-close", order_id="band-close-order",
        side="SELL", quantity=1, price="100.5", fee="0",
    )
    assert closed.realized_pnl_delta == Decimal("5")
    assert closed.position is None


def test_unknown_tick_value_and_invalid_fill_values_fail_closed(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperStateError, match="tick_value"):
        store.apply_fill(
            spec=make_spec(tick_value=None, tick_value_source="unknown"),
            fill_id="f1", order_id="o1", side="BUY", quantity=1, price="100", fee="1",
        )
    with pytest.raises(FuturesPaperStateError, match="tick"):
        apply(store, fill_id="f2", side="BUY", quantity=1, price="100.5")
    assert store.list_positions() == ()



def test_session_risk_counts_only_fully_closed_position_cycles(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    start = datetime.now(timezone.utc) - timedelta(minutes=5)
    end = datetime.now(timezone.utc) + timedelta(minutes=5)

    apply(store, fill_id="open-loss", side="BUY", quantity=2, price="100", fee="2")
    apply(store, fill_id="partial-loss", side="SELL", quantity=1, price="105", fee="1")
    partial_stats = store.session_risk_stats(session_start=start, session_end=end)
    assert partial_stats.completed_trades == 0
    assert partial_stats.realized_pnl == Decimal("3")
    assert partial_stats.consecutive_losses == 0

    apply(store, fill_id="close-loss", side="SELL", quantity=1, price="95", fee="1")
    apply(store, fill_id="open-win", side="BUY", quantity=1, price="100", fee="0")
    apply(store, fill_id="close-win", side="SELL", quantity=1, price="110", fee="0")

    stats = store.session_risk_stats(session_start=start, session_end=end)
    assert stats.completed_trades == 2
    assert stats.realized_pnl == Decimal("6")
    assert stats.consecutive_losses == 0


def test_session_risk_loss_streak_uses_latest_completed_cycles(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    start = datetime.now(timezone.utc) - timedelta(minutes=5)
    end = datetime.now(timezone.utc) + timedelta(minutes=5)

    apply(store, fill_id="open-1", side="BUY", quantity=1, price="100", fee="0")
    apply(store, fill_id="close-1", side="SELL", quantity=1, price="99", fee="0")
    apply(store, fill_id="open-2", side="BUY", quantity=1, price="100", fee="0")
    apply(store, fill_id="close-2", side="SELL", quantity=1, price="98", fee="0")

    stats = store.session_risk_stats(session_start=start, session_end=end)
    assert stats.realized_pnl == Decimal("-3")
    assert stats.completed_trades == 2
    assert stats.consecutive_losses == 2


def test_session_risk_requires_valid_timezone_aware_window(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperStateError, match="timezone-aware"):
        store.session_risk_stats(
            session_start=datetime(2026, 12, 8),
            session_end=datetime(2026, 12, 9),
        )


def test_partial_closes_conserve_fractional_fee_allocations_and_one_trade_outcome(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    start = datetime.now(timezone.utc) - timedelta(minutes=5)
    end = datetime.now(timezone.utc) + timedelta(minutes=5)

    apply(store, fill_id="fee-open", side="BUY", quantity=3, price="100", fee="1")
    apply(store, fill_id="fee-close-1", side="SELL", quantity=1, price="101", fee="0.1")
    apply(store, fill_id="fee-close-2", side="SELL", quantity=1, price="102", fee="0.1")
    middle = store.session_risk_stats(session_start=start, session_end=end)
    assert middle.completed_trades == 0
    assert middle.realized_pnl == Decimal("2.133333333333333333333333334")

    apply(store, fill_id="fee-close-3", side="SELL", quantity=1, price="103", fee="0.1")
    stats = store.session_risk_stats(session_start=start, session_end=end)
    assert stats.completed_trades == 1
    assert abs(stats.realized_pnl - Decimal("4.7")) < Decimal("1e-24")
    assert stats.consecutive_losses == 0
    assert store.portfolio_totals()["fees_total"] == Decimal("1.3")
    assert store.get_position("SI-3.27@RTSX") is None
    assert store.audit_ledger().consistent


def test_reversal_records_two_independent_trade_cycles_with_allocated_fees(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    start = datetime.now(timezone.utc) - timedelta(minutes=5)
    end = datetime.now(timezone.utc) + timedelta(minutes=5)

    apply(store, fill_id="reverse-open-long", side="BUY", quantity=2, price="100", fee="2")
    reversed_position = apply(
        store, fill_id="reverse-to-short", side="SELL", quantity=3, price="110", fee="3",
    )
    assert reversed_position.realized_pnl_delta == Decimal("16")
    assert reversed_position.position.side == "SELL"
    assert reversed_position.position.quantity == 1
    assert reversed_position.position.entry_fees_remaining == Decimal("1")

    closed_short = apply(
        store, fill_id="reverse-close-short", side="BUY", quantity=1, price="100", fee="1",
    )
    assert closed_short.position is None
    assert closed_short.realized_pnl_delta == Decimal("8")

    stats = store.session_risk_stats(session_start=start, session_end=end)
    assert stats.completed_trades == 2
    assert stats.realized_pnl == Decimal("24")
    assert stats.consecutive_losses == 0
    assert store.portfolio_totals()["fees_total"] == Decimal("6")
    assert store.audit_ledger().consistent


def test_recorded_order_rejects_mismatched_fill_identity_atomically(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(order_id="o1", symbol="Si-3.27@RTSX", side="BUY", quantity=2)
    with pytest.raises(FuturesPaperStateError, match="order identity"):
        store.apply_fill(
            spec=make_spec(symbol="Other@RTSX"), fill_id="bad-symbol",
            order_id="o1", side="BUY", quantity=1, price="100", fee="1",
        )
    with pytest.raises(FuturesPaperStateError, match="order identity"):
        store.apply_fill(
            spec=make_spec(), fill_id="bad-side", order_id="o1",
            side="SELL", quantity=1, price="100", fee="1",
        )
    assert store.list_positions() == ()
    assert store.get_order("o1").filled_quantity == 0


def test_recorded_order_rejects_overfill_without_mutating_ledger(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(order_id="o1", symbol="Si-3.27@RTSX", side="BUY", quantity=1)
    with pytest.raises(FuturesPaperStateError, match="exceeds"):
        apply(store, fill_id="overfill", side="BUY", quantity=2, price="100", order_id="o1")
    assert store.list_positions() == ()
    assert store.get_order("o1").filled_quantity == 0
    assert store.portfolio_totals()["fees_total"] == Decimal("0")


def test_recorded_terminal_order_rejects_late_fill_atomically(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(order_id="o1", symbol="Si-3.27@RTSX", side="BUY", quantity=1)
    store.update_order_status("o1", "REJECTED")
    with pytest.raises(FuturesPaperStateError, match="terminal"):
        apply(store, fill_id="late-fill", side="BUY", quantity=1, price="100", order_id="o1")
    assert store.list_positions() == ()
    assert store.get_order("o1").status == "REJECTED"


def test_order_status_rejects_skipped_and_backward_transitions(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(order_id="o1", symbol="Si-3.27@RTSX", side="BUY", quantity=2)
    with pytest.raises(FuturesPaperStateError, match="transition"):
        store.update_order_status("o1", "FILLED")
    store.update_order_status("o1", "WORKING")
    with pytest.raises(FuturesPaperStateError, match="transition"):
        store.update_order_status("o1", "NEW")
    store.update_order_status("o1", "CANCEL_PENDING")
    with pytest.raises(FuturesPaperStateError, match="transition"):
        store.update_order_status("o1", "WORKING")
    store.update_order_status("o1", "CANCELLED")
    assert store.get_order("o1").status == "CANCELLED"


def test_order_status_same_state_is_idempotent_and_restart_preserves_partial(tmp_path):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    store.record_order(order_id="o1", symbol="Si-3.27@RTSX", side="BUY", quantity=2)
    store.update_order_status("o1", "WORKING")
    store.update_order_status("o1", "WORKING")
    apply(store, fill_id="restart-fill", side="BUY", quantity=1, price="100", order_id="o1")
    restarted = FuturesPaperStateStore(path)
    order = restarted.get_order("o1")
    assert order.status == "PARTIAL"
    assert order.filled_quantity == 1
    assert restarted.get_position("Si-3.27@RTSX").quantity == 1


def test_new_order_cannot_be_created_in_a_terminal_or_advanced_status(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    for status in ("WORKING", "PARTIAL", "FILLED", "CANCELLED", "REJECTED"):
        with pytest.raises(FuturesPaperStateError, match="start in NEW"):
            store.record_order(
                order_id=f"bad-{status}", symbol="Si-3.27@RTSX",
                side="BUY", quantity=1, status=status,
            )
    assert store.list_orders() == ()


def test_partial_fill_during_cancel_pending_preserves_cancellation_state(tmp_path):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    store.record_order(order_id="cancel-race", symbol="Si-3.27@RTSX", side="BUY", quantity=3)
    store.update_order_status("cancel-race", "WORKING")
    store.update_order_status("cancel-race", "CANCEL_PENDING")

    apply(store, fill_id="cancel-race-fill-1", side="BUY", quantity=1,
          price="100", order_id="cancel-race")
    assert store.get_order("cancel-race").status == "CANCEL_PENDING"
    assert store.get_order("cancel-race").filled_quantity == 1

    restarted = FuturesPaperStateStore(path)
    assert restarted.get_order("cancel-race").status == "CANCEL_PENDING"
    assert restarted.get_order("cancel-race").filled_quantity == 1
    assert restarted.get_position("Si-3.27@RTSX").quantity == 1

    restarted.update_order_status("cancel-race", "CANCELLED")
    assert restarted.get_order("cancel-race").status == "CANCELLED"


def test_full_fill_during_cancel_pending_wins_cancel_race(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(order_id="cancel-race-full", symbol="Si-3.27@RTSX",
                       side="BUY", quantity=2)
    store.update_order_status("cancel-race-full", "WORKING")
    store.update_order_status("cancel-race-full", "CANCEL_PENDING")

    apply(store, fill_id="cancel-race-full-1", side="BUY", quantity=2,
          price="100", order_id="cancel-race-full")
    assert store.get_order("cancel-race-full").status == "FILLED"
    assert store.get_order("cancel-race-full").filled_quantity == 2
    with pytest.raises(FuturesPaperStateError, match="terminal"):
        store.update_order_status("cancel-race-full", "CANCELLED")



@pytest.mark.parametrize(
    "trigger_name",
    [
        "trg_fills_no_update",
        "trg_fills_no_delete",
        "trg_paper_execution_reports_no_update",
        "trg_paper_execution_reports_no_delete",
    ],
)
def test_ledger_audit_detects_missing_immutability_trigger(tmp_path, trigger_name):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute(f"DROP TRIGGER {trigger_name}")

    audit = store.audit_ledger()
    assert not audit.consistent
    assert f"MISSING_LEDGER_IMMUTABILITY_TRIGGER:{trigger_name}" in audit.issues


def test_ledger_audit_detects_missing_fill_sequence_unique_index(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP INDEX idx_fills_sequence_id")

    audit = store.audit_ledger()
    assert not audit.consistent
    assert "MISSING_FILL_SEQUENCE_UNIQUENESS_INDEX" in audit.issues



@pytest.mark.parametrize(
    "trigger_name,definition",
    [
        ("trg_fills_no_update", "CREATE TRIGGER trg_fills_no_update BEFORE UPDATE ON fills BEGIN SELECT 1; END"),
        ("trg_fills_no_delete", "CREATE TRIGGER trg_fills_no_delete BEFORE DELETE ON fills BEGIN SELECT 1; END"),
        ("trg_paper_execution_reports_no_update", "CREATE TRIGGER trg_paper_execution_reports_no_update BEFORE UPDATE ON paper_execution_reports BEGIN SELECT 1; END"),
        ("trg_paper_execution_reports_no_delete", "CREATE TRIGGER trg_paper_execution_reports_no_delete BEFORE DELETE ON paper_execution_reports BEGIN SELECT 1; END"),
    ],
)
def test_ledger_audit_rejects_noop_immutability_trigger_replacement(tmp_path, trigger_name, definition):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute(f"DROP TRIGGER {trigger_name}")
        db.execute(definition)

    audit = store.audit_ledger()
    assert not audit.consistent
    assert f"INVALID_LEDGER_IMMUTABILITY_TRIGGER:{trigger_name}" in audit.issues


def test_ledger_audit_rejects_non_unique_fill_sequence_index(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP INDEX idx_fills_sequence_id")
        db.execute("CREATE INDEX idx_fills_sequence_id ON fills(sequence_id)")

    audit = store.audit_ledger()
    assert not audit.consistent
    assert "INVALID_FILL_SEQUENCE_UNIQUENESS_INDEX" in audit.issues


def test_ledger_audit_rejects_unique_index_on_wrong_fill_column(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP INDEX idx_fills_sequence_id")
        db.execute("CREATE UNIQUE INDEX idx_fills_sequence_id ON fills(fill_id)")

    audit = store.audit_ledger()
    assert not audit.consistent
    assert "INVALID_FILL_SEQUENCE_UNIQUENESS_INDEX" in audit.issues


def test_ledger_audit_passes_after_partial_close_and_restart(tmp_path):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    store.record_order(order_id="open-audit", symbol="Si-3.27@RTSX", side="BUY", quantity=2)
    apply(store, fill_id="audit-open", side="BUY", quantity=2, price="100",
          fee="2", order_id="open-audit")
    store.record_order(order_id="close-audit-1", symbol="Si-3.27@RTSX",
                       side="SELL", quantity=1)
    apply(store, fill_id="audit-close-1", side="SELL", quantity=1, price="105",
          fee="1", order_id="close-audit-1")
    store.record_order(order_id="close-audit-2", symbol="Si-3.27@RTSX",
                       side="SELL", quantity=1)
    apply(store, fill_id="audit-close-2", side="SELL", quantity=1, price="95",
          fee="1", order_id="close-audit-2")

    restarted = FuturesPaperStateStore(path)
    report = restarted.audit_ledger()
    assert report.consistent
    assert report.issues == ()


def test_ledger_audit_detects_position_side_or_quantity_drift(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="position-drift-open", side="BUY", quantity=2, price="100", fee="0")

    with sqlite3.connect(store.database_path) as db:
        db.execute(
            "UPDATE positions SET side='SELL', quantity=1 WHERE symbol='SI-3.27@RTSX'"
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert any(
        issue.startswith("POSITION_FILL_STATE_MISMATCH:SI-3.27@RTSX")
        for issue in report.issues
    )


def test_ledger_audit_detects_order_and_account_aggregate_drift(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(order_id="audit-order", symbol="Si-3.27@RTSX",
                       side="BUY", quantity=2)
    apply(store, fill_id="audit-fill", side="BUY", quantity=1, price="100",
          fee="2", order_id="audit-order")
    with sqlite3.connect(store.database_path) as db:
        db.execute(
            "UPDATE orders SET filled_quantity=0, status='PARTIAL' WHERE order_id='audit-order'"
        )
        db.execute("UPDATE account SET fees_total='99' WHERE singleton=1")

    report = store.audit_ledger()
    assert not report.consistent
    assert any(issue.startswith("ORDER_FILL_QUANTITY_MISMATCH:audit-order") for issue in report.issues)
    assert any(issue.startswith("ORDER_STATUS_FILL_MISMATCH:audit-order") for issue in report.issues)
    assert any(issue.startswith("ACCOUNT_FEES_MISMATCH") for issue in report.issues)


@pytest.mark.parametrize("corrupt_quantity", [1.5, "not-an-integer", 0])
def test_ledger_audit_rejects_non_integer_or_non_positive_fill_quantity(
    tmp_path, corrupt_quantity
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(
        store, fill_id="corrupt-quantity", side="BUY", quantity=1,
        price="100", fee="0",
    )
    with sqlite3.connect(store.database_path) as db:
        # Simulate out-of-band corruption; normal fills are append-only.
        db.execute("DROP TRIGGER trg_fills_no_update")
        db.execute(
            "UPDATE fills SET quantity=? WHERE fill_id='corrupt-quantity'",
            (corrupt_quantity,),
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert "INVALID_FILL_QUANTITY:corrupt-quantity" in report.issues


@pytest.mark.parametrize(
    ("table", "create_sql", "insert_sql", "key", "expected_issue"),
    [
        (
            "realized_events",
            """CREATE TABLE realized_events(
                   fill_id TEXT NOT NULL, symbol TEXT NOT NULL,
                   realized_pnl_delta TEXT NOT NULL, occurred_at TEXT NOT NULL
               )""",
            "INSERT INTO realized_events VALUES(?,?,?,?)",
            "fill_id",
            "DUPLICATE_LEDGER_KEY:realized_events:duplicate-close",
        ),
        (
            "trade_outcomes",
            """CREATE TABLE trade_outcomes(
                   close_fill_id TEXT NOT NULL, symbol TEXT NOT NULL,
                   realized_pnl TEXT NOT NULL, closed_at TEXT NOT NULL
               )""",
            "INSERT INTO trade_outcomes VALUES(?,?,?,?)",
            "close_fill_id",
            "DUPLICATE_LEDGER_KEY:trade_outcomes:duplicate-close",
        ),
    ],
)
def test_ledger_audit_rejects_duplicate_logical_keys(
    tmp_path, table, create_sql, insert_sql, key, expected_issue,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute(f"DROP TABLE {table}")
        db.execute(create_sql)
        values = (
            "duplicate-close", "SI-3.27@RTSX", "1",
            "2026-12-11T10:00:00+00:00",
        )
        db.execute(insert_sql, values)
        db.execute(insert_sql, values)

    report = store.audit_ledger()
    assert not report.consistent
    assert f"INVALID_LEDGER_PRIMARY_KEY:{table}:{key}" in report.issues
    assert expected_issue in report.issues


@pytest.mark.parametrize(
    ("table", "create_sql", "expected_issue"),
    [
        (
            "account",
            """CREATE TABLE account(
                   singleton INTEGER NOT NULL CHECK(singleton = 1),
                   realized_pnl TEXT NOT NULL, fees_total TEXT NOT NULL
               )""",
            "INVALID_LEDGER_PRIMARY_KEY:account:singleton",
        ),
        (
            "positions",
            """CREATE TABLE positions(
                   symbol TEXT NOT NULL, side TEXT NOT NULL, quantity INTEGER NOT NULL,
                   average_entry_price TEXT NOT NULL, entry_fees_remaining TEXT NOT NULL,
                   realized_pnl TEXT NOT NULL, margin_reserved TEXT NOT NULL,
                   updated_at TEXT NOT NULL
               )""",
            "INVALID_LEDGER_PRIMARY_KEY:positions:symbol",
        ),
    ],
)
def test_ledger_audit_checks_account_and_position_primary_keys(
    tmp_path, table, create_sql, expected_issue,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute(f"DROP TABLE {table}")
        db.execute(create_sql)
        if table == "account":
            db.executemany(
                "INSERT INTO account VALUES(?,?,?)",
                [(1, "0", "0"), (1, "0", "0")],
            )

    report = store.audit_ledger()
    assert not report.consistent
    assert expected_issue in report.issues
    if table == "account":
        assert "DUPLICATE_LEDGER_KEY:account:1" in report.issues
        assert "INVALID_ACCOUNT_SINGLETON_ROW_COUNT" in report.issues


def test_ledger_audit_reports_missing_core_table_without_raising(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP TABLE reconciliation_events")

    report = store.audit_ledger()
    assert not report.consistent
    assert "MISSING_LEDGER_TABLE:reconciliation_events" in report.issues


@pytest.mark.parametrize(
    ("table", "column"),
    [
        ("fills", "price"),
        ("reconciliation_events", "source"),
    ],
)
def test_ledger_audit_reports_missing_required_columns_without_raising(
    tmp_path, table, column,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute(f"ALTER TABLE {table} DROP COLUMN {column}")

    report = store.audit_ledger()
    assert not report.consistent
    assert f"MISSING_LEDGER_COLUMN:{table}:{column}" in report.issues


def test_ledger_audit_rejects_nullable_financial_columns(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP TABLE account")
        db.execute(
            """CREATE TABLE account(
                   singleton INTEGER PRIMARY KEY,
                   realized_pnl TEXT,
                   fees_total TEXT NOT NULL
               )"""
        )
        db.execute("INSERT INTO account VALUES(1, '0', '0')")

    report = store.audit_ledger()
    assert not report.consistent
    assert "INVALID_LEDGER_NOT_NULL:account:realized_pnl" in report.issues


def test_ledger_audit_requires_execution_report_order_foreign_key(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP TABLE paper_execution_reports")
        db.execute(
            """CREATE TABLE paper_execution_reports(
                   order_id TEXT PRIMARY KEY, report_json TEXT NOT NULL,
                   created_at TEXT NOT NULL
               )"""
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert (
        "INVALID_LEDGER_FOREIGN_KEY:paper_execution_reports.order_id"
        in report.issues
    )


def test_ledger_audit_rejects_noncanonical_execution_report_foreign_key_actions(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP TABLE paper_execution_reports")
        db.execute(
            """CREATE TABLE paper_execution_reports(
                   order_id TEXT PRIMARY KEY REFERENCES orders(order_id)
                       ON UPDATE SET NULL ON DELETE CASCADE,
                   report_json TEXT NOT NULL, created_at TEXT NOT NULL
               )"""
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert "INVALID_LEDGER_FOREIGN_KEY:paper_execution_reports.order_id" in report.issues


def test_ledger_audit_rejects_unexpected_foreign_key_on_core_table(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP TABLE trade_outcomes")
        db.execute(
            """CREATE TABLE trade_outcomes(
                   close_fill_id TEXT PRIMARY KEY,
                   symbol TEXT NOT NULL REFERENCES positions(symbol),
                   realized_pnl TEXT NOT NULL,
                   closed_at TEXT NOT NULL
               )"""
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert "UNEXPECTED_LEDGER_FOREIGN_KEY:trade_outcomes" in report.issues


def test_ledger_audit_uses_full_sqlite_integrity_check(tmp_path, monkeypatch):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    original_connect = store._connect
    statements = []

    def traced_connect():
        connection = original_connect()
        connection.set_trace_callback(statements.append)
        return connection

    monkeypatch.setattr(store, "_connect", traced_connect)
    report = store.audit_ledger()

    assert report.consistent
    assert any("PRAGMA integrity_check" in statement for statement in statements)
    assert not any("PRAGMA quick_check" in statement for statement in statements)


def test_ledger_audit_detects_foreign_key_violations(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("PRAGMA foreign_keys=OFF")
        db.execute(
            "INSERT INTO paper_execution_reports(order_id, report_json, created_at) "
            "VALUES(?,?,?)",
            ("orphan-fk-row", "{}", "2026-12-11T10:00:00+00:00"),
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert any(
        issue.startswith("SQLITE_FOREIGN_KEY_VIOLATION:paper_execution_reports:")
        for issue in report.issues
    )


def test_ledger_audit_detects_fill_without_parent_order(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute(
            """INSERT INTO fills(
                   fill_id, order_id, symbol, side, quantity, price, fee,
                   applied_at, sequence_id
               ) VALUES(?,?,?,?,?,?,?,?,?)""",
            ("orphan-fill", "missing-order", "SI-3.27@RTSX", "BUY", 1,
             "100", "0", "2026-12-11T00:00:00+00:00", 1),
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert "ORPHAN_FILL_ORDER:orphan-fill:missing-order" in report.issues


def test_ledger_audit_detects_orphan_realized_records(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute(
            """INSERT INTO realized_events(fill_id,symbol,realized_pnl_delta,occurred_at)
               VALUES('missing-fill','Si-3.27@RTSX','3','2026-12-10T00:00:00+00:00')"""
        )
        db.execute(
            """INSERT INTO trade_outcomes(close_fill_id,symbol,realized_pnl,closed_at)
               VALUES('missing-close','Si-3.27@RTSX','3','2026-12-10T00:00:00+00:00')"""
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert "ORPHAN_REALIZED_EVENT:missing-fill" in report.issues
    assert "ORPHAN_TRADE_OUTCOME:missing-close" in report.issues


def test_ledger_audit_detects_deleted_realized_and_completed_trade_records(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="missing-record-open", side="BUY", quantity=1, price="100", fee="0")
    apply(store, fill_id="missing-record-close", side="SELL", quantity=1, price="101", fee="0")

    with sqlite3.connect(store.database_path) as db:
        db.execute("DELETE FROM realized_events WHERE fill_id='missing-record-close'")
        db.execute("DELETE FROM trade_outcomes WHERE close_fill_id='missing-record-close'")
        db.execute("UPDATE account SET realized_pnl='0' WHERE singleton=1")

    report = store.audit_ledger()
    assert not report.consistent
    assert "MISSING_REALIZED_EVENT:missing-record-close" in report.issues
    assert "MISSING_TRADE_OUTCOME:missing-record-close" in report.issues


@pytest.mark.parametrize("slippage_ticks", ["0.5", "-1", "NaN"])
def test_ledger_audit_rejects_invalid_persisted_slippage_ticks(tmp_path, slippage_ticks):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    payload = {
        "symbol": "Si-3.27@RTSX",
        "side": "BUY",
        "requested_quantity": 1,
        "filled_quantity": 0,
        "remaining_quantity": 1,
        "status": "UNFILLED",
        "average_price": None,
        "total_fee": "0",
        "fills": [],
        "latency_ms": "0",
        "adverse_selection_ticks": "0",
        "slippage_ticks": "0",
        "reason": "NO_FILL",
    }
    import json
    store.record_order(
        order_id="slippage-audit",
        symbol="Si-3.27@RTSX",
        side="BUY",
        quantity=1,
        execution_report_json=json.dumps(payload),
    )
    payload["slippage_ticks"] = slippage_ticks
    with sqlite3.connect(store.database_path) as db:
        # Simulate out-of-band database corruption; production evidence stays immutable.
        db.execute("DROP TRIGGER IF EXISTS trg_paper_execution_reports_no_update")
        db.execute(
            "UPDATE paper_execution_reports SET report_json=? WHERE order_id=?",
            (json.dumps(payload), "slippage-audit"),
        )

    audit = store.audit_ledger()
    assert not audit.consistent
    assert "INVALID_PAPER_EXECUTION_REPORT:slippage-audit" in audit.issues


def test_ledger_audit_accepts_legacy_report_without_slippage_ticks(tmp_path):
    import json

    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    payload = {
        "symbol": "Si-3.27@RTSX",
        "side": "BUY",
        "requested_quantity": 1,
        "filled_quantity": 0,
        "remaining_quantity": 1,
        "status": "UNFILLED",
        "average_price": None,
        "total_fee": "0",
        "fills": [],
        "latency_ms": "0",
        "adverse_selection_ticks": "0",
        "reason": "NO_FILL",
    }
    store.record_order(
        order_id="legacy-slippage-audit",
        symbol="Si-3.27@RTSX",
        side="BUY",
        quantity=1,
        execution_report_json=json.dumps(payload),
    )
    assert store.audit_ledger().consistent


def test_ledger_audit_is_read_only(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="audit-read-only", side="BUY", quantity=1,
          price="100", fee="2")
    before = store.export_state()
    first = store.audit_ledger()
    second = store.audit_ledger()
    assert first.consistent and second.consistent
    assert store.export_state() == before



def test_ledger_audit_detects_completed_trade_pnl_drift(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="outcome-open", side="BUY", quantity=2, price="100", fee="2")
    apply(store, fill_id="outcome-partial", side="SELL", quantity=1, price="105", fee="1")
    apply(store, fill_id="outcome-close", side="SELL", quantity=1, price="95", fee="1")
    with sqlite3.connect(store.database_path) as db:
        db.execute(
            "UPDATE trade_outcomes SET realized_pnl='50' WHERE close_fill_id='outcome-close'"
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert any(
        issue.startswith("TRADE_OUTCOME_PNL_MISMATCH:outcome-close")
        for issue in report.issues
    )



def test_paper_ledger_rejects_unqualified_contract_identity(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperStateError, match="explicit MIC"):
        store.record_order(
            order_id="bare-contract-order", symbol="Si-3.27",
            side="BUY", quantity=1,
        )


def test_paper_ledger_rejects_fill_for_order_on_another_mic(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(
        order_id="other-mic-order", symbol="SI-3.27@OTHER",
        side="BUY", quantity=1,
    )
    with pytest.raises(FuturesPaperStateError, match="recorded order identity"):
        apply(
            store, fill_id="cross-mic-fill", order_id="other-mic-order",
            side="BUY", quantity=1, price="100",
        )
    assert store.list_positions() == ()


def test_ledger_audit_flags_legacy_position_without_mic(tmp_path):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    apply(store, fill_id="legacy-audit-fill", side="BUY", quantity=1, price="100")
    with sqlite3.connect(path) as db:
        db.execute("UPDATE positions SET symbol='SI-3.27'")
    audit = store.audit_ledger()
    assert not audit.consistent
    assert "INVALID_POSITION_CONTRACT_IDENTITY:SI-3.27" in audit.issues



def test_fill_transaction_rolls_back_every_ledger_change_on_accounting_failure(tmp_path, monkeypatch):
    import futures.portfolio_state as portfolio_state

    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(
        order_id="atomic-failure", symbol="Si-3.27@RTSX", side="BUY", quantity=2,
    )
    before = store.export_state()

    def fail_margin(*args, **kwargs):
        raise FuturesPaperStateError("injected margin calculation failure")

    monkeypatch.setattr(portfolio_state, "calculate_required_margin", fail_margin)
    with pytest.raises(FuturesPaperStateError, match="injected margin"):
        apply(
            store, fill_id="atomic-failure-fill", order_id="atomic-failure",
            side="BUY", quantity=1, price="100", fee="2",
        )

    assert store.export_state() == before
    assert store.get_position("Si-3.27@RTSX") is None
    assert store.get_order("atomic-failure").status == "NEW"
    assert store.get_order("atomic-failure").filled_quantity == 0
    assert store.audit_ledger().consistent



def test_position_cycle_identity_survives_partial_closes_and_resets_after_flat(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="cycle-open-1", side="BUY", quantity=4, price="100", fee="0")
    assert store.get_position_cycle_id("Si-3.27@RTSX") == "cycle-open-1"

    apply(store, fill_id="cycle-partial-1", side="SELL", quantity=1, price="105", fee="0")
    assert store.get_position_cycle_id("Si-3.27@RTSX") == "cycle-open-1"
    apply(store, fill_id="cycle-partial-2", side="SELL", quantity=2, price="105", fee="0")
    assert store.get_position_cycle_id("Si-3.27@RTSX") == "cycle-open-1"

    apply(store, fill_id="cycle-close", side="SELL", quantity=1, price="105", fee="0")
    assert store.get_position_cycle_id("Si-3.27@RTSX") is None


def test_position_cycle_identity_changes_on_reversal_and_survives_reopen(tmp_path):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    apply(store, fill_id="cycle-buy", side="BUY", quantity=2, price="100", fee="0")
    apply(store, fill_id="cycle-reverse", side="SELL", quantity=3, price="110", fee="0")
    assert store.get_position_cycle_id("Si-3.27@RTSX") == "cycle-reverse"

    restarted = FuturesPaperStateStore(path)
    assert restarted.get_position_cycle_id("Si-3.27@RTSX") == "cycle-reverse"
    apply(restarted, fill_id="cycle-sell-add", side="SELL", quantity=1, price="109", fee="0")
    assert restarted.get_position_cycle_id("Si-3.27@RTSX") == "cycle-reverse"


def test_fill_sequence_is_explicit_and_monotonic(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="sequence-1", side="BUY", quantity=1, price="100", fee="0")
    apply(store, fill_id="sequence-2", side="BUY", quantity=1, price="101", fee="0")
    apply(store, fill_id="sequence-3", side="SELL", quantity=1, price="102", fee="0")
    with sqlite3.connect(store.database_path) as db:
        rows = db.execute(
            "SELECT fill_id, sequence_id FROM fills ORDER BY sequence_id"
        ).fetchall()
    assert rows == [
        ("sequence-1", 1), ("sequence-2", 2), ("sequence-3", 3),
    ]



def test_fill_ledger_is_append_only(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="immutable-fill", side="BUY", quantity=1, price="100", fee="0")

    with sqlite3.connect(store.database_path) as db:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.execute("UPDATE fills SET price='101' WHERE fill_id='immutable-fill'")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.execute("DELETE FROM fills WHERE fill_id='immutable-fill'")

    assert store.audit_ledger().consistent
    assert store.get_position_cycle_id("Si-3.27@RTSX") == "immutable-fill"


@pytest.mark.parametrize("sequence_values", [(None,), (0,), (-1,)])
def test_existing_invalid_fill_sequence_fails_closed(tmp_path, sequence_values):
    path = tmp_path / "invalid-sequence.sqlite"
    with sqlite3.connect(path) as db:
        db.execute(
            """CREATE TABLE fills (
                fill_id TEXT PRIMARY KEY, order_id TEXT NOT NULL, symbol TEXT NOT NULL,
                side TEXT NOT NULL, quantity INTEGER NOT NULL, price TEXT NOT NULL,
                fee TEXT NOT NULL, applied_at TEXT NOT NULL, sequence_id INTEGER
            )"""
        )
        db.execute(
            "INSERT INTO fills VALUES(?,?,?,?,?,?,?,?,?)",
            ("bad-sequence", "order", "SI-3.27@RTSX", "BUY", 1, "100", "0",
             "2026-12-11T00:00:00+00:00", sequence_values[0]),
        )

    with pytest.raises(FuturesPaperStateError, match="sequence_id"):
        FuturesPaperStateStore(path)


def test_legacy_fill_ledger_migrates_to_explicit_sequence(tmp_path):
    path = tmp_path / "legacy-paper.sqlite"
    with sqlite3.connect(path) as db:
        db.execute(
            """CREATE TABLE fills (
                fill_id TEXT PRIMARY KEY, order_id TEXT NOT NULL, symbol TEXT NOT NULL,
                side TEXT NOT NULL, quantity INTEGER NOT NULL, price TEXT NOT NULL,
                fee TEXT NOT NULL, applied_at TEXT NOT NULL
            )"""
        )
        for fill_id in ("legacy-fill-1", "legacy-fill-2"):
            db.execute(
                "INSERT INTO fills VALUES(?,?,?,?,?,?,?,?)",
                (fill_id, fill_id, "SI-3.27@RTSX", "BUY", 1, "100", "0",
                 "2026-12-11T00:00:00+00:00"),
            )

    store = FuturesPaperStateStore(path)
    with sqlite3.connect(path) as db:
        rows = db.execute(
            "SELECT fill_id, sequence_id FROM fills ORDER BY sequence_id"
        ).fetchall()
        indexes = {
            row[1] for row in db.execute("PRAGMA index_list(fills)").fetchall()
        }
    assert rows == [("legacy-fill-1", 1), ("legacy-fill-2", 2)]
    assert "idx_fills_sequence_id" in indexes
    assert store.list_positions() == ()


@pytest.mark.parametrize("sequence_id", [None, 0, -1, 1.5])
def test_ledger_audit_detects_invalid_fill_sequence(tmp_path, sequence_id):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="sequence-audit", side="BUY", quantity=1, price="100", fee="0")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP TRIGGER trg_fills_no_update")
        db.execute(
            "UPDATE fills SET sequence_id=? WHERE fill_id=?",
            (sequence_id, "sequence-audit"),
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert "INVALID_FILL_SEQUENCE:sequence-audit" in report.issues


@pytest.mark.parametrize(
    "snapshot",
    [
        {"SI-3.27": ("BUY", 1)},
        {"SI-3.27@RTSX": ("HOLD", 1)},
        {"SI-3.27@RTSX": ("BUY", True)},
        {"SI-3.27@RTSX": ("BUY", 1.5)},
        {"SI-3.27@RTSX": ("BUY", 0)},
        {"SI-3.27@RTSX": ("BUY",)},
    ],
)
def test_reconciliation_rejects_malformed_external_positions(tmp_path, snapshot):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperStateError):
        store.reconcile(snapshot)


def test_reconciliation_rejects_duplicate_normalized_contracts(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperStateError, match="duplicate expected position"):
        store.reconcile({
            "SI-3.27@RTSX": ("BUY", 1),
            "si-3.27@rtsx": ("SELL", 1),
        })


@pytest.mark.parametrize(
    "kwargs",
    [
        {"trusted": 1, "consistent": True},
        {"trusted": True, "consistent": "yes"},
    ],
)
def test_reconciliation_audit_requires_strict_boolean_flags(tmp_path, kwargs):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperStateError, match="must be booleans"):
        store.record_reconciliation(
            source="FINAM_PAPER", trusted=kwargs["trusted"],
            consistent=kwargs["consistent"], reasons=(),
            observed_at=None,
        )


def test_reconciliation_audit_rejects_invalid_reason_payload(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with pytest.raises(FuturesPaperStateError, match="non-empty strings"):
        store.record_reconciliation(
            source="FINAM_PAPER", trusted=True, consistent=False,
            reasons=["", 42], observed_at=None,
        )

@pytest.mark.parametrize(
    ("table", "column", "key_column", "key_value"),
    [
        ("fills", "fill_id", "fill_id", "storage-open"),
        ("fills", "price", "fill_id", "storage-open"),
        ("positions", "symbol", "symbol", "SI-3.27@RTSX"),
        ("account", "realized_pnl", "singleton", 1),
        ("realized_events", "realized_pnl_delta", "fill_id", "storage-close"),
        ("paper_execution_reports", "report_json", "order_id", "storage-order"),
    ],
)
def test_ledger_audit_rejects_blob_values_in_text_columns(
    tmp_path, table, column, key_column, key_value,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="storage-open", side="BUY", quantity=2, price="100", fee="0")
    apply(store, fill_id="storage-close", side="SELL", quantity=1, price="101", fee="0")
    if table == "paper_execution_reports":
        store.record_order(
            order_id="storage-order", symbol="SI-3.27@RTSX", side="BUY", quantity=1,
        )
        with sqlite3.connect(store.database_path) as db:
            db.execute(
                "INSERT INTO paper_execution_reports(order_id,report_json,created_at) VALUES(?,?,?)",
                ("storage-order", "{}", datetime.now(timezone.utc).isoformat()),
            )
    with sqlite3.connect(store.database_path) as db:
        if table == "fills":
            db.execute("DROP TRIGGER trg_fills_no_update")
        elif table == "paper_execution_reports":
            db.execute("DROP TRIGGER trg_paper_execution_reports_no_update")
        db.execute(
            f"UPDATE {table} SET {column}=? WHERE {key_column}=?",
            (sqlite3.Binary(b"not-text"), key_value),
        )
    report = store.audit_ledger()
    assert not report.consistent
    assert any(
        issue.startswith(f"INVALID_LEDGER_STORAGE_CLASS:{table}:{column}:")
        for issue in report.issues
    )


@pytest.mark.parametrize(
    ("table", "column", "key_column", "key_value"),
    [
        ("orders", "quantity", "order_id", "strict-quantity"),
        ("reconciliation_events", "trusted", "id", 1),
    ],
)
def test_ledger_audit_rejects_non_integer_storage_values(
    tmp_path, table, column, key_column, key_value,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    if table == "orders":
        store.record_order(
            order_id="strict-quantity", symbol="SI-3.27@RTSX",
            side="BUY", quantity=2,
        )
    else:
        store.record_reconciliation(
            source="FINAM_PAPER", trusted=True, consistent=True,
            reasons=(), observed_at=None,
        )
    with sqlite3.connect(store.database_path) as db:
        db.execute("PRAGMA ignore_check_constraints=ON")
        db.execute(
            f"UPDATE {table} SET {column}=? WHERE {key_column}=?",
            (1.5, key_value),
        )
    report = store.audit_ledger()
    assert not report.consistent
    assert any(
        issue.startswith(f"INVALID_LEDGER_STORAGE_CLASS:{table}:{column}:")
        for issue in report.issues
    )


def test_ledger_audit_detects_active_position_realized_pnl_drift(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(
        store, fill_id="active-pnl-open", side="BUY",
        quantity=2, price="100", fee="2",
    )
    apply(
        store, fill_id="active-pnl-partial-close", side="SELL",
        quantity=1, price="105", fee="1",
    )
    position = store.get_position("Si-3.27@RTSX")
    assert position is not None
    assert position.realized_pnl == Decimal("3")
    assert store.audit_ledger().consistent

    with sqlite3.connect(store.database_path) as db:
        db.execute(
            "UPDATE positions SET realized_pnl='99' WHERE symbol=?",
            ("SI-3.27@RTSX",),
        )

    audit = store.audit_ledger()
    assert not audit.consistent
    assert any(
        issue.startswith("POSITION_REALIZED_PNL_MISMATCH:SI-3.27@RTSX")
        for issue in audit.issues
    )



@pytest.mark.parametrize(
    ("column", "value", "issue_prefix"),
    [
        ("average_entry_price", "101", "POSITION_AVERAGE_ENTRY_MISMATCH"),
        ("entry_fees_remaining", "99", "POSITION_ENTRY_FEES_MISMATCH"),
    ],
)
def test_ledger_audit_detects_active_position_entry_economics_drift(
    tmp_path, column, value, issue_prefix,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="entry-economics-open", side="BUY", quantity=2,
          price="100", fee="2")
    apply(store, fill_id="entry-economics-partial", side="SELL", quantity=1,
          price="105", fee="1")
    assert store.audit_ledger().consistent

    with sqlite3.connect(store.database_path) as db:
        db.execute(
            f"UPDATE positions SET {column}=? WHERE symbol=?",
            (value, "SI-3.27@RTSX"),
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert any(issue.startswith(issue_prefix + ":SI-3.27@RTSX") for issue in report.issues)



def test_ledger_audit_flags_active_position_when_entry_economics_cannot_be_replayed(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="unreplayable-entry", side="BUY", quantity=1,
          price="100", fee="0")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP TRIGGER trg_fills_no_update")
        db.execute(
            "UPDATE fills SET price='NaN' WHERE fill_id=?",
            ("unreplayable-entry",),
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert "NON_FINITE_DECIMAL:FILL_PRICE:unreplayable-entry" in report.issues
    assert "NON_FINITE_DECIMAL:ENTRY_PRICE:unreplayable-entry" in report.issues
    assert "POSITION_ENTRY_ECONOMICS_UNRECONSTRUCTABLE:SI-3.27@RTSX" in report.issues



@pytest.mark.parametrize(
    ("table", "column", "value", "issue"),
    [
        ("fills", "applied_at", "not-a-timestamp", "INVALID_TIMESTAMP:FILL_APPLIED_AT:timestamp-open"),
        ("fills", "applied_at", "2026-12-11T12:00:00", "NAIVE_TIMESTAMP:FILL_APPLIED_AT:timestamp-open"),
        ("realized_events", "occurred_at", "bad", "INVALID_TIMESTAMP:REALIZED_EVENT_AT:timestamp-close"),
        ("trade_outcomes", "closed_at", "2026-12-11T12:00:00", "NAIVE_TIMESTAMP:TRADE_OUTCOME_AT:timestamp-close"),
    ],
)
def test_ledger_audit_detects_invalid_ledger_timestamps(
    tmp_path, table, column, value, issue,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="timestamp-open", side="BUY", quantity=1, price="100", fee="0")
    apply(store, fill_id="timestamp-close", side="SELL", quantity=1, price="101", fee="0")
    with sqlite3.connect(store.database_path) as db:
        if table == "fills":
            db.execute("DROP TRIGGER trg_fills_no_update")
        db.execute(f"UPDATE {table} SET {column}=? WHERE " +
                   ("fill_id='timestamp-open'" if table == "fills" else
                    "fill_id='timestamp-close'" if table == "realized_events" else
                    "close_fill_id='timestamp-close'"), (value,))
    report = store.audit_ledger()
    assert not report.consistent
    assert issue in report.issues


def test_ledger_audit_detects_order_timestamp_regression_and_invalid_side(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(
        order_id="order-time-audit", symbol="Si-3.27@RTSX",
        side="BUY", quantity=1,
    )
    with sqlite3.connect(store.database_path) as db:
        db.execute("PRAGMA ignore_check_constraints=ON")
        db.execute(
            "UPDATE orders SET side='HOLD', created_at=?, updated_at=? WHERE order_id=?",
            ("2026-12-11T12:00:00+00:00", "2026-12-11T11:00:00+00:00", "order-time-audit"),
        )
    report = store.audit_ledger()
    assert not report.consistent
    assert "INVALID_ORDER_SIDE:order-time-audit" in report.issues
    assert "ORDER_TIMESTAMP_REGRESSION:order-time-audit" in report.issues


def test_ledger_audit_detects_corrupt_reconciliation_metadata(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    event_id = store.record_reconciliation(
        source="FINAM_PAPER", trusted=True, consistent=True,
        reasons=(), observed_at=None,
    )
    with sqlite3.connect(store.database_path) as db:
        db.execute("PRAGMA ignore_check_constraints=ON")
        db.execute(
            "UPDATE reconciliation_events SET trusted=2, reasons_json='{}' WHERE id=?",
            (event_id,),
        )
    report = store.audit_ledger()
    assert not report.consistent
    assert f"INVALID_RECONCILIATION_TRUST_FLAG:{event_id}" in report.issues
    assert f"INVALID_RECONCILIATION_REASONS:{event_id}" in report.issues


def test_ledger_audit_is_read_only_with_reconciliation_history(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_reconciliation(
        source="FINAM_PAPER", trusted=True, consistent=True,
        reasons=("OK",), observed_at=datetime.now(timezone.utc),
    )
    before = store.export_state()
    first = store.audit_ledger()
    second = store.audit_ledger()
    assert first.consistent and second.consistent
    assert store.export_state() == before

@pytest.mark.parametrize(
    ("table", "column", "issue"),
    [
        ("realized_events", "occurred_at", "REALIZED_EVENT_TIMESTAMP_MISMATCH:timestamp-close"),
        ("trade_outcomes", "closed_at", "TRADE_OUTCOME_TIMESTAMP_MISMATCH:timestamp-close"),
    ],
)
def test_ledger_audit_detects_ledger_event_timestamp_detached_from_closing_fill(
    tmp_path, table, column, issue,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    apply(store, fill_id="timestamp-open", side="BUY", quantity=1, price="100", fee="0")
    apply(store, fill_id="timestamp-close", side="SELL", quantity=1, price="101", fee="0")
    with sqlite3.connect(store.database_path) as db:
        db.execute(
            f"UPDATE {table} SET {column}=? WHERE " +
            ("fill_id=?" if table == "realized_events" else "close_fill_id=?"),
            ("2026-12-11T12:00:00+00:00", "timestamp-close"),
        )
    report = store.audit_ledger()
    assert not report.consistent
    assert issue in report.issues

@pytest.mark.parametrize(
    ("report_created_at", "order_created_at", "order_updated_at", "issue"),
    [
        ("2026-12-11T09:00:00+00:00", "2026-12-11T10:00:00+00:00",
         "2026-12-11T11:00:00+00:00", "EXECUTION_REPORT_BEFORE_ORDER:report-time"),
        ("2026-12-11T12:00:00+00:00", "2026-12-11T10:00:00+00:00",
         "2026-12-11T11:00:00+00:00", "EXECUTION_REPORT_AFTER_ORDER_UPDATE:report-time"),
    ],
)
def test_ledger_audit_checks_execution_report_timestamp_window(
    tmp_path, report_created_at, order_created_at, order_updated_at, issue,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(
        order_id="report-time", symbol="Si-3.27@RTSX", side="BUY", quantity=1,
        created_at=order_created_at,
    )
    with sqlite3.connect(store.database_path) as db:
        db.execute(
            "UPDATE orders SET updated_at=? WHERE order_id=?",
            (order_updated_at, "report-time"),
        )
        db.execute(
            "INSERT INTO paper_execution_reports(order_id, report_json, created_at) VALUES(?,?,?)",
            ("report-time", "{}", report_created_at),
        )
    report = store.audit_ledger()
    assert not report.consistent
    assert issue in report.issues


def test_ledger_audit_detects_orphan_execution_report(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("PRAGMA foreign_keys=OFF")
        db.execute(
            "INSERT INTO paper_execution_reports(order_id, report_json, created_at) VALUES(?,?,?)",
            ("missing-order", "{}", "2026-12-11T10:00:00+00:00"),
        )
    report = store.audit_ledger()
    assert not report.consistent
    assert "ORPHAN_PAPER_EXECUTION_REPORT:missing-order" in report.issues


@pytest.mark.parametrize(
    ("table", "index_name", "wrong_columns", "issue"),
    [
        ("trade_outcomes", "idx_trade_outcomes_closed_at", "symbol",
         "INVALID_TRADE_OUTCOMES_LOOKUP_INDEX"),
        ("reconciliation_events", "idx_reconciliation_events_attempted", "source",
         "INVALID_RECONCILIATION_EVENTS_LOOKUP_INDEX"),
        ("realized_events", "idx_realized_events_occurred_at", "symbol",
         "INVALID_REALIZED_EVENTS_LOOKUP_INDEX"),
    ],
)
def test_ledger_audit_validates_lookup_index_definitions(
    tmp_path, table, index_name, wrong_columns, issue,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute(f"DROP INDEX {index_name}")
        db.execute(f"CREATE INDEX {index_name} ON {table}({wrong_columns})")

    report = store.audit_ledger()
    assert not report.consistent
    assert issue in report.issues


@pytest.mark.parametrize(
    ("table", "index_name", "issue"),
    [
        ("trade_outcomes", "idx_trade_outcomes_closed_at",
         "MISSING_TRADE_OUTCOMES_LOOKUP_INDEX"),
        ("reconciliation_events", "idx_reconciliation_events_attempted",
         "MISSING_RECONCILIATION_EVENTS_LOOKUP_INDEX"),
        ("realized_events", "idx_realized_events_occurred_at",
         "MISSING_REALIZED_EVENTS_LOOKUP_INDEX"),
    ],
)
def test_ledger_audit_requires_lookup_indexes(tmp_path, table, index_name, issue):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute(f"DROP INDEX {index_name}")

    report = store.audit_ledger()
    assert not report.consistent
    assert issue in report.issues



def test_ledger_audit_detects_missing_exit_sidecar_column_without_sqlite_error(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.executescript("""
            CREATE TABLE futures_paper_exit_state (
                symbol TEXT PRIMARY KEY, payload_json TEXT NOT NULL,
                updated_at TEXT NOT NULL, state_version INTEGER NOT NULL
                    CHECK(state_version > 0)
            );
            CREATE TABLE futures_paper_exit_outcomes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL, payload_json TEXT NOT NULL
            );
        """)

    report = store.audit_ledger()
    assert not report.consistent
    assert "MISSING_EXIT_SIDECAR_COLUMN:futures_paper_exit_outcomes:created_at" in report.issues


def test_ledger_audit_detects_missing_exit_state_version_check(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.executescript("""
            CREATE TABLE futures_paper_exit_state (
                symbol TEXT PRIMARY KEY, payload_json TEXT NOT NULL,
                updated_at TEXT NOT NULL, state_version INTEGER NOT NULL
            );
            CREATE TABLE futures_paper_exit_outcomes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL, payload_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
        """)

    report = store.audit_ledger()
    assert not report.consistent
    assert "MISSING_EXIT_STATE_VERSION_CHECK" in report.issues


@pytest.mark.parametrize(
    ("table", "replacement_sql", "issue_fragment"),
    [
        (
            "positions",
            """CREATE TABLE positions (
                symbol TEXT PRIMARY KEY, side TEXT NOT NULL,
                quantity INTEGER NOT NULL, average_entry_price TEXT NOT NULL,
                entry_fees_remaining TEXT NOT NULL, realized_pnl TEXT NOT NULL,
                margin_reserved TEXT NOT NULL, updated_at TEXT NOT NULL
            )""",
            "MISSING_LEDGER_CHECK:positions:check(side in ('buy','sell'))",
        ),
        (
            "reconciliation_events",
            """CREATE TABLE reconciliation_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                attempted_at TEXT NOT NULL, source TEXT NOT NULL, observed_at TEXT,
                trusted INTEGER NOT NULL, consistent INTEGER NOT NULL,
                reasons_json TEXT NOT NULL
            )""",
            "MISSING_LEDGER_CHECK:reconciliation_events:check(trusted in (0,1))",
        ),
    ],
)
def test_ledger_audit_detects_removed_safety_check_constraints(
    tmp_path, table, replacement_sql, issue_fragment,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute(f"DROP TABLE {table}")
        db.execute(replacement_sql)

    report = store.audit_ledger()
    assert not report.consistent
    assert issue_fragment in report.issues


@pytest.mark.parametrize(
    ("replacement_sql", "expected_issue"),
    [
        (
            """CREATE TABLE account (
                singleton TEXT PRIMARY KEY CHECK(singleton = 1),
                realized_pnl TEXT NOT NULL, fees_total TEXT NOT NULL
            )""",
            "INVALID_LEDGER_COLUMN_AFFINITY:account:singleton:expected=INTEGER:actual=TEXT",
        ),
        (
            """CREATE TABLE account (
                singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                realized_pnl REAL NOT NULL, fees_total TEXT NOT NULL
            )""",
            "INVALID_LEDGER_COLUMN_AFFINITY:account:realized_pnl:expected=TEXT:actual=REAL",
        ),
    ],
)
def test_ledger_audit_rejects_wrong_core_column_affinity(
    tmp_path, replacement_sql, expected_issue,
):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP TABLE account")
        db.execute(replacement_sql)
        db.execute(
            "INSERT INTO account(singleton, realized_pnl, fees_total) VALUES(1, '0', '0')"
        )

    report = store.audit_ledger()
    assert not report.consistent
    assert expected_issue in report.issues


def test_ledger_audit_rejects_wrong_exit_sidecar_column_affinity(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.executescript("""
            CREATE TABLE futures_paper_exit_state (
                symbol TEXT PRIMARY KEY, payload_json TEXT NOT NULL,
                updated_at TEXT NOT NULL, state_version TEXT NOT NULL
                    CHECK(state_version > 0)
            );
            CREATE TABLE futures_paper_exit_outcomes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL, payload_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
        """)

    report = store.audit_ledger()
    assert not report.consistent
    assert (
        "INVALID_EXIT_SIDECAR_COLUMN_AFFINITY:"
        "futures_paper_exit_state:state_version:expected=INTEGER:actual=TEXT"
    ) in report.issues


def test_missing_account_row_fails_atomically_without_undefined_name_error(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DELETE FROM account WHERE singleton=1")

    with pytest.raises(FuturesPaperStateError, match="account ledger row is missing or duplicated"):
        apply(store, fill_id="orphan-fill", side="BUY", quantity=1, price="100", fee="1")

    assert store.list_positions() == ()
    with sqlite3.connect(store.database_path) as db:
        assert db.execute("SELECT COUNT(*) FROM fills").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM realized_events").fetchone()[0] == 0


def test_duplicate_fill_is_idempotent_across_decimal_string_scales(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    first = apply(
        store, fill_id="scale-stable-fill", side="BUY", quantity=1,
        price="100", fee="1",
    )
    duplicate = apply(
        store, fill_id="scale-stable-fill", side="BUY", quantity=1,
        price="100.00", fee="1.000",
    )
    assert not first.duplicate
    assert duplicate.duplicate
    assert duplicate.position.quantity == 1
    assert duplicate.position.average_entry_price == Decimal("100")
    assert store.portfolio_totals()["fees_total"] == Decimal("1")


def test_portfolio_totals_and_export_fail_with_domain_error_when_account_is_missing(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DELETE FROM account WHERE singleton=1")

    with pytest.raises(FuturesPaperStateError, match="account ledger row is missing or duplicated"):
        store.portfolio_totals()
    with pytest.raises(FuturesPaperStateError, match="account ledger row is missing or duplicated"):
        store.export_state()



def test_session_risk_stats_uses_one_snapshot_during_concurrent_close(tmp_path, monkeypatch):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    writer = FuturesPaperStateStore(path)
    start = datetime.now(timezone.utc) - timedelta(minutes=5)
    end = datetime.now(timezone.utc) + timedelta(minutes=5)
    interleaving = {"triggered": False}

    def commit_losing_trade():
        apply(writer, fill_id="snapshot-risk-open", side="BUY", quantity=1,
              price="100", fee="0")
        apply(writer, fill_id="snapshot-risk-close", side="SELL", quantity=1,
              price="99", fee="0")
        interleaving["triggered"] = True

    original_connect = store._connect
    monkeypatch.setattr(
        store,
        "_connect",
        lambda: _InterleavingConnection(
            original_connect(), "FROM trade_outcomes", commit_losing_trade,
        ),
    )

    snapshot = store.session_risk_stats(session_start=start, session_end=end)
    assert interleaving["triggered"] is True
    # The close committed between the two SELECTs, but both values must still
    # describe the same pre-close snapshot rather than a mixed state.
    assert snapshot.realized_pnl == Decimal("0")
    assert snapshot.completed_trades == 0
    assert snapshot.consecutive_losses == 0

    current = writer.session_risk_stats(session_start=start, session_end=end)
    assert current.realized_pnl == Decimal("-1")
    assert current.completed_trades == 1
    assert current.consecutive_losses == 1


def test_position_cycle_id_uses_one_snapshot_during_concurrent_add(tmp_path, monkeypatch):
    path = tmp_path / "paper.sqlite"
    store = FuturesPaperStateStore(path)
    writer = FuturesPaperStateStore(path)
    apply(writer, fill_id="snapshot-cycle-open", side="BUY", quantity=1,
          price="100", fee="0")
    interleaving = {"triggered": False}

    def add_same_side_fill():
        apply(writer, fill_id="snapshot-cycle-add", side="BUY", quantity=1,
              price="101", fee="0")
        interleaving["triggered"] = True

    original_connect = store._connect
    monkeypatch.setattr(
        store,
        "_connect",
        lambda: _InterleavingConnection(
            original_connect(), "FROM fills WHERE symbol", add_same_side_fill,
        ),
    )

    position, cycle_id = store.get_position_and_cycle_id("SI-3.27@RTSX")
    assert interleaving["triggered"] is True
    assert position is not None
    assert position.quantity == 1
    assert cycle_id == "snapshot-cycle-open"
    assert writer.get_position("SI-3.27@RTSX").quantity == 2
    # The legacy helper must keep returning the same cycle identifier.
    assert writer.get_position_cycle_id("SI-3.27@RTSX") == "snapshot-cycle-open"


def test_read_portfolio_snapshot_keeps_positions_and_session_risk_together(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    start = datetime.now(timezone.utc) - timedelta(minutes=5)
    end = datetime.now(timezone.utc) + timedelta(minutes=5)

    apply(store, fill_id="snapshot-open", side="BUY", quantity=2,
          price="100", fee="2")
    apply(store, fill_id="snapshot-partial-close", side="SELL", quantity=1,
          price="105", fee="1")

    snapshot = store.read_portfolio_snapshot(
        session_start=start,
        session_end=end,
    )
    assert snapshot.realized_pnl == Decimal("3")
    assert snapshot.fees_total == Decimal("3")
    assert snapshot.margin_reserved == Decimal("12000")
    assert len(snapshot.positions) == 1
    assert snapshot.positions[0].quantity == 1
    assert snapshot.session_risk_stats is not None
    assert snapshot.session_risk_stats.realized_pnl == Decimal("3")
    assert snapshot.session_risk_stats.completed_trades == 0
    assert snapshot.session_risk_stats.consecutive_losses == 0


def test_completed_trade_pnl_lookup_is_scoped_to_the_closing_order(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    si = make_spec()
    br = make_spec(symbol="BR-3.27@RTSX")

    apply(store, fill_id="si-open", side="BUY", quantity=1, price="100",
          fee="0", order_id="si-open-order")
    apply(store, fill_id="si-close", side="SELL", quantity=1, price="105",
          fee="1", order_id="si-close-order")
    store.record_order(
        order_id="br-open-order", symbol=br.symbol, side="BUY", quantity=1,
    )
    store.record_order(
        order_id="br-open-order", symbol=br.symbol, side="BUY", quantity=1,
    )
    store.apply_fill(
        spec=br, fill_id="br-open", order_id="br-open-order",
        side="BUY", quantity=1, price="100", fee="0",
    )
    store.record_order(
        order_id="br-close-order", symbol=br.symbol, side="SELL", quantity=1,
    )
    store.apply_fill(
        spec=br, fill_id="br-close", order_id="br-close-order",
        side="SELL", quantity=1, price="90", fee="0",
    )

    assert store.completed_trade_pnl_for_order("si-close-order", si.symbol) == Decimal("4")
    assert store.completed_trade_pnl_for_order("br-close-order", br.symbol) == Decimal("-10")
    with pytest.raises(FuturesPaperStateError, match="exactly one completed trade cycle"):
        store.completed_trade_pnl_for_order("si-open-order", si.symbol)
    with pytest.raises(FuturesPaperStateError, match="exactly one completed trade cycle"):
        store.completed_trade_pnl_for_order("si-close-order", br.symbol)


def test_ledger_audit_requires_fill_order_lookup_index(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP INDEX idx_fills_order_id")

    report = store.audit_ledger()
    assert not report.consistent
    assert "MISSING_FILLS_ORDER_LOOKUP_INDEX" in report.issues


def test_ledger_audit_rejects_misconfigured_fill_order_lookup_index(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with sqlite3.connect(store.database_path) as db:
        db.execute("DROP INDEX idx_fills_order_id")
        db.execute("CREATE INDEX idx_fills_order_id ON fills(symbol)")

    report = store.audit_ledger()
    assert not report.consistent
    assert "INVALID_FILLS_ORDER_LOOKUP_INDEX" in report.issues


def test_strict_ledger_audit_requires_an_execution_report_for_every_order(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    store.record_order(
        order_id="order-without-report", symbol="Si-3.27@RTSX",
        side="BUY", quantity=1,
    )

    # Low-level ledger inspection remains backward compatible for fixtures and
    # diagnostic tools that intentionally construct individual fills.
    assert store.audit_ledger().consistent

    strict = store.audit_ledger(
        require_execution_reports=True, require_fee_breakdown=True,
    )
    assert not strict.consistent
    assert "MISSING_PAPER_EXECUTION_REPORT:order-without-report" in strict.issues


def test_account_aggregates_interleaved_fills_across_contracts_after_restart(tmp_path):
    path = tmp_path / "multi-contract-paper.sqlite"
    store = FuturesPaperStateStore(path)
    si = make_spec(symbol="Si-3.27@RTSX")
    ri = make_spec(symbol="Ri-3.27@RTSX")

    def commit(spec, order_id, side, quantity, price, fee):
        store.record_order(
            order_id=order_id, symbol=spec.symbol, side=side, quantity=quantity,
        )
        return store.apply_fill(
            spec=spec, fill_id=f"{order_id}:fill", order_id=order_id,
            side=side, quantity=quantity, price=price, fee=fee,
        )

    commit(si, "si-open", "BUY", 2, "100", "2")
    commit(ri, "ri-open", "BUY", 1, "200", "1")
    first_si_exit = commit(si, "si-close-one", "SELL", 1, "103", "0.5")
    assert first_si_exit.realized_pnl_delta == Decimal("1.5")
    assert first_si_exit.position.quantity == 1

    ri_exit = commit(ri, "ri-close", "SELL", 1, "197", "0.5")
    assert ri_exit.realized_pnl_delta == Decimal("-4.5")
    assert ri_exit.position is None

    last_si_exit = commit(si, "si-close-two", "SELL", 1, "101", "0.5")
    assert last_si_exit.realized_pnl_delta == Decimal("-0.5")
    assert last_si_exit.position is None

    expected_totals = {
        "realized_pnl": Decimal("-3.5"),
        "fees_total": Decimal("4.5"),
        "margin_reserved": Decimal("0"),
    }
    assert store.portfolio_totals() == expected_totals
    assert store.completed_trade_totals() == {
        "count": 2, "realized_pnl": Decimal("-3.5"),
    }
    assert store.completed_trade_pnl_for_order("si-close-two", si.symbol) == Decimal("1")
    assert store.completed_trade_pnl_for_order("ri-close", ri.symbol) == Decimal("-4.5")
    assert store.audit_ledger().consistent

    restarted = FuturesPaperStateStore(path)
    assert restarted.portfolio_totals() == expected_totals
    assert restarted.completed_trade_totals() == {
        "count": 2, "realized_pnl": Decimal("-3.5"),
    }
    assert restarted.get_position(si.symbol) is None
    assert restarted.get_position(ri.symbol) is None
    assert restarted.audit_ledger().consistent

def test_portfolio_snapshot_keeps_account_and_positions_before_concurrent_close(tmp_path, monkeypatch):
    path = tmp_path / "portfolio-snapshot.sqlite"
    reader = FuturesPaperStateStore(path)
    writer = FuturesPaperStateStore(path)
    apply(reader, fill_id="snapshot-concurrent-open", side="BUY", quantity=1,
          price="100", fee="1")
    start = datetime.now(timezone.utc) - timedelta(minutes=1)
    end = datetime.now(timezone.utc) + timedelta(minutes=1)
    interleaving = {"triggered": False}

    def commit_close():
        apply(writer, fill_id="snapshot-concurrent-close", side="SELL",
              quantity=1, price="105", fee="1")
        interleaving["triggered"] = True

    original_connect = reader._connect
    monkeypatch.setattr(
        reader,
        "_connect",
        lambda: _InterleavingConnection(
            original_connect(), "FROM account", commit_close,
        ),
    )

    snapshot = reader.read_portfolio_snapshot(
        session_start=start,
        session_end=end,
    )
    assert interleaving["triggered"] is True
    # Account and positions must describe the same pre-close SQLite snapshot.
    assert snapshot.realized_pnl == Decimal("0")
    assert snapshot.fees_total == Decimal("1")
    assert len(snapshot.positions) == 1
    assert snapshot.positions[0].quantity == 1
    assert snapshot.session_risk_stats.realized_pnl == Decimal("0")
    assert snapshot.session_risk_stats.completed_trades == 0

    current = writer.read_portfolio_snapshot()
    assert current.realized_pnl == Decimal("3")
    assert current.fees_total == Decimal("2")
    assert current.positions == ()


def test_export_state_keeps_account_positions_and_orders_in_one_snapshot(tmp_path, monkeypatch):
    path = tmp_path / "export-snapshot.sqlite"
    reader = FuturesPaperStateStore(path)
    writer = FuturesPaperStateStore(path)
    apply(reader, fill_id="export-concurrent-open", side="BUY", quantity=1,
          price="100", fee="1", order_id="export-open-order")
    interleaving = {"triggered": False}

    def commit_close():
        apply(writer, fill_id="export-concurrent-close", side="SELL",
              quantity=1, price="105", fee="1", order_id="export-close-order")
        interleaving["triggered"] = True

    original_connect = reader._connect
    monkeypatch.setattr(
        reader,
        "_connect",
        lambda: _InterleavingConnection(
            original_connect(), "FROM account", commit_close,
        ),
    )

    exported = reader.export_state()
    assert interleaving["triggered"] is True
    # The export must not mix the pre-close account with post-close positions/orders.
    assert exported["totals"] == {
        "realized_pnl": "0",
        "fees_total": "1",
        "margin_reserved": "12000",
    }
    assert len(exported["positions"]) == 1
    assert exported["positions"][0]["quantity"] == 1
    assert [order["order_id"] for order in exported["orders"]] == [
        "export-open-order",
    ]

    current = writer.export_state()
    assert current["totals"] == {
        "realized_pnl": "3",
        "fees_total": "2",
        "margin_reserved": "0",
    }
    assert current["positions"] == []
    assert {order["order_id"] for order in current["orders"]} == {
        "export-open-order", "export-close-order",
    }



def test_session_risk_state_survives_restart_and_rolls_over_by_exchange_window(
    tmp_path, monkeypatch,
):
    import futures.portfolio_state as portfolio_state_module

    path = tmp_path / "paper.sqlite"
    day_one = datetime(2026, 12, 21, 10, tzinfo=timezone.utc)
    day_two = datetime(2026, 12, 22, 10, tzinfo=timezone.utc)
    day_three = datetime(2026, 12, 23, 10, tzinfo=timezone.utc)
    store = FuturesPaperStateStore(path)

    monkeypatch.setattr(
        portfolio_state_module, "_now_iso", lambda: day_one.isoformat(),
    )
    apply(store, fill_id="day-one-open", side="BUY", quantity=1,
          price="100", fee="0")
    apply(store, fill_id="day-one-loss", side="SELL", quantity=1,
          price="99", fee="0")

    day_one_stats = store.session_risk_stats(
        session_start=day_one.replace(hour=0),
        session_end=day_two.replace(hour=0),
    )
    assert day_one_stats.realized_pnl == Decimal("-1")
    assert day_one_stats.completed_trades == 1
    assert day_one_stats.consecutive_losses == 1

    # Restart must reconstruct risk state from the durable ledger, not process memory.
    restarted = FuturesPaperStateStore(path)
    assert restarted.session_risk_stats(
        session_start=day_one.replace(hour=0),
        session_end=day_two.replace(hour=0),
    ) == day_one_stats

    monkeypatch.setattr(
        portfolio_state_module, "_now_iso", lambda: day_two.isoformat(),
    )
    apply(restarted, fill_id="day-two-open", side="BUY", quantity=1,
          price="100", fee="0")
    apply(restarted, fill_id="day-two-loss", side="SELL", quantity=1,
          price="98", fee="0")

    # A new exchange session starts a fresh daily loss/streak window, while the
    # previous session remains immutable and queryable after another restart.
    assert restarted.session_risk_stats(
        session_start=day_one.replace(hour=0),
        session_end=day_two.replace(hour=0),
    ) == day_one_stats
    day_two_stats = restarted.session_risk_stats(
        session_start=day_two.replace(hour=0),
        session_end=day_three.replace(hour=0),
    )
    assert day_two_stats.realized_pnl == Decimal("-2")
    assert day_two_stats.completed_trades == 1
    assert day_two_stats.consecutive_losses == 1

    final_store = FuturesPaperStateStore(path)
    assert final_store.session_risk_stats(
        session_start=day_two.replace(hour=0),
        session_end=day_three.replace(hour=0),
    ) == day_two_stats
    assert final_store.portfolio_totals()["realized_pnl"] == Decimal("-3")
    assert final_store.audit_ledger().consistent
