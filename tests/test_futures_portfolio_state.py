from datetime import datetime, timedelta, timezone
from decimal import Decimal
import sqlite3

import pytest

from futures.contracts import FuturesContractSpec
from futures.paper_state import FuturesPaperStateError
from futures.portfolio_state import FuturesPaperStateStore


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


def apply(store, *, fill_id, side, quantity, price, fee="1", order_id="order-1"):
    return store.apply_fill(
        spec=make_spec(), fill_id=fill_id, order_id=order_id, side=side,
        quantity=quantity, price=price, fee=fee,
    )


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

    closed = apply(store, fill_id="f3", side="SELL", quantity=1, price="95", fee="1")
    assert closed.position is None
    assert closed.realized_pnl_delta == Decimal("-7")
    assert store.portfolio_totals()["realized_pnl"] == Decimal("-4")
    assert store.portfolio_totals()["margin_reserved"] == Decimal("0")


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
    apply(first, fill_id="f1", side="BUY", quantity=2, price="100", fee="0")
    first.record_order(order_id="o1", symbol="Si-3.27@RTSX", side="BUY", quantity=2)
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
    result = store.reconcile({"SI-3.27@RTSX": ("SELL", 1), "OTHER": ("BUY", 2)})
    assert not result.consistent
    assert len(result.issues) == 2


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
