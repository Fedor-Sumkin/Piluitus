from datetime import datetime, timedelta, timezone

import pytest

from futures.portfolio_state import FuturesPaperStateStore
from futures.reconciliation import (
    ExternalOrder, ExternalPosition, FuturesAccountSnapshot,
    reconcile_futures_account,
)


def snapshot(*, positions=(), orders=(), complete=True, observed_at=None, reasons=()):
    return FuturesAccountSnapshot(
        source="FINAM_READ_ONLY_ADAPTER",
        observed_at=observed_at or datetime.now(timezone.utc),
        complete=complete,
        positions=tuple(positions),
        orders=tuple(orders),
        reasons=tuple(reasons),
    )


def test_empty_complete_snapshot_matches_empty_local_state(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = reconcile_futures_account(store=store, snapshot=snapshot(),
                                       now=datetime.now(timezone.utc))
    assert result.consistent and result.trusted and not result.reasons


def test_position_mismatch_blocks_reconciliation(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = reconcile_futures_account(
        store=store,
        snapshot=snapshot(positions=[ExternalPosition("Si-3.27@RTSX", "BUY", 1)]),
        now=datetime.now(timezone.utc),
    )
    assert not result.consistent
    assert any(reason.startswith("POSITION_MISMATCH:") for reason in result.reasons)


def test_incomplete_or_stale_snapshot_is_not_trusted(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    now = datetime.now(timezone.utc)
    incomplete = reconcile_futures_account(
        store=store, snapshot=snapshot(complete=False), now=now)
    stale = reconcile_futures_account(
        store=store, snapshot=snapshot(observed_at=now - timedelta(seconds=30)),
        now=now, max_snapshot_age_seconds=5,
    )
    assert not incomplete.trusted
    assert "SNAPSHOT_INCOMPLETE" in incomplete.reasons
    assert not stale.trusted
    assert "SNAPSHOT_STALE" in stale.reasons


@pytest.mark.parametrize("symbol", ["Si-3.27", "@RTSX", "Si-3.27@", "Si-3.27@RTSX@OTHER", "Si 3.27@RTSX"])
def test_external_position_without_unambiguous_mic_is_untrusted(tmp_path, symbol):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = reconcile_futures_account(
        store=store,
        snapshot=snapshot(positions=[ExternalPosition(symbol, "BUY", 1)]),
        now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert not result.consistent
    assert "SNAPSHOT_INVALID:contract symbol must include an explicit MIC" in result.reasons


def test_external_order_without_explicit_mic_is_untrusted(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = reconcile_futures_account(
        store=store,
        snapshot=snapshot(orders=[
            ExternalOrder("broker-1", "Si-3.27", "BUY", 1, 0, "WORKING")
        ]),
        now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert not result.consistent
    assert "SNAPSHOT_INVALID:contract symbol must include an explicit MIC" in result.reasons


def test_duplicate_external_position_is_invalid_and_untrusted(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = reconcile_futures_account(
        store=store,
        snapshot=snapshot(positions=[
            ExternalPosition("Si-3.27@RTSX", "BUY", 1),
            ExternalPosition("Si-3.27@RTSX", "BUY", 1),
        ]),
        now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert any(reason.startswith("SNAPSHOT_INVALID:") for reason in result.reasons)


def test_orphan_external_order_is_detected(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = reconcile_futures_account(
        store=store,
        snapshot=snapshot(orders=[
            ExternalOrder("broker-1", "Si-3.27@RTSX", "BUY", 1, 0, "WORKING")
        ]),
        now=datetime.now(timezone.utc),
    )
    assert not result.consistent
    assert "EXTERNAL_ORPHAN_ORDER:broker-1" in result.reasons


def test_adapter_diagnostics_are_preserved_and_make_snapshot_untrusted(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = reconcile_futures_account(
        store=store,
        snapshot=snapshot(
            complete=False,
            reasons=("ACCOUNT_POSITIONS_MISSING", "ORDER_STATUS_UNSUPPORTED:UNKNOWN"),
        ),
        now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert not result.consistent
    assert "ACCOUNT_POSITIONS_MISSING" in result.reasons
    assert "ORDER_STATUS_UNSUPPORTED:UNKNOWN" in result.reasons
    assert "SNAPSHOT_INCOMPLETE" in result.reasons


@pytest.mark.parametrize("status", ["UNKNOWN", "", "PENDING"])
def test_unsupported_external_order_status_is_untrusted(tmp_path, status):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = reconcile_futures_account(
        store=store,
        snapshot=snapshot(orders=[
            ExternalOrder("broker-1", "Si-3.27@RTSX", "BUY", 1, 0, status)
        ]),
        now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert any(reason.startswith("SNAPSHOT_INVALID:unsupported external order status")
               for reason in result.reasons)


@pytest.mark.parametrize("age_limit", [-1, float("nan"), float("inf"), True])
def test_invalid_snapshot_age_limit_fails_closed(tmp_path, age_limit):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = reconcile_futures_account(
        store=store,
        snapshot=snapshot(),
        now=datetime.now(timezone.utc),
        max_snapshot_age_seconds=age_limit,
    )
    assert not result.trusted
    assert "SNAPSHOT_INVALID:MAX_AGE_LIMIT" in result.reasons


def test_future_snapshot_is_untrusted(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    now = datetime.now(timezone.utc)
    result = reconcile_futures_account(
        store=store,
        snapshot=snapshot(observed_at=now + timedelta(seconds=5)),
        now=now,
    )
    assert not result.trusted
    assert "SNAPSHOT_FROM_FUTURE" in result.reasons


def test_expected_account_identity_must_match_snapshot_scope(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    now = datetime.now(timezone.utc)
    matching = FuturesAccountSnapshot(
        source="FINAM_READ_ONLY", observed_at=now, complete=True,
        positions=(), orders=(), account_id="DEMO-1001",
    )
    accepted = reconcile_futures_account(
        store=store, snapshot=matching, now=now,
        expected_account_id="DEMO-1001",
    )
    assert accepted.trusted and accepted.consistent

    mismatched = reconcile_futures_account(
        store=store, snapshot=matching, now=now,
        expected_account_id="DEMO-OTHER",
    )
    assert not mismatched.trusted and not mismatched.consistent
    assert "SNAPSHOT_ACCOUNT_ID_MISMATCH" in mismatched.reasons


def test_expected_account_identity_rejects_unscoped_legacy_snapshot(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    now = datetime.now(timezone.utc)
    legacy = snapshot()
    result = reconcile_futures_account(
        store=store, snapshot=legacy, now=now,
        expected_account_id="DEMO-1001",
    )
    assert not result.trusted and not result.consistent
    assert "SNAPSHOT_ACCOUNT_ID_MISSING" in result.reasons


def test_expected_account_identity_rejects_empty_expected_id(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    now = datetime.now(timezone.utc)
    result = reconcile_futures_account(
        store=store,
        snapshot=FuturesAccountSnapshot(
            source="FINAM_READ_ONLY", observed_at=now, complete=True,
            positions=(), orders=(), account_id="DEMO-1001",
        ),
        now=now, expected_account_id=" ",
    )
    assert not result.trusted and not result.consistent
    assert "ACCOUNT_ID_EXPECTED_MISSING" in result.reasons




def test_duplicate_external_order_id_is_invalid_and_untrusted(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    duplicate = ExternalOrder("broker-dup", "Si-3.27@RTSX", "BUY", 1, 0, "WORKING")
    result = reconcile_futures_account(
        store=store,
        snapshot=snapshot(orders=[duplicate, duplicate]),
        now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert any(reason.startswith("SNAPSHOT_INVALID:duplicate external order")
               for reason in result.reasons)


def test_malformed_snapshot_collections_fail_closed_without_raising(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    malformed = FuturesAccountSnapshot(
        source="FINAM_READ_ONLY",
        observed_at=datetime.now(timezone.utc),
        complete=True,
        positions=None,
        orders=(),
    )
    result = reconcile_futures_account(
        store=store, snapshot=malformed, now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert not result.consistent
    assert "SNAPSHOT_INVALID:POSITIONS_COLLECTION" in result.reasons


@pytest.mark.parametrize("complete", ["true", 1, None])
def test_non_boolean_snapshot_complete_flag_is_untrusted(tmp_path, complete):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    malformed = FuturesAccountSnapshot(
        source="FINAM_READ_ONLY",
        observed_at=datetime.now(timezone.utc),
        complete=complete,
        positions=(),
        orders=(),
    )
    result = reconcile_futures_account(
        store=store, snapshot=malformed, now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert not result.consistent
    assert "SNAPSHOT_INVALID:COMPLETE_FLAG" in result.reasons


def test_malformed_snapshot_record_is_invalid_and_untrusted(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    malformed = FuturesAccountSnapshot(
        source="FINAM_READ_ONLY",
        observed_at=datetime.now(timezone.utc),
        complete=True,
        positions=(None,),
        orders=(),
    )
    result = reconcile_futures_account(
        store=store, snapshot=malformed, now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert not result.consistent
    assert "SNAPSHOT_INVALID:invalid external position record" in result.reasons



@pytest.mark.parametrize("reasons", ["", None, "malformed"])
def test_malformed_snapshot_reason_container_is_untrusted(tmp_path, reasons):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    malformed = FuturesAccountSnapshot(
        source="FINAM_READ_ONLY",
        observed_at=datetime.now(timezone.utc),
        complete=True,
        positions=(),
        orders=(),
        reasons=reasons,
    )
    result = reconcile_futures_account(
        store=store, snapshot=malformed, now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert not result.consistent
    assert "SNAPSHOT_INVALID:REASONS_COLLECTION" in result.reasons



def test_incomplete_snapshot_does_not_report_false_local_position_missing_at_broker(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with store._connect() as db:
        db.execute(
            """INSERT INTO positions
               (symbol, side, quantity, average_entry_price, entry_fees_remaining,
                realized_pnl, margin_reserved, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            ("Si-3.27@RTSX@RTSX", "BUY", 1, "100", "0", "0", "12000", "2026-12-10T00:00:00+00:00"),
        )

    incomplete = snapshot(
        complete=False,
        positions=(),
        reasons=("ORDER_STATUS_UNSUPPORTED:UNKNOWN",),
    )
    result = reconcile_futures_account(
        store=store, snapshot=incomplete, now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert not result.consistent
    assert "SNAPSHOT_INCOMPLETE" in result.reasons
    assert not any(reason.startswith("POSITION_MISMATCH:") for reason in result.reasons)


def test_invalid_snapshot_collection_does_not_compare_empty_fallback_with_local_state(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    with store._connect() as db:
        db.execute(
            """INSERT INTO positions
               (symbol, side, quantity, average_entry_price, entry_fees_remaining,
                realized_pnl, margin_reserved, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            ("Si-3.27@RTSX@RTSX", "BUY", 1, "100", "0", "0", "12000", "2026-12-10T00:00:00+00:00"),
        )

    malformed = FuturesAccountSnapshot(
        source="FINAM_READ_ONLY",
        observed_at=datetime.now(timezone.utc),
        complete=True,
        positions=None,
        orders=(),
    )
    result = reconcile_futures_account(
        store=store, snapshot=malformed, now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert "SNAPSHOT_INVALID:POSITIONS_COLLECTION" in result.reasons
    assert not any(reason.startswith("POSITION_MISMATCH:") for reason in result.reasons)


def test_non_snapshot_input_fails_closed_without_raising(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "paper.sqlite")
    result = reconcile_futures_account(
        store=store, snapshot=None, now=datetime.now(timezone.utc),
    )
    assert not result.trusted
    assert not result.consistent
    assert result.reasons == ("SNAPSHOT_INVALID:SNAPSHOT_TYPE",)
