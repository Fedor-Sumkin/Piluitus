from datetime import datetime, timezone

from futures.portfolio_state import FuturesPaperStateStore


def test_reconciliation_audit_history_persists_metadata_only(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "futures.sqlite3")
    attempted = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
    observed = datetime(2026, 12, 8, 9, 59, 59, tzinfo=timezone.utc)

    event_id = store.record_reconciliation(
        source="FINAM_READ_ONLY",
        trusted=True,
        consistent=False,
        reasons=("POSITION_MISMATCH:Si-3.27",),
        observed_at=observed,
        attempted_at=attempted,
    )

    reopened = FuturesPaperStateStore(tmp_path / "futures.sqlite3")
    history = reopened.reconciliation_history(limit=10)
    assert len(history) == 1
    assert history[0]["id"] == event_id
    assert history[0]["source"] == "FINAM_READ_ONLY"
    assert history[0]["trusted"] is True
    assert history[0]["consistent"] is False
    assert history[0]["reasons"] == ("POSITION_MISMATCH:Si-3.27",)
    assert "account_payload" not in history[0]


def test_reconciliation_audit_rejects_naive_timestamps(tmp_path):
    store = FuturesPaperStateStore(tmp_path / "futures.sqlite3")
    try:
        store.record_reconciliation(
            source="FINAM_READ_ONLY",
            trusted=False,
            consistent=False,
            reasons=("SNAPSHOT_TIMEZONE_MISSING",),
            observed_at=None,
            attempted_at=datetime(2026, 12, 8, 10, 0),
        )
    except ValueError as exc:
        assert "timezone-aware" in str(exc)
    else:
        raise AssertionError("naive timestamps must be rejected")
