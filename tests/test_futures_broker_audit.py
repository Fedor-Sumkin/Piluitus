from datetime import datetime, timezone

import pytest

from futures.broker_audit import FuturesBrokerAuditError, FuturesBrokerAuditStore


def test_audit_history_persists_metadata_across_store_instances(tmp_path):
    path = tmp_path / "broker-audit.sqlite"
    first = FuturesBrokerAuditStore(path)
    event_id = first.record_observation(
        status="INCOMPLETE",
        complete=False,
        positions_count=2,
        orders_count=1,
        reasons=("ORDER_STATUS_UNSUPPORTED:77",),
        observed_at=datetime.now(timezone.utc),
    )

    restored = FuturesBrokerAuditStore(path)
    rows = restored.history()
    assert len(rows) == 1
    assert rows[0]["id"] == event_id
    assert rows[0]["status"] == "INCOMPLETE"
    assert rows[0]["complete"] is False
    assert rows[0]["positions_count"] == 2
    assert rows[0]["orders_count"] == 1
    assert rows[0]["reasons"] == ("ORDER_STATUS_UNSUPPORTED:77",)


def test_audit_rejects_naive_timestamps_and_invalid_counts(tmp_path):
    store = FuturesBrokerAuditStore(tmp_path / "audit.sqlite")
    with pytest.raises(FuturesBrokerAuditError, match="timezone-aware"):
        store.record_observation(
            status="READY", complete=True,
            observed_at=datetime(2026, 12, 8),
        )
    with pytest.raises(FuturesBrokerAuditError, match="non-negative integer"):
        store.record_observation(status="READY", complete=True, positions_count=-1)


def test_audit_history_is_bounded_and_newest_first(tmp_path):
    store = FuturesBrokerAuditStore(tmp_path / "audit.sqlite")
    for _ in range(3):
        store.record_observation(status="NOT_CONNECTED", complete=False)
    assert len(store.history(limit=2)) == 2
    with pytest.raises(FuturesBrokerAuditError, match="between 1 and 100"):
        store.history(limit=101)
