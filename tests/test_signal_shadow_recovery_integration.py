from __future__ import annotations

import pytest

from strategy.shadow_outcomes import ShadowForwardTracker
from strategy.shadow_persistence import ShadowOutcomeArchive
from strategy.signal_execution_sync import (
    reconcile_signal_execution_updates,
    synchronize_signal_execution_update,
)
from strategy.signal_verdict_archive import SignalVerdictArchive


class MemoryStorage:
    """Small shared journal implementing the storage contract used by both archives."""

    def __init__(self):
        self.lists = {}
        self.values = {}

    async def push_many_to_list(self, key, items, *, max_len):
        rows = list(reversed(items)) + list(self.lists.get(key, []))
        self.lists[key] = rows[:max_len]

    async def get_list(self, key, start=0, stop=-1):
        rows = list(self.lists.get(key, []))
        return rows[start:stop + 1 if stop >= 0 else None]

    async def set_json(self, key, value, ttl=None):
        self.values[key] = value

    async def get_json(self, key):
        return self.values.get(key)


def make_verdict_archive(storage):
    return SignalVerdictArchive(
        storage,
        storage_key="signal:verdicts",
        max_size=100,
        execution_key_prefix="signal:execution:",
        execution_ttl=3600,
    )


def make_shadow_archive(storage, tracker):
    return ShadowOutcomeArchive(
        storage,
        tracker,
        storage_key="shadow:outcomes",
        capacity=100,
    )


@pytest.mark.asyncio
async def test_execution_update_survives_restart_and_reconciles_to_completed_shadow_label():
    storage = MemoryStorage()
    candidate_id = "candidate-restore-1"
    verdict_id = "verdict-restore-1"

    # First process: a completed Shadow outcome and its Signal Verdict exist.
    first_tracker = ShadowForwardTracker(horizons_seconds=(60,))
    first_shadow_archive = make_shadow_archive(storage, first_tracker)
    label = {
        "candidate_id": candidate_id,
        "ticker": "SBER",
        "side": "BUY",
        "horizon_sec": 60,
        "shadow_eligible": True,
        "result": "OK",
        "signal_linked": True,
        "signal_verdict_id": verdict_id,
        "signal_execution_status": "NOT_REQUESTED",
    }
    assert await first_shadow_archive.persist(
        [label], session_id="paper-session-1", source="integration-test",
    ) == 1

    first_verdict_archive = make_verdict_archive(storage)
    verdict = {
        "verdict_id": verdict_id,
        "ticker": "SBER",
        "shadow_candidate_id": candidate_id,
        "decision": "BUY",
        "execution_status": "PENDING",
    }
    assert await first_verdict_archive.persist_verdict(verdict)
    history = [dict(verdict)]

    update = {
        "verdict_id": verdict_id,
        "ticker": "SBER",
        "execution_status": "OPENED",
        "order_id": "paper-order-restore-1",
        "executed_lots": 1,
    }
    live_sync = await synchronize_signal_execution_update(
        candidate_id=candidate_id,
        verdict_id=verdict_id,
        update=update,
        verdict_history=history,
        shadow_tracker=first_tracker,
        verdict_archive=first_verdict_archive,
        shadow_archive=first_shadow_archive,
    )
    assert live_sync["consistent"] is True
    assert history[0]["execution_status"] == "OPENED"
    assert first_shadow_archive.labels[0]["signal_execution_status"] == "OPENED"

    # Simulated restart: new in-memory objects restore both independent journals.
    restored_tracker = ShadowForwardTracker(horizons_seconds=(60,))
    restored_shadow_archive = make_shadow_archive(storage, restored_tracker)
    shadow_restore = await restored_shadow_archive.restore(
        mode="PAPER", active_session="paper-session-2",
    )
    assert shadow_restore["restored"] == 1
    assert restored_shadow_archive.labels[0]["signal_execution_status"] == "OPENED"

    restored_verdict_archive = make_verdict_archive(storage)
    restored_history = []
    verdict_restore = await restored_verdict_archive.restore(restored_history)
    assert verdict_restore == {
        "verdicts": 1,
        "execution_updates": 1,
        "malformed": 0,
    }
    assert restored_history[0]["execution_status"] == "OPENED"
    assert restored_history[0]["order_id"] == "paper-order-restore-1"

    # Startup reconciliation is idempotent and keeps candidate/verdict identity bound.
    reconciled = await reconcile_signal_execution_updates(
        verdict_history=restored_history,
        shadow_tracker=restored_tracker,
        shadow_archive=restored_shadow_archive,
    )
    assert reconciled == {
        "scanned": 1,
        "reconciled": 1,
        "missing": 0,
        "invalid": 0,
    }
    assert restored_shadow_archive.labels[0]["signal_execution_status"] == "OPENED"

    repeated = await reconcile_signal_execution_updates(
        verdict_history=restored_history,
        shadow_tracker=restored_tracker,
        shadow_archive=restored_shadow_archive,
    )
    assert repeated["reconciled"] == 1
    assert restored_shadow_archive.labels[0]["signal_execution_status"] == "OPENED"

@pytest.mark.asyncio
async def test_shadow_capacity_eviction_prunes_execution_metadata_without_cross_candidate_reconciliation():
    storage = MemoryStorage()
    old_candidate = "candidate-old"
    old_verdict = "verdict-old"
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    shadow_archive = ShadowOutcomeArchive(
        storage, tracker, storage_key="shadow:bounded",
        capacity=1,
    )
    verdict_archive = make_verdict_archive(storage)

    old_label = {
        "candidate_id": old_candidate, "ticker": "SBER", "side": "BUY",
        "horizon_sec": 60, "shadow_eligible": True, "result": "OK",
        "signal_linked": True, "signal_verdict_id": old_verdict,
        "signal_execution_status": "NOT_REQUESTED",
    }
    assert await shadow_archive.persist(
        [old_label], session_id="paper-1", source="integration-test",
    ) == 1
    old_signal_verdict = {
        "verdict_id": old_verdict, "ticker": "SBER",
        "shadow_candidate_id": old_candidate, "decision": "BUY",
        "execution_status": "PENDING",
    }
    assert await verdict_archive.persist_verdict(old_signal_verdict)
    history = [dict(old_signal_verdict)]
    update = {
        "verdict_id": old_verdict, "ticker": "SBER",
        "execution_status": "OPENED", "order_id": "paper-old",
    }
    synced = await synchronize_signal_execution_update(
        candidate_id=old_candidate, verdict_id=old_verdict, update=update,
        verdict_history=history, shadow_tracker=tracker,
        verdict_archive=verdict_archive, shadow_archive=shadow_archive,
    )
    assert synced["consistent"] is True
    assert shadow_archive.execution_updates[old_candidate]["verdict_id"] == old_verdict

    # A newer completed candidate evicts the old Shadow label. Its separately
    # stored execution metadata must be pruned, not attached to the new row.
    new_label = {
        "candidate_id": "candidate-new", "ticker": "GAZP", "side": "SELL",
        "horizon_sec": 60, "shadow_eligible": True, "result": "OK",
        "signal_linked": True, "signal_verdict_id": "verdict-new",
        "signal_execution_status": "NOT_REQUESTED",
    }
    assert await shadow_archive.persist(
        [new_label], session_id="paper-1", source="integration-test",
    ) == 1
    assert [row["candidate_id"] for row in shadow_archive.labels] == ["candidate-new"]
    assert shadow_archive.execution_updates == {}
    assert storage.values["shadow:bounded:execution_updates"] == {}

    # Restart: old Signal Verdict remains in its own bounded journal, but its
    # candidate is no longer in Shadow retention. Reconciliation must report
    # it missing and must never mutate the newer candidate's label.
    restored_tracker = ShadowForwardTracker(horizons_seconds=(60,))
    restored_shadow = ShadowOutcomeArchive(
        storage, restored_tracker, storage_key="shadow:bounded", capacity=1,
    )
    assert (await restored_shadow.restore(
        mode="PAPER", active_session="paper-2",
    ))["restored"] == 1
    restored_history = []
    assert (await make_verdict_archive(storage).restore(
        restored_history,
    ))["verdicts"] == 1
    assert restored_history[0]["execution_status"] == "OPENED"

    reconciliation = await reconcile_signal_execution_updates(
        verdict_history=restored_history,
        shadow_tracker=restored_tracker,
        shadow_archive=restored_shadow,
    )
    assert reconciliation == {
        "scanned": 1, "reconciled": 0, "missing": 1, "invalid": 0,
    }
    assert restored_shadow.labels[0]["candidate_id"] == "candidate-new"
    assert restored_shadow.labels[0]["signal_execution_status"] == "NOT_REQUESTED"


@pytest.mark.asyncio
async def test_recovery_rejects_candidate_verdict_ticker_mismatch_without_mutation():
    storage = MemoryStorage()
    candidate_id = "candidate-ticker-bound"
    verdict_id = "verdict-ticker-bound"
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    shadow_archive = make_shadow_archive(storage, tracker)

    completed_label = {
        "candidate_id": candidate_id,
        "ticker": "SBER",
        "side": "BUY",
        "horizon_sec": 60,
        "shadow_eligible": True,
        "result": "OK",
        "signal_linked": True,
        "signal_verdict_id": verdict_id,
        "signal_execution_status": "NOT_REQUESTED",
    }
    assert await shadow_archive.persist(
        [completed_label], session_id="paper-session", source="integration-test",
    ) == 1

    # The restored verdict claims the same opaque IDs but a different ticker.
    # Candidate/verdict identity alone must not authorize cross-instrument mutation.
    history = [{
        "verdict_id": verdict_id,
        "ticker": "GAZP",
        "shadow_candidate_id": candidate_id,
        "decision": "BUY",
        "execution_status": "OPENED",
    }]
    result = await reconcile_signal_execution_updates(
        verdict_history=history,
        shadow_tracker=tracker,
        shadow_archive=shadow_archive,
    )

    assert result == {
        "scanned": 1, "reconciled": 0, "missing": 1, "invalid": 0,
    }
    assert shadow_archive.labels[0]["ticker"] == "SBER"
    assert shadow_archive.labels[0]["signal_execution_status"] == "NOT_REQUESTED"
    assert shadow_archive.execution_updates == {}

