from __future__ import annotations

import pytest

from strategy.shadow_outcomes import ShadowForwardTracker
from strategy.shadow_persistence import ShadowOutcomeArchive
from strategy.signal_verdict_archive import SignalVerdictArchive
from strategy.signal_shadow_recovery import restore_signal_shadow_lifecycle


class MemoryStorage:
    def __init__(self):
        self.lists = {}
        self.values = {}

    async def push_many_to_list(self, key, items, *, max_len):
        self.lists[key] = (list(reversed(items)) + self.lists.get(key, []))[:max_len]

    async def get_list(self, key, start=0, stop=-1):
        rows = list(self.lists.get(key, []))
        return rows[start:stop + 1 if stop >= 0 else None]

    async def set_json(self, key, value, ttl=None):
        self.values[key] = value

    async def get_json(self, key):
        return self.values.get(key)


def make_archives(storage, tracker):
    return (
        SignalVerdictArchive(
            storage, storage_key="signal:verdicts", max_size=20,
            execution_key_prefix="signal:execution:", execution_ttl=3600,
        ),
        ShadowOutcomeArchive(
            storage, tracker, storage_key="shadow:outcomes", capacity=20,
        ),
    )


@pytest.mark.asyncio
async def test_startup_orchestrator_restores_then_reconciles_both_shadow_stores():
    storage = MemoryStorage()
    candidate_id = "candidate-startup-1"
    verdict_id = "verdict-startup-1"
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    verdict_archive, shadow_archive = make_archives(storage, tracker)

    assert await verdict_archive.persist_verdict({
        "verdict_id": verdict_id,
        "shadow_candidate_id": candidate_id,
        "ticker": "SBER",
        "execution_status": "PENDING",
    })
    assert await verdict_archive.persist_execution_update(verdict_id, {
        "verdict_id": verdict_id,
        "ticker": "SBER",
        "execution_status": "OPENED",
        "order_id": "paper-order-startup-1",
    })
    assert await shadow_archive.persist([{
        "candidate_id": candidate_id,
        "ticker": "SBER",
        "side": "BUY",
        "horizon_sec": 60,
        "shadow_eligible": True,
        "result": "OK",
        "signal_linked": True,
        "signal_verdict_id": verdict_id,
        "signal_execution_status": "NOT_REQUESTED",
    }], session_id="session-1", source="test") == 1

    restored_tracker = ShadowForwardTracker(horizons_seconds=(60,))
    restored_verdict_archive, restored_shadow_archive = make_archives(storage, restored_tracker)
    history = []
    result = await restore_signal_shadow_lifecycle(
        verdict_archive=restored_verdict_archive,
        shadow_archive=restored_shadow_archive,
        verdict_history=history,
        mode="PAPER",
        active_session="session-2",
    )

    assert result["shadow_restore"]["restored"] == 1
    assert result["verdict_restore"] == {
        "verdicts": 1, "execution_updates": 1, "malformed": 0,
    }
    assert result["reconciliation"] == {
        "scanned": 1, "reconciled": 1, "missing": 0, "invalid": 0,
    }
    assert history[0]["execution_status"] == "OPENED"
    assert history[0]["order_id"] == "paper-order-startup-1"
    assert restored_shadow_archive.labels[0]["signal_execution_status"] == "OPENED"


@pytest.mark.asyncio
async def test_startup_orchestrator_does_not_reconcile_after_verdict_restore_failure():
    class ShadowArchive:
        tracker = object()

        async def restore(self, *, mode, active_session, strict=False):
            return {"loaded": 0, "restored": 0, "pending_discarded": 0}

    class BrokenVerdictArchive:
        async def restore(self, history):
            raise RuntimeError("journal read failed")

    with pytest.raises(RuntimeError, match="journal read failed"):
        await restore_signal_shadow_lifecycle(
            verdict_archive=BrokenVerdictArchive(),
            shadow_archive=ShadowArchive(),
            verdict_history=[],
            mode="PAPER",
            active_session="session-2",
        )


@pytest.mark.asyncio
async def test_startup_orchestrator_aborts_when_shadow_restore_fails():
    class BrokenShadowArchive:
        tracker = object()

        async def restore(self, *, mode, active_session, strict=False):
            assert strict is True
            if strict:
                raise RuntimeError("Shadow archive restore failed")
            return {"loaded": 0, "restored": 0, "pending_discarded": 0}

    class MustNotRestoreVerdicts:
        async def restore(self, history):
            raise AssertionError("verdict restore must not run after Shadow failure")

    with pytest.raises(RuntimeError, match="Shadow archive restore failed"):
        await restore_signal_shadow_lifecycle(
            verdict_archive=MustNotRestoreVerdicts(),
            shadow_archive=BrokenShadowArchive(),
            verdict_history=[],
            mode="PAPER",
            active_session="session-3",
        )
