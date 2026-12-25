from __future__ import annotations

import pytest

from strategy.signal_verdict_lifecycle import (
    link_signal_verdict_to_shadow,
    persist_signal_verdict_lifecycle,
)
from strategy.shadow_outcomes import ShadowForwardTracker


class MemoryStorage:
    def __init__(self):
        self.rows = []

    async def push_many_to_list(self, key, items, *, max_len):
        self.rows = (list(reversed(items)) + self.rows)[:max_len]


class VerdictArchive:
    def __init__(self, storage, *, persist_result=True):
        self.storage = storage
        self.persist_result = persist_result

    async def persist_verdict(self, verdict):
        if not self.persist_result:
            return False
        await self.storage.push_many_to_list(
            "signal:verdicts", [dict(verdict)], max_len=100,
        )
        return True


def make_candidate(tracker):
    metrics = {
        "bid": 99.9,
        "ask": 100.1,
        "bid_quote_age_sec": 0.1,
        "ask_quote_age_sec": 0.1,
        "bid_ask_available": 1,
        "spread_available": 1,
        "bar_pattern_confirmed": 1,
        "bar_atr_pct": 0.4,
        "bar_atr_age_sec": 0.1,
    }
    candidate_id = tracker.record_candidate(
        "SBER",
        "BUY",
        metrics,
        {"eligible": True, "score": 90.0, "components": {}},
        now_mono=100.0,
    )
    assert candidate_id
    return candidate_id


def make_verdict(candidate_id):
    return {
        "verdict_id": "verdict-lifecycle-1",
        "shadow_candidate_id": candidate_id,
        "ticker": "SBER",
        "decision": "BUY",
        "candidate_decision": "BUY",
        "signal_decision": "BUY",
        "signal_status": "APPROVED",
        "signal_engine_version": "stock-signal-v1",
        "signal_score": 91.0,
        "signal_block_reasons": [],
        "signal_reason_code": "SIGNAL_ELIGIBLE",
        "execution_status": "PENDING",
    }


@pytest.mark.asyncio
async def test_shadow_attribution_history_and_archive_share_one_verdict_identity():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    candidate_id = make_candidate(tracker)
    verdict = make_verdict(candidate_id)

    assert link_signal_verdict_to_shadow(
        verdict, candidate_id=candidate_id, shadow_tracker=tracker,
    ) is True
    assert verdict["shadow_linked"] is True

    storage = MemoryStorage()
    history = []
    result = await persist_signal_verdict_lifecycle(
        verdict,
        history=history,
        max_size=100,
        archive=VerdictArchive(storage),
    )

    assert result == {"history_appended": True, "persisted": True}
    assert history[0]["verdict_id"] == verdict["verdict_id"]
    assert storage.rows[0]["verdict_id"] == verdict["verdict_id"]
    assert tracker._pending["SBER"][0]["signal_verdict_id"] == verdict["verdict_id"]
    assert tracker._pending["SBER"][0]["signal_attribution_state"] == "LINKED"
    assert tracker._pending["SBER"][0]["signal_candidate_decision"] == "BUY"
    assert tracker._pending["SBER"][0]["signal_decision"] == "BUY"
    assert tracker._pending["SBER"][0]["signal_verdict_status"] == "APPROVED"


@pytest.mark.asyncio
async def test_archive_failure_keeps_memory_history_and_shadow_link_for_diagnostics():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    candidate_id = make_candidate(tracker)
    verdict = make_verdict(candidate_id)

    assert link_signal_verdict_to_shadow(
        verdict, candidate_id=candidate_id, shadow_tracker=tracker,
    ) is True

    history = []
    result = await persist_signal_verdict_lifecycle(
        verdict,
        history=history,
        max_size=100,
        archive=VerdictArchive(MemoryStorage(), persist_result=False),
    )

    assert result == {"history_appended": True, "persisted": False}
    assert history[0]["verdict_id"] == verdict["verdict_id"]
    assert tracker._pending["SBER"][0]["signal_verdict_id"] == verdict["verdict_id"]


def test_missing_candidate_is_explicitly_unlinked():
    verdict = make_verdict("")

    assert link_signal_verdict_to_shadow(
        verdict, candidate_id=None, shadow_tracker=object(),
    ) is False
    assert verdict["shadow_linked"] is False



@pytest.mark.asyncio
async def test_verdict_persistence_uses_detached_snapshot_for_history_and_archive():
    class CapturingArchive:
        def __init__(self):
            self.saved = None

        async def persist_verdict(self, verdict):
            self.saved = dict(verdict)
            return True

    source = {
        "verdict_id": "verdict-snapshot-1",
        "ticker": "SBER",
        "diagnostics": {"spread": 0.02},
    }
    history = []
    archive = CapturingArchive()

    result = await persist_signal_verdict_lifecycle(
        source, history=history, max_size=10, archive=archive,
    )

    assert result == {"history_appended": True, "persisted": True}
    assert history[0] is not source
    assert history[0]["diagnostics"] is not source["diagnostics"]
    assert archive.saved is not source
    assert archive.saved["diagnostics"] is not source["diagnostics"]

    source["diagnostics"]["spread"] = 9.0
    assert history[0]["diagnostics"]["spread"] == 0.02
    assert archive.saved["diagnostics"]["spread"] == 0.02


def test_shadow_tracker_failure_is_recorded_without_aborting_verdict_lifecycle():
    class BrokenTracker:
        def attach_signal_verdict(self, *args, **kwargs):
            raise RuntimeError("tracker unavailable")

    verdict = make_verdict("candidate-1")

    assert link_signal_verdict_to_shadow(
        verdict, candidate_id="candidate-1", shadow_tracker=BrokenTracker(),
    ) is False
    assert verdict["shadow_linked"] is False
    assert verdict["shadow_link_error"] == "RuntimeError"


@pytest.mark.asyncio
async def test_archive_exception_keeps_memory_history_and_returns_non_durable_status():
    class BrokenArchive:
        async def persist_verdict(self, verdict):
            raise OSError("storage unavailable")

    verdict = make_verdict("candidate-1")
    history = []

    result = await persist_signal_verdict_lifecycle(
        verdict, history=history, max_size=100, archive=BrokenArchive(),
    )

    assert result == {"history_appended": True, "persisted": False}
    assert history[0]["verdict_id"] == verdict["verdict_id"]



def test_blocked_signal_verdict_preserves_candidate_direction_and_final_hold():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    candidate_id = make_candidate(tracker)
    verdict = make_verdict(candidate_id)
    verdict.update({
        "decision": "HOLD",
        "signal_decision": "HOLD",
        "signal_status": "BLOCKED",
        "candidate_decision": "BUY",
        "signal_block_reasons": ["SPREAD_TOO_WIDE"],
        "signal_reason_code": "SPREAD_TOO_WIDE",
    })

    assert link_signal_verdict_to_shadow(
        verdict, candidate_id=candidate_id, shadow_tracker=tracker,
    ) is True
    row = tracker._pending["SBER"][0]
    assert row["signal_candidate_decision"] == "BUY"
    assert row["signal_decision"] == "HOLD"
    assert row["signal_status"] == "BLOCKED"
    assert row["signal_verdict_status"] == "BLOCKED"
    assert row["signal_reason_code"] == "SPREAD_TOO_WIDE"
    assert row["signal_block_reasons"] == ["SPREAD_TOO_WIDE"]

def test_verdict_cannot_be_linked_to_a_different_shadow_candidate():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    candidate_id = make_candidate(tracker)
    verdict = make_verdict("different-candidate")

    assert link_signal_verdict_to_shadow(
        verdict, candidate_id=candidate_id, shadow_tracker=tracker,
    ) is False
    assert verdict["shadow_linked"] is False
    assert verdict["shadow_link_error"] == "CANDIDATE_IDENTITY_MISMATCH"
    row = tracker._pending["SBER"][0]
    assert row["signal_attribution_state"] != "LINKED"
    assert row.get("signal_verdict_id") is None

def test_verdict_without_candidate_identity_cannot_be_attached():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    candidate_id = make_candidate(tracker)
    verdict = make_verdict(candidate_id)
    verdict.pop("shadow_candidate_id")

    assert link_signal_verdict_to_shadow(
        verdict, candidate_id=candidate_id, shadow_tracker=tracker,
    ) is False
    assert verdict["shadow_linked"] is False
    assert verdict["shadow_link_error"] == "CANDIDATE_IDENTITY_MISMATCH"

