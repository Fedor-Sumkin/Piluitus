from __future__ import annotations

import pytest

import strategy.candidate_pipeline as candidate_pipeline
import strategy.signal_runtime as signal_runtime
from strategy.shadow_outcomes import ShadowForwardTracker
from strategy.shadow_persistence import ShadowOutcomeArchive
from strategy.signal_entry_pipeline import evaluate_signal_entry_pipeline
from strategy.signal_execution_sync import (
    reconcile_signal_execution_updates,
    synchronize_signal_execution_update,
)
from strategy.signal_verdict_archive import SignalVerdictArchive
from strategy.signal_verdict_lifecycle import (
    link_signal_verdict_to_shadow,
    persist_signal_verdict_lifecycle,
)


class MemoryStorage:
    """Shared list/JSON journal implementing both production archive contracts."""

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


def make_archives(storage, tracker):
    return (
        SignalVerdictArchive(
            storage,
            storage_key="signal:verdicts",
            max_size=100,
            execution_key_prefix="signal:execution:",
            execution_ttl=3600,
        ),
        ShadowOutcomeArchive(
            storage,
            tracker,
            storage_key="shadow:outcomes",
            capacity=100,
        ),
    )


def eligible_signal(**overrides):
    result = {
        "signal_decision": "BUY",
        "signal_status": "SHADOW_PASS",
        "signal_score": 91.0,
        "signal_block_reasons": [],
        "signal_reason_code": "SIGNAL_ELIGIBLE",
        "strategy_eligible": True,
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
    }
    result.update(overrides)
    return result


@pytest.mark.asyncio
async def test_signal_to_shadow_execution_and_restart_is_one_consistent_lifecycle(monkeypatch):
    # First process: run the real pipeline and create a real Shadow candidate.
    monkeypatch.setattr(
        signal_runtime,
        "evaluate_stock_signal",
        lambda direction, evidence: eligible_signal(),
    )
    monkeypatch.setattr(
        candidate_pipeline,
        "validate_entry_evidence",
        lambda *args, **kwargs: (True, ""),
    )
    evidence = {"current_price": 100.0}
    pipeline = evaluate_signal_entry_pipeline(
        "BUY",
        evidence,
        paper_mode=True,
        require_strategy_quality=True,
    )
    assert pipeline["signal_runtime"]["decision"] == "BUY"
    assert pipeline["entry_eligible"] is True
    assert pipeline["execution_authorized"] is False

    storage = MemoryStorage()
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    candidate_id = tracker.record_candidate(
        "SBER",
        "BUY",
        {
            "bid": 99.9,
            "ask": 100.1,
            "bid_quote_age_sec": 0.1,
            "ask_quote_age_sec": 0.1,
            "bid_ask_available": 1,
            "spread_available": 1,
            "bar_pattern_confirmed": 1,
            "bar_atr_pct": 0.4,
            "bar_atr_age_sec": 0.1,
        },
        {"eligible": True, "score": 90.0, "components": {}},
        now_mono=100.0,
    )
    assert candidate_id

    runtime = pipeline["signal_runtime"]
    verdict = {
        "verdict_id": "verdict-e2e-1",
        "shadow_candidate_id": candidate_id,
        "ticker": "SBER",
        "decision": runtime["decision"],
        "signal_decision": runtime["decision"],
        "signal_status": "SHADOW_PASS",
        "signal_engine_version": "stock-signal-v1",
        "signal_score": runtime["score"],
        "signal_block_reasons": runtime["block_reasons"],
        "signal_reason_code": runtime["reason_code"],
        "execution_status": "PENDING",
    }
    assert link_signal_verdict_to_shadow(
        verdict,
        candidate_id=candidate_id,
        shadow_tracker=tracker,
    ) is True

    verdict_archive, shadow_archive = make_archives(storage, tracker)
    history = []
    publication = await persist_signal_verdict_lifecycle(
        verdict,
        history=history,
        max_size=100,
        archive=verdict_archive,
    )
    assert publication == {"history_appended": True, "persisted": True}
    assert history[0]["verdict_id"] == verdict["verdict_id"]

    # Persist a completed forward label linked to the same candidate/verdict.
    label = {
        "candidate_id": candidate_id,
        "ticker": "SBER",
        "side": "BUY",
        "horizon_sec": 60,
        "shadow_eligible": True,
        "result": "OK",
        "signal_linked": True,
        "signal_verdict_id": verdict["verdict_id"],
        "signal_execution_status": "NOT_REQUESTED",
    }
    assert await shadow_archive.persist(
        [label],
        session_id="paper-session-1",
        source="end-to-end-integration",
    ) == 1

    execution_update = {
        "verdict_id": verdict["verdict_id"],
        "ticker": "SBER",
        "execution_status": "OPENED",
        "order_id": "paper-order-e2e-1",
        "executed_lots": 1,
    }
    live_sync = await synchronize_signal_execution_update(
        candidate_id=candidate_id,
        verdict_id=verdict["verdict_id"],
        update=execution_update,
        verdict_history=history,
        shadow_tracker=tracker,
        verdict_archive=verdict_archive,
        shadow_archive=shadow_archive,
    )
    assert live_sync["consistent"] is True
    assert history[0]["execution_status"] == "OPENED"
    assert shadow_archive.labels[0]["signal_execution_status"] == "OPENED"

    # Restart: reconstruct both archives from the shared durable journal.
    restored_tracker = ShadowForwardTracker(horizons_seconds=(60,))
    restored_verdict_archive, restored_shadow_archive = make_archives(
        storage, restored_tracker,
    )
    shadow_restore = await restored_shadow_archive.restore(
        mode="PAPER",
        active_session="paper-session-2",
    )
    restored_history = []
    verdict_restore = await restored_verdict_archive.restore(restored_history)

    assert shadow_restore["restored"] == 1
    assert verdict_restore == {
        "verdicts": 1,
        "execution_updates": 1,
        "malformed": 0,
    }
    assert restored_history[0]["execution_status"] == "OPENED"
    assert restored_history[0]["order_id"] == "paper-order-e2e-1"
    assert restored_shadow_archive.labels[0]["signal_execution_status"] == "OPENED"

    reconciliation = await reconcile_signal_execution_updates(
        verdict_history=restored_history,
        shadow_tracker=restored_tracker,
        shadow_archive=restored_shadow_archive,
    )
    assert reconciliation == {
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
    assert restored_history[0]["execution_status"] == "OPENED"
    assert restored_shadow_archive.labels[0]["signal_execution_status"] == "OPENED"
