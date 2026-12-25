"""End-to-end fault-path coverage for blocked Signal Verdict publication and recovery."""
from __future__ import annotations

import pytest

from strategy.shadow_outcomes import ShadowForwardTracker
from strategy.shadow_persistence import ShadowOutcomeArchive
from strategy.signal_candidate_evaluation import refresh_and_validate_signal_candidate
from strategy.signal_verdict_archive import SignalVerdictArchive
from strategy.signal_verdict_contract import build_signal_verdict_contract
from strategy.signal_verdict_lifecycle import (
    link_signal_verdict_to_shadow,
    persist_signal_verdict_lifecycle,
)


class MemoryStorage:
    """Shared journal implementing both production archive contracts."""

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


def initial_runtime():
    return {
        "decision": "BUY",
        "reason_code": "SIGNAL_ELIGIBLE",
        "score": 91.0,
        "block_reasons": [],
        "evaluation": {
            "signal_decision": "BUY",
            "signal_status": "SHADOW_PASS",
            "signal_block_reasons": [],
            "strategy_eligible": True,
            "authorization": "SHADOW_ONLY",
            "execution_authorized": False,
        },
        "analysis": {
            "final_decision": "BUY",
            "signal_decision": "BUY",
            "signal_status": "SHADOW_PASS",
            "authorization": "SHADOW_ONLY",
            "execution_authorized": False,
        },
    }


@pytest.mark.asyncio
async def test_refresh_fault_becomes_persisted_blocked_verdict_and_survives_restart():
    # A real Shadow candidate exists before the executable-evidence refresh fails.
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
        {"eligible": True, "score": 91.0, "components": {}},
        now_mono=100.0,
    )
    assert candidate_id

    # Exercise the production candidate evaluator and entry pipeline. Only the
    # external market-data refresh is fault-injected.
    evaluated = refresh_and_validate_signal_candidate(
        ticker="SBER",
        candidate_direction="BUY",
        evidence={"current_price": 100.0, "bid": 99.9, "ask": 100.1},
        price=100.0,
        signal_runtime=initial_runtime(),
        paper_mode=True,
        require_strategy_quality=True,
        queue_flow_conflict_reason=None,
        refresh_evidence=lambda *_: (_ for _ in ()).throw(TimeoutError("Finam refresh timeout")),
        classify_m1=lambda *_: "UNREACHED",
        classify_direction=lambda *_: "UNREACHED",
    )

    runtime = evaluated["signal_runtime"]
    assert runtime["decision"] == "HOLD"
    assert runtime["reason_code"] == "SIGNAL_EVIDENCE_REFRESH_FAILED"
    assert "SIGNAL_EVIDENCE_REFRESH_FAILED" in runtime["block_reasons"]
    assert evaluated["entry_eligible"] is False
    assert evaluated["execution_authorized"] is False
    assert runtime["analysis"]["execution_authorized"] is False

    # Canonicalize the blocked candidate as a durable Verdict, not a dropped
    # event or a stale BUY. The candidate direction remains BUY for diagnostics.
    verdict = build_signal_verdict_contract({
        "verdict_id": "verdict-refresh-fault-1",
        "shadow_candidate_id": candidate_id,
        "ticker": "sber",
        "decision": runtime["decision"],
        "candidate_decision": "BUY",
        "signal_decision": runtime["decision"],
        "signal_status": "BLOCKED",
        "signal_engine_version": "stock-signal-v1",
        "signal_score": runtime["score"],
        "signal_block_reasons": runtime["block_reasons"],
        "signal_reason_code": runtime["reason_code"],
        "execution_status": "NOT_REQUESTED",
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
    })
    assert verdict["decision"] == "HOLD"
    assert verdict["candidate_decision"] == "BUY"
    assert verdict["signal_status"] == "BLOCKED"
    assert link_signal_verdict_to_shadow(
        verdict,
        candidate_id=candidate_id,
        shadow_tracker=tracker,
    ) is True

    storage = MemoryStorage()
    verdict_archive, shadow_archive = make_archives(storage, tracker)
    history = []
    publication = await persist_signal_verdict_lifecycle(
        verdict,
        history=history,
        max_size=100,
        archive=verdict_archive,
    )
    assert publication == {"history_appended": True, "persisted": True}
    assert history[0]["signal_block_reasons"] == ["SIGNAL_EVIDENCE_REFRESH_FAILED"]

    # Persist a completed research label with the same candidate/verdict identity.
    assert await shadow_archive.persist(
        [{
            "candidate_id": candidate_id,
            "ticker": "SBER",
            "side": "BUY",
            "horizon_sec": 60,
            "shadow_eligible": False,
            "result": "OK",
            "signal_linked": True,
            "signal_attribution_state": "LINKED",
            "signal_verdict_id": verdict["verdict_id"],
            "signal_engine_version": "stock-signal-v1",
            "signal_candidate_decision": "BUY",
            "signal_execution_status": "NOT_REQUESTED",
            "signal_decision": "HOLD",
            "signal_status": "BLOCKED",
            "signal_verdict_status": "BLOCKED",
            "signal_score": 91.0,
            "signal_reason_code": "SIGNAL_EVIDENCE_REFRESH_FAILED",
            "signal_block_reasons": ["SIGNAL_EVIDENCE_REFRESH_FAILED"],
        }],
        session_id="paper-session-fault-1",
        source="signal-refresh-fault-integration",
    ) == 1

    # Reconstruct both archives after a process restart.
    restored_tracker = ShadowForwardTracker(horizons_seconds=(60,))
    restored_verdict_archive, restored_shadow_archive = make_archives(
        storage, restored_tracker,
    )
    shadow_restore = await restored_shadow_archive.restore(
        mode="PAPER",
        active_session="paper-session-restart",
    )
    restored_history = []
    verdict_restore = await restored_verdict_archive.restore(restored_history)

    assert shadow_restore["restored"] == 1
    assert verdict_restore == {
        "verdicts": 1,
        "execution_updates": 0,
        "malformed": 0,
    }
    restored_verdict = restored_history[0]
    restored_label = restored_shadow_archive.labels[0]
    assert restored_verdict["verdict_id"] == verdict["verdict_id"]
    assert restored_verdict["decision"] == "HOLD"
    assert restored_verdict["candidate_decision"] == "BUY"
    assert restored_verdict["signal_status"] == "BLOCKED"
    assert restored_verdict["signal_block_reasons"] == [
        "SIGNAL_EVIDENCE_REFRESH_FAILED"
    ]
    assert restored_verdict["execution_status"] == "NOT_REQUESTED"
    assert restored_verdict["execution_authorized"] is False
    assert restored_label["candidate_id"] == candidate_id
    assert restored_label["signal_verdict_id"] == verdict["verdict_id"]
    assert restored_label["signal_decision"] == "HOLD"
    assert restored_label["signal_status"] == "BLOCKED"
    assert restored_label["signal_block_reasons"] == [
        "SIGNAL_EVIDENCE_REFRESH_FAILED"
    ]

    # Fail-closed outcomes must remain visible as blocked/ineligible research
    # samples after restart, never as successful directional Signal outcomes.
    scorecard = restored_tracker.statistics_snapshot()
    assert scorecard["ineligible"]["labels"] == 1
    assert scorecard["signal_attribution"]["states"]["LINKED"] == 1
    assert scorecard["signal_attribution"]["linked_execution_statuses"]["NOT_REQUESTED"] == 1
    assert scorecard["segments"]["signal_decision=HOLD"]["labels"] == 1
    assert scorecard["segments"]["signal_status=BLOCKED"]["labels"] == 1
    assert scorecard["segments"]["signal_reason_code=SIGNAL_EVIDENCE_REFRESH_FAILED"]["labels"] == 1
