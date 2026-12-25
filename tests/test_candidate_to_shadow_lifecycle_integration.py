"""Cross-component regression for the complete stock candidate-to-Shadow lifecycle."""
from __future__ import annotations

import pytest

import strategy.candidate_pipeline as candidate_pipeline
from strategy.screener_funnel import HFTMemoryScreener
from strategy.shadow_outcomes import ShadowForwardTracker
from strategy.shadow_persistence import ShadowOutcomeArchive
from strategy.signal_candidate_admission import validate_queued_candidate_cohort
from strategy.signal_candidate_evaluation import refresh_and_validate_signal_candidate
from strategy.signal_execution_sync import (
    reconcile_signal_execution_updates,
    synchronize_signal_execution_update,
)
from strategy.signal_verdict_archive import SignalVerdictArchive
from strategy.signal_verdict_contract import build_signal_verdict_contract
from strategy.signal_verdict_lifecycle import (
    link_signal_verdict_to_shadow,
    persist_signal_verdict_lifecycle,
)


class MemoryStorage:
    """Shared journal implementing the production archive storage contract."""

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


def make_screener():
    screener = HFTMemoryScreener(top_n=2)
    universe = ["SBER", "GAZP", "LKOH", "ROSN"]
    screener.set_universe(universe)
    screener.selection_ready = True
    screener.eligible_count = len(universe)
    screener.selected_tickers = ["SBER", "GAZP"]
    screener._ranking = {
        ticker: {"score": float(100 - index), "rank": index + 1}
        for index, ticker in enumerate(universe)
    }
    return screener


@pytest.mark.asyncio
async def test_active_candidate_refresh_signal_verdict_shadow_and_restart_are_consistent(monkeypatch):
    # 1. Screener admission: only the current Active cohort may enter evaluation.
    screener = make_screener()
    admission = validate_queued_candidate_cohort("SBER@MISX", screener.get_status())
    assert admission == {
        "eligible": True,
        "reason": "ACTIVE_COHORT_MEMBER",
        "ticker": "SBER",
        "active_count": 2,
    }
    assert not validate_queued_candidate_cohort(
        "ROSN", screener.get_status()
    )["eligible"]

    # 2. Refresh executable evidence, evaluate the real runtime adapter, and
    #    apply the existing entry guard. Only external strategy/guard I/O is faked.
    # Exercise the production Signal Engine and runtime adapter. Only the
    # low-level strategy evaluator is controlled so the integration scenario
    # has deterministic evidence while retaining the real result contracts.
    monkeypatch.setattr(
        "strategy.signal_engine.evaluate_scalping_candidate",
        lambda direction, evidence: {
            "strategy_eligible": True,
            "strategy_score": 91.0,
            "strategy_score_min": 80.0,
            "strategy_hard_blocks": [],
            "hard_blocks": [],
        },
    )
    monkeypatch.setattr(
        candidate_pipeline,
        "validate_entry_evidence",
        lambda *args, **kwargs: (True, ""),
    )
    initial_evidence = {"current_price": 100.0}
    evaluated = refresh_and_validate_signal_candidate(
        ticker="SBER",
        candidate_direction="BUY",
        evidence=initial_evidence,
        price=100.0,
        signal_runtime={"decision": "BUY"},
        paper_mode=True,
        require_strategy_quality=True,
        queue_flow_conflict_reason=None,
        refresh_evidence=lambda ticker, evidence: (
            {
                **evidence,
                "current_price": 101.0,
                "bid": 100.9,
                "ask": 101.1,
            },
            {"trade_refresh_status": "PASS", "price_refreshed": True},
        ),
        classify_m1=lambda evidence, side: "M1_READY",
        classify_direction=lambda side, evidence: "DIRECTION_READY",
    )
    runtime = evaluated["signal_runtime"]
    assert evaluated["price"] == 101.0
    assert evaluated["evidence"]["m1_evidence_state"] == "M1_READY"
    assert evaluated["evidence"]["direction_evidence_state"] == "DIRECTION_READY"
    assert evaluated["entry_eligible"] is True
    assert evaluated["execution_authorized"] is False
    assert runtime["decision"] == "BUY"
    assert runtime["analysis"]["authorization"] == "SHADOW_ONLY"
    assert runtime["analysis"]["execution_authorized"] is False

    # 3. Link a real Shadow candidate to a canonical Signal Verdict.
    storage = MemoryStorage()
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    candidate_id = tracker.record_candidate(
        "SBER",
        "BUY",
        {
            "bid": 100.9,
            "ask": 101.1,
            "bid_quote_age_sec": 0.1,
            "ask_quote_age_sec": 0.1,
            "bid_ask_available": 1,
            "spread_available": 1,
            "bar_pattern_confirmed": 1,
            "bar_atr_pct": 0.4,
            "bar_atr_age_sec": 0.1,
        },
        {"eligible": True, "score": runtime["score"], "components": {}},
        now_mono=100.0,
    )
    assert candidate_id

    verdict = build_signal_verdict_contract({
        "verdict_id": "verdict-candidate-lifecycle-1",
        "shadow_candidate_id": candidate_id,
        "ticker": "sber",
        "decision": runtime["decision"],
        "candidate_decision": "BUY",
        "signal_decision": runtime["decision"],
        "signal_status": "APPROVED",
        "signal_engine_version": "stock-signal-v1",
        "signal_score": runtime["score"],
        "signal_block_reasons": runtime["block_reasons"],
        "signal_reason_code": runtime["reason_code"],
        "execution_status": "PENDING",
        "execution_authorized": False,
        "authorization": "SHADOW_ONLY",
        "price": evaluated["price"],
    })
    assert verdict["ticker"] == "SBER"
    assert verdict["verdict_contract_version"] == 1
    assert link_signal_verdict_to_shadow(
        verdict,
        candidate_id=candidate_id,
        shadow_tracker=tracker,
    ) is True
    assert verdict["shadow_linked"] is True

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
    assert history[0]["shadow_candidate_id"] == candidate_id

    # 4. Persist the completed Shadow label and reconcile a later PAPER update.
    assert await shadow_archive.persist(
        [{
            "candidate_id": candidate_id,
            "ticker": "SBER",
            "side": "BUY",
            "horizon_sec": 60,
            "shadow_eligible": True,
            "result": "OK",
            "signal_linked": True,
            "signal_attribution_state": "LINKED",
            "signal_verdict_id": verdict["verdict_id"],
            "signal_engine_version": "stock-signal-v1",
            "signal_candidate_decision": "BUY",
            "signal_decision": "BUY",
            "signal_status": "APPROVED",
            "signal_verdict_status": "APPROVED",
            "signal_score": runtime["score"],
            "signal_reason_code": "SIGNAL_ELIGIBLE",
            "signal_block_reasons": [],
            "signal_execution_status": "PENDING",
            "net_executable_return_pct": 0.12,
            "gross_executable_return_pct": 0.15,
            "mfe_executable_pct": 0.20,
            "mae_executable_pct": -0.05,
        }],
        session_id="paper-session-1",
        source="candidate-lifecycle-integration",
    ) == 1

    execution_update = {
        "verdict_id": verdict["verdict_id"],
        "ticker": "SBER",
        "execution_status": "OPENED",
        "order_id": "paper-order-lifecycle-1",
        "executed_lots": 1,
    }
    synchronized = await synchronize_signal_execution_update(
        candidate_id=candidate_id,
        verdict_id=verdict["verdict_id"],
        update=execution_update,
        verdict_history=history,
        shadow_tracker=tracker,
        verdict_archive=verdict_archive,
        shadow_archive=shadow_archive,
    )
    assert synchronized["consistent"] is True
    assert history[0]["execution_status"] == "OPENED"
    assert shadow_archive.labels[0]["signal_execution_status"] == "OPENED"

    # 5. Restore both durable stores into fresh objects and reconcile idempotently.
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
    restored_verdict = restored_history[0]
    restored_label = restored_shadow_archive.labels[0]
    assert restored_verdict["verdict_id"] == verdict["verdict_id"]
    assert restored_verdict["shadow_candidate_id"] == candidate_id
    assert restored_verdict["execution_status"] == "OPENED"
    assert restored_verdict["order_id"] == "paper-order-lifecycle-1"
    assert restored_label["candidate_id"] == candidate_id
    assert restored_label["signal_verdict_id"] == verdict["verdict_id"]
    assert restored_label["signal_execution_status"] == "OPENED"

    # The restored tracker must rebuild the same research scorecard dimensions
    # from durable labels, including the late PAPER execution attribution.
    scorecard = restored_tracker.statistics_snapshot()
    assert scorecard["eligible"]["labels"] == 1
    assert scorecard["eligible"]["ok"] == 1
    assert scorecard["eligible"]["positive"] == 1
    assert scorecard["eligible"]["average_net_return_pct"] == 0.12
    assert scorecard["by_horizon"]["60s"]["labels"] == 1
    assert scorecard["signal_attribution"]["states"]["LINKED"] == 1
    assert scorecard["signal_attribution"]["linked_execution_statuses"]["OPENED"] == 1
    assert scorecard["segments"]["signal_decision=BUY"]["labels"] == 1
    assert scorecard["segments"]["signal_execution_status=OPENED"]["labels"] == 1

    first_reconciliation = await reconcile_signal_execution_updates(
        verdict_history=restored_history,
        shadow_tracker=restored_tracker,
        shadow_archive=restored_shadow_archive,
    )
    second_reconciliation = await reconcile_signal_execution_updates(
        verdict_history=restored_history,
        shadow_tracker=restored_tracker,
        shadow_archive=restored_shadow_archive,
    )
    assert first_reconciliation == {
        "scanned": 1,
        "reconciled": 1,
        "missing": 0,
        "invalid": 0,
    }
    assert second_reconciliation == first_reconciliation
    assert restored_label["signal_execution_status"] == "OPENED"
    assert restored_verdict["execution_status"] == "OPENED"


def test_candidate_rotated_out_before_signal_is_rejected_without_fallback():
    screener = make_screener()
    screener.selected_tickers = ["LKOH", "ROSN"]
    screener._ranking = {
        "LKOH": {"score": 99.0, "rank": 1},
        "ROSN": {"score": 98.0, "rank": 2},
    }

    result = validate_queued_candidate_cohort("SBER", screener.get_status())

    assert result["eligible"] is False
    assert result["reason"] == "CANDIDATE_NOT_ACTIVE"
    assert result["active_count"] == 2
