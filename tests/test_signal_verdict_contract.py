from __future__ import annotations

import pytest

from strategy.signal_verdict_contract import build_signal_verdict_contract


def _verdict(**overrides):
    verdict = {
        "verdict_id": "verdict-1",
        "ticker": "sber",
        "decision": "BUY",
        "candidate_decision": "BUY",
        "signal_decision": "BUY",
        "signal_status": "APPROVED",
        "execution_status": "NOT_REQUESTED",
        "signal_block_reasons": [],
        "shadow_candidate_id": "candidate-1",
        "signal_input_features": {"spread": 0.02},
    }
    verdict.update(overrides)
    return verdict


def test_contract_normalizes_identity_and_returns_detached_nested_snapshot():
    source = _verdict()
    result = build_signal_verdict_contract(source)

    assert result["verdict_contract_version"] == 1
    assert result["ticker"] == "SBER"
    assert result["verdict_id"] == "verdict-1"
    assert result["execution_status"] == "NOT_REQUESTED"
    assert result["signal_input_features"] == {"spread": 0.02}
    assert result["signal_input_features"] is not source["signal_input_features"]

    source["signal_input_features"]["spread"] = 99
    assert result["signal_input_features"]["spread"] == 0.02


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"verdict_id": ""}, "SIGNAL_VERDICT_ID_MISSING"),
        ({"ticker": ""}, "SIGNAL_VERDICT_TICKER_MISSING"),
        ({"decision": "MAYBE"}, "SIGNAL_VERDICT_DECISION_INVALID"),
        ({"candidate_decision": "MAYBE"}, "SIGNAL_VERDICT_CANDIDATE_DECISION_INVALID"),
        ({"signal_decision": "SELL"}, "SIGNAL_VERDICT_SIGNAL_DECISION_MISMATCH"),
        ({"signal_status": "BLOCKED"}, "SIGNAL_VERDICT_STATUS_INCONSISTENT"),
        ({"execution_status": "UNKNOWN"}, "SIGNAL_VERDICT_EXECUTION_STATUS_INVALID"),
        ({"decision": "SELL", "signal_decision": "SELL"}, "SIGNAL_VERDICT_DIRECTION_MISMATCH"),
        ({"signal_block_reasons": "BLOCKED"}, "SIGNAL_VERDICT_BLOCK_REASONS_INVALID"),
        ({"shadow_candidate_id": 123}, "SIGNAL_VERDICT_SHADOW_CANDIDATE_ID_INVALID"),
    ],
)
def test_contract_rejects_inconsistent_verdicts_without_reinterpreting_them(overrides, reason):
    with pytest.raises(ValueError, match=reason):
        build_signal_verdict_contract(_verdict(**overrides))


@pytest.mark.parametrize(
    ("candidate", "decision", "status"),
    [
        ("BUY", "HOLD", "BLOCKED"),
        ("SELL", "HOLD", "BLOCKED"),
        ("HOLD", "HOLD", "NO_ENTRY"),
        ("BUY", "BUY", "APPROVED"),
        ("SELL", "SELL", "APPROVED"),
    ],
)
def test_contract_accepts_each_supported_signal_lifecycle_state(candidate, decision, status):
    verdict = _verdict(
        candidate_decision=candidate,
        decision=decision,
        signal_decision=decision,
        signal_status=status,
    )
    result = build_signal_verdict_contract(verdict)
    assert result["signal_status"] == status
    assert result["decision"] == decision
