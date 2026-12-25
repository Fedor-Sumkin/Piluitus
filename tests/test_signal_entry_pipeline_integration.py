from __future__ import annotations

import pytest

import strategy.candidate_pipeline as candidate_pipeline
import strategy.signal_runtime as signal_runtime
from strategy.signal_entry_pipeline import evaluate_signal_entry_pipeline


def eligible_evaluation(**overrides):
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


def test_signal_and_entry_guards_form_one_shadow_only_pipeline(monkeypatch):
    monkeypatch.setattr(
        signal_runtime, "evaluate_stock_signal",
        lambda direction, evidence: eligible_evaluation(),
    )
    monkeypatch.setattr(
        candidate_pipeline, "validate_entry_evidence",
        lambda *args, **kwargs: (True, ""),
    )

    result = evaluate_signal_entry_pipeline(
        "BUY",
        {"current_price": 250.0},
        paper_mode=True,
        require_strategy_quality=True,
        queue_flow_conflict_reason=lambda side, metrics: "",
    )

    assert result["signal_runtime"]["decision"] == "BUY"
    assert result["entry_validation"] == {
        "valid": True, "reason": "", "status": "PASS",
    }
    assert result["entry_eligible"] is True
    assert result["execution_authorized"] is False
    assert result["signal_runtime"]["evaluation"]["authorization"] == "SHADOW_ONLY"


def test_opposite_local_direction_blocks_entry_without_reversing_signal(monkeypatch):
    monkeypatch.setattr(
        signal_runtime, "evaluate_stock_signal",
        lambda direction, evidence: eligible_evaluation(),
    )
    monkeypatch.setattr(
        candidate_pipeline, "validate_entry_evidence",
        lambda *args, **kwargs: (True, ""),
    )

    result = evaluate_signal_entry_pipeline(
        "SELL",
        {"current_price": 250.0},
        paper_mode=True,
        require_strategy_quality=True,
    )

    assert result["signal_runtime"]["decision"] == "BUY"
    assert result["entry_validation"]["valid"] is False
    assert result["entry_validation"]["status"] == "DIRECTION_MISMATCH"
    assert result["entry_eligible"] is False
    assert result["execution_authorized"] is False


def test_invalid_signal_contract_fails_closed_before_entry_qualification(monkeypatch):
    monkeypatch.setattr(
        signal_runtime, "evaluate_stock_signal",
        lambda direction, evidence: eligible_evaluation(execution_authorized=True),
    )
    guard_calls = []
    monkeypatch.setattr(
        candidate_pipeline, "validate_entry_evidence",
        lambda *args, **kwargs: guard_calls.append(True) or (True, ""),
    )

    result = evaluate_signal_entry_pipeline(
        "BUY",
        {"current_price": 250.0},
        paper_mode=True,
        require_strategy_quality=True,
    )

    assert result["signal_runtime"]["decision"] == "HOLD"
    assert "SIGNAL_RUNTIME_EXECUTION_CONFLICT" in result["signal_runtime"]["block_reasons"]
    assert result["entry_validation"]["status"] == "NOT_APPLICABLE"
    assert result["entry_eligible"] is False
    assert result["execution_authorized"] is False
    assert guard_calls == []


@pytest.mark.parametrize(
    ("guard_result", "expected_status"),
    [
        ((False, "stale evidence"), "EVIDENCE_BLOCKED"),
        (("not-a-bool", ""), "ENTRY_EVIDENCE_CHECK_INVALID_RESULT"),
    ],
)
def test_entry_guard_rejections_and_malformed_results_remain_fail_closed(
    monkeypatch, guard_result, expected_status,
):
    monkeypatch.setattr(
        signal_runtime, "evaluate_stock_signal",
        lambda direction, evidence: eligible_evaluation(),
    )
    monkeypatch.setattr(
        candidate_pipeline, "validate_entry_evidence",
        lambda *args, **kwargs: guard_result,
    )

    result = evaluate_signal_entry_pipeline(
        "BUY",
        {"current_price": 250.0},
        paper_mode=True,
        require_strategy_quality=True,
    )

    assert result["signal_runtime"]["decision"] == "BUY"
    assert result["entry_validation"]["valid"] is False
    assert result["entry_validation"]["status"] == expected_status
    assert result["entry_eligible"] is False
    assert result["execution_authorized"] is False


def test_queue_flow_guard_exception_blocks_entry(monkeypatch):
    monkeypatch.setattr(
        signal_runtime, "evaluate_stock_signal",
        lambda direction, evidence: eligible_evaluation(),
    )

    def broken_queue_guard(side, evidence):
        raise RuntimeError("queue policy unavailable")

    result = evaluate_signal_entry_pipeline(
        "BUY",
        {"current_price": 250.0},
        paper_mode=True,
        require_strategy_quality=True,
        queue_flow_conflict_reason=broken_queue_guard,
    )

    assert result["signal_runtime"]["decision"] == "BUY"
    assert result["entry_validation"]["status"] == "QUEUE_FLOW_CHECK_ERROR"
    assert result["entry_eligible"] is False
    assert result["execution_authorized"] is False


def test_precomputed_signal_runtime_is_not_evaluated_twice(monkeypatch):
    def unexpected_evaluation(*args, **kwargs):
        raise AssertionError("signal runtime should be reused")

    monkeypatch.setattr(signal_runtime, "evaluate_stock_signal", unexpected_evaluation)
    monkeypatch.setattr(
        candidate_pipeline, "validate_entry_evidence",
        lambda *args, **kwargs: (True, ""),
    )
    runtime = {
        "decision": "BUY",
        "evaluation": {
            "signal_decision": "BUY",
            "signal_status": "SHADOW_PASS",
            "signal_score": 91.0,
            "signal_block_reasons": [],
            "signal_reason_code": "SIGNAL_ELIGIBLE",
            "strategy_eligible": True,
            "authorization": "SHADOW_ONLY",
            "execution_authorized": False,
        },
        "analysis": {"execution_authorized": False},
        "reason_code": "SIGNAL_ELIGIBLE",
        "score": 91.0,
        "block_reasons": [],
    }

    result = evaluate_signal_entry_pipeline(
        "BUY",
        {"current_price": 250.0},
        paper_mode=True,
        require_strategy_quality=True,
        signal_runtime_result=runtime,
    )

    assert result["signal_runtime"] == runtime
    assert result["entry_eligible"] is True


@pytest.mark.parametrize(
    "runtime",
    [
        {
            "decision": "BUY",
            "evaluation": {
                "signal_decision": "BUY", "signal_status": "SHADOW_PASS",
                "strategy_eligible": True, "authorization": "SHADOW_ONLY",
                "execution_authorized": True,
            },
            "reason_code": "SIGNAL_ELIGIBLE", "score": 91.0,
            "block_reasons": [],
        },
        {
            "decision": "BUY",
            "evaluation": {
                "signal_decision": "SELL", "signal_status": "SHADOW_PASS",
                "strategy_eligible": True, "authorization": "SHADOW_ONLY",
                "execution_authorized": False,
            },
            "reason_code": "SIGNAL_ELIGIBLE", "score": 91.0,
            "block_reasons": [],
        },
        {
            "decision": "BUY",
            "evaluation": {
                "signal_decision": "BUY", "signal_status": "SHADOW_PASS",
                "strategy_eligible": True, "authorization": "SHADOW_ONLY",
                "execution_authorized": False,
            },
            "reason_code": "SIGNAL_ELIGIBLE", "score": float("inf"),
            "block_reasons": [],
        },
        {
            "decision": "BUY",
            "evaluation": {
                "signal_decision": "BUY", "signal_status": "SHADOW_PASS",
                "signal_block_reasons": ["HIDDEN_BLOCK"],
                "strategy_eligible": True, "authorization": "SHADOW_ONLY",
                "execution_authorized": False,
            },
            "reason_code": "SIGNAL_ELIGIBLE", "score": 91.0,
            "block_reasons": [],
        },
    ],
)
def test_malformed_precomputed_runtime_fails_closed_before_entry_guard(monkeypatch, runtime):
    guard_calls = []
    monkeypatch.setattr(
        candidate_pipeline, "validate_entry_evidence",
        lambda *args, **kwargs: guard_calls.append(True) or (True, ""),
    )

    result = evaluate_signal_entry_pipeline(
        "BUY",
        {"current_price": 250.0},
        paper_mode=True,
        require_strategy_quality=True,
        signal_runtime_result=runtime,
    )

    assert result["signal_runtime"]["decision"] == "HOLD"
    assert result["signal_runtime"]["reason_code"] == "INVALID_PRECOMPUTED_SIGNAL_RUNTIME"
    assert result["entry_eligible"] is False
    assert result["execution_authorized"] is False
    assert guard_calls == []

def test_non_mapping_precomputed_runtime_fails_closed_without_reevaluation(monkeypatch):
    def unexpected_evaluation(*args, **kwargs):
        raise AssertionError("invalid supplied runtime must not trigger a second evaluation")

    monkeypatch.setattr(signal_runtime, "evaluate_stock_signal", unexpected_evaluation)
    guard_calls = []
    monkeypatch.setattr(
        candidate_pipeline, "validate_entry_evidence",
        lambda *args, **kwargs: guard_calls.append(True) or (True, ""),
    )

    result = evaluate_signal_entry_pipeline(
        "BUY",
        {"current_price": 250.0},
        paper_mode=True,
        require_strategy_quality=True,
        signal_runtime_result=["malformed"],
    )

    assert result["signal_runtime"]["decision"] == "HOLD"
    assert result["signal_runtime"]["reason_code"] == "INVALID_PRECOMPUTED_SIGNAL_RUNTIME"
    assert result["entry_eligible"] is False
    assert result["execution_authorized"] is False
    assert guard_calls == []

