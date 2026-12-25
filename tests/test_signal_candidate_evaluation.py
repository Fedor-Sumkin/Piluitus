from __future__ import annotations

from strategy import signal_candidate_evaluation as candidate_evaluation


def test_directional_candidate_refreshes_evidence_before_signal_and_entry_validation(monkeypatch):
    calls = []
    original_metrics = {"current_price": 100.0, "bid": 99.0}

    def refresh(ticker, evidence):
        calls.append(("refresh", ticker, dict(evidence)))
        return {"current_price": 101.5, "bid": 101.0, "ask": 102.0}, {
            "trade_refresh_status": "PASS",
            "price_refreshed": True,
        }

    def classify_m1(evidence, side):
        calls.append(("m1", side, evidence["current_price"]))
        return "M1_READY"

    def classify_direction(side, evidence):
        calls.append(("direction", side, evidence["current_price"]))
        return "DIRECTION_READY"

    def build_runtime(side, evidence):
        calls.append(("signal", side, evidence["current_price"]))
        return {
            "decision": "BUY", "reason_code": "SIGNAL_ELIGIBLE",
            "score": 85.0, "block_reasons": [],
            "evaluation": {}, "analysis": {},
        }

    def entry_pipeline(side, evidence, **kwargs):
        calls.append(("entry", side, evidence["current_price"], kwargs["signal_runtime_result"]["decision"]))
        return {
            "signal_runtime": kwargs["signal_runtime_result"],
            "entry_validation": {"valid": True, "reason": "", "status": "PASS"},
            "entry_eligible": True,
            "execution_authorized": False,
        }

    monkeypatch.setattr(candidate_evaluation, "build_signal_runtime_result", build_runtime)
    monkeypatch.setattr(candidate_evaluation, "evaluate_signal_entry_pipeline", entry_pipeline)

    result = candidate_evaluation.refresh_and_validate_signal_candidate(
        ticker="SBER",
        candidate_direction="BUY",
        evidence=original_metrics,
        price=100.0,
        signal_runtime={"decision": "BUY"},
        paper_mode=True,
        require_strategy_quality=True,
        queue_flow_conflict_reason=None,
        refresh_evidence=refresh,
        classify_m1=classify_m1,
        classify_direction=classify_direction,
    )

    assert result["price"] == 101.5
    assert result["evidence"]["m1_evidence_state"] == "M1_READY"
    assert result["evidence"]["direction_evidence_state"] == "DIRECTION_READY"
    assert original_metrics["current_price"] == 101.5
    assert [item[0] for item in calls] == ["refresh", "m1", "direction", "signal", "entry"]
    assert result["entry_validation"]["status"] == "PASS"
    assert result["execution_authorized"] is False


def test_non_directional_candidate_skips_market_refresh_and_preserves_hold(monkeypatch):
    calls = []

    def forbidden_refresh(*args):
        raise AssertionError("non-directional candidate must not refresh")

    def entry_pipeline(side, evidence, **kwargs):
        calls.append((side, dict(evidence), kwargs["signal_runtime_result"]["decision"]))
        return {
            "signal_runtime": kwargs["signal_runtime_result"],
            "entry_validation": {"valid": True, "reason": "", "status": "NOT_APPLICABLE"},
            "entry_eligible": False,
            "execution_authorized": False,
        }

    monkeypatch.setattr(candidate_evaluation, "evaluate_signal_entry_pipeline", entry_pipeline)
    initial_runtime = {"decision": "HOLD", "reason_code": "NO_DIRECTIONAL_CANDIDATE"}

    result = candidate_evaluation.refresh_and_validate_signal_candidate(
        ticker="SBER",
        candidate_direction="HOLD",
        evidence={"current_price": 100.0},
        price=100.0,
        signal_runtime=initial_runtime,
        paper_mode=True,
        require_strategy_quality=True,
        queue_flow_conflict_reason=None,
        refresh_evidence=forbidden_refresh,
        classify_m1=lambda *_: "unused",
        classify_direction=lambda *_: "unused",
    )

    assert result["signal_runtime"] is initial_runtime or result["signal_runtime"] == initial_runtime
    assert calls == [("HOLD", {"current_price": 100.0}, "HOLD")]
    assert result["entry_eligible"] is False
    assert result["execution_authorized"] is False


def test_failed_or_nonpositive_refreshed_price_does_not_replace_original(monkeypatch):
    monkeypatch.setattr(
        candidate_evaluation, "build_signal_runtime_result",
        lambda side, evidence: {
            "decision": "HOLD", "reason_code": "BLOCKED",
            "score": 0.0, "block_reasons": ["BLOCKED"],
            "evaluation": {}, "analysis": {},
        },
    )
    monkeypatch.setattr(
        candidate_evaluation, "evaluate_signal_entry_pipeline",
        lambda side, evidence, **kwargs: {
            "signal_runtime": kwargs["signal_runtime_result"],
            "entry_validation": {"valid": False, "reason": "blocked", "status": "BLOCKED"},
            "entry_eligible": False,
            "execution_authorized": False,
        },
    )

    result = candidate_evaluation.refresh_and_validate_signal_candidate(
        ticker="SBER",
        candidate_direction="SELL",
        evidence={"current_price": 0.0},
        price=99.5,
        signal_runtime={"decision": "SELL"},
        paper_mode=True,
        require_strategy_quality=True,
        queue_flow_conflict_reason=None,
        refresh_evidence=lambda *_: (
            {"current_price": 0.0},
            {"trade_refresh_status": "PASS", "price_refreshed": True},
        ),
        classify_m1=lambda *_: "M1_READY",
        classify_direction=lambda *_: "DIRECTION_READY",
    )

    assert result["price"] == 99.5
    assert result["signal_runtime"]["decision"] == "HOLD"
    assert result["entry_validation"]["valid"] is False
    assert result["execution_authorized"] is False



def test_refresh_exception_becomes_explicit_hold_and_preserves_original_evidence(monkeypatch):
    captured = {}

    def entry_pipeline(side, evidence, **kwargs):
        runtime = kwargs["signal_runtime_result"]
        captured["decision"] = runtime["decision"]
        captured["reason"] = runtime["reason_code"]
        return {
            "signal_runtime": runtime,
            "entry_validation": {"valid": False, "reason": runtime["reason_code"], "status": "BLOCKED"},
            "entry_eligible": False,
            "execution_authorized": False,
        }

    monkeypatch.setattr(candidate_evaluation, "evaluate_signal_entry_pipeline", entry_pipeline)

    original = {"current_price": 100.0}
    result = candidate_evaluation.refresh_and_validate_signal_candidate(
        ticker="SBER",
        candidate_direction="BUY",
        evidence=original,
        price=100.0,
        signal_runtime={
            "decision": "BUY", "reason_code": "SIGNAL_ELIGIBLE",
            "score": 90.0, "block_reasons": [],
            "evaluation": {"signal_decision": "BUY"},
            "analysis": {"final_decision": "BUY"},
        },
        paper_mode=True,
        require_strategy_quality=True,
        queue_flow_conflict_reason=None,
        refresh_evidence=lambda *_: (_ for _ in ()).throw(TimeoutError()),
        classify_m1=lambda *_: "unused",
        classify_direction=lambda *_: "unused",
    )

    assert captured == {
        "decision": "HOLD",
        "reason": "SIGNAL_EVIDENCE_REFRESH_FAILED",
    }
    assert result["evidence"] == {"current_price": 100.0}
    assert result["price"] == 100.0
    assert result["entry_eligible"] is False
    assert result["execution_authorized"] is False
    assert result["signal_runtime"]["analysis"]["execution_authorized"] is False


def test_classification_exception_blocks_candidate_before_signal_evaluation(monkeypatch):
    signal_calls = []
    monkeypatch.setattr(
        candidate_evaluation, "build_signal_runtime_result",
        lambda *args: signal_calls.append(args) or {"decision": "BUY"},
    )
    monkeypatch.setattr(
        candidate_evaluation, "evaluate_signal_entry_pipeline",
        lambda side, evidence, **kwargs: {
            "signal_runtime": kwargs["signal_runtime_result"],
            "entry_validation": {"valid": False, "reason": "blocked", "status": "BLOCKED"},
            "entry_eligible": False,
            "execution_authorized": False,
        },
    )

    result = candidate_evaluation.refresh_and_validate_signal_candidate(
        ticker="SBER",
        candidate_direction="SELL",
        evidence={"current_price": 100.0},
        price=100.0,
        signal_runtime={"decision": "SELL", "block_reasons": []},
        paper_mode=True,
        require_strategy_quality=True,
        queue_flow_conflict_reason=None,
        refresh_evidence=lambda *_: (
            {"current_price": 100.0}, {"trade_refresh_status": "PASS"},
        ),
        classify_m1=lambda *_: (_ for _ in ()).throw(RuntimeError()),
        classify_direction=lambda *_: "unused",
    )

    assert result["signal_runtime"]["decision"] == "HOLD"
    assert result["signal_runtime"]["reason_code"] == "SIGNAL_EVIDENCE_CLASSIFICATION_FAILED"
    assert signal_calls == []
    assert result["entry_eligible"] is False
    assert result["execution_authorized"] is False


def test_signal_evaluator_exception_is_fail_closed(monkeypatch):
    monkeypatch.setattr(
        candidate_evaluation, "build_signal_runtime_result",
        lambda *_: (_ for _ in ()).throw(RuntimeError()),
    )
    monkeypatch.setattr(
        candidate_evaluation, "evaluate_signal_entry_pipeline",
        lambda side, evidence, **kwargs: {
            "signal_runtime": kwargs["signal_runtime_result"],
            "entry_validation": {"valid": False, "reason": "blocked", "status": "BLOCKED"},
            "entry_eligible": False,
            "execution_authorized": False,
        },
    )

    result = candidate_evaluation.refresh_and_validate_signal_candidate(
        ticker="SBER",
        candidate_direction="BUY",
        evidence={"current_price": 100.0},
        price=100.0,
        signal_runtime={"decision": "BUY", "block_reasons": []},
        paper_mode=True,
        require_strategy_quality=True,
        queue_flow_conflict_reason=None,
        refresh_evidence=lambda *_: (
            {"current_price": 100.0}, {"trade_refresh_status": "PASS"},
        ),
        classify_m1=lambda *_: "M1_READY",
        classify_direction=lambda *_: "DIRECTION_READY",
    )

    assert result["signal_runtime"]["decision"] == "HOLD"
    assert result["signal_runtime"]["reason_code"] == "SIGNAL_EVALUATION_FAILED"
    assert result["entry_eligible"] is False
    assert result["execution_authorized"] is False
