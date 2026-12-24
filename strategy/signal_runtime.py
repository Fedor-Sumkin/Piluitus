"""Runtime adapter for deterministic stock-signal evaluation.

Keeps the signal-engine contract and the legacy execution payload construction
in one place. This module never authorizes execution or supplies confidence.
"""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

from strategy.numeric_metrics import finite_value
from strategy.signal_engine import evaluate_stock_signal


def _normalize_reasons(*values: Any) -> list[str]:
    """Merge reason fields without splitting strings or retaining duplicates."""
    result: list[str] = []
    for value in values:
        if isinstance(value, str):
            candidates = (value,)
        elif isinstance(value, (list, tuple, set)):
            candidates = value
        else:
            candidates = ()
        for candidate in candidates:
            reason = str(candidate or "").strip()
            if reason and reason not in result:
                result.append(reason)
    return result


def build_signal_runtime_result(
    direction: str,
    metrics: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Evaluate a candidate and return a normalized, non-executable payload.

    A directional runtime decision is accepted only when the complete
    shadow-result contract is internally consistent. Independent entry,
    risk, sizing, session and execution gates remain mandatory.
    """
    try:
        raw_evaluation = evaluate_stock_signal(direction, metrics)
    except Exception:
        raw_evaluation = {}

    evaluation = dict(raw_evaluation) if isinstance(raw_evaluation, Mapping) else {}
    raw_decision_value = evaluation.get("signal_decision")
    raw_decision = str(raw_decision_value or "").strip().upper()
    decision_is_valid = raw_decision in {"BUY", "SELL", "HOLD"}
    decision = raw_decision if decision_is_valid else "HOLD"

    blocks = _normalize_reasons(
        evaluation.get("signal_block_reasons"),
        evaluation.get("strategy_hard_blocks"),
        evaluation.get("hard_blocks"),
    )
    if not decision_is_valid:
        blocks = _normalize_reasons(blocks, "INVALID_SIGNAL_DECISION")

    raw_score = finite_value(evaluation.get("signal_score"), math.nan)
    score_is_valid = math.isfinite(raw_score)
    score = round(raw_score, 2) if score_is_valid else 0.0
    if decision in {"BUY", "SELL"}:
        if not score_is_valid:
            blocks = _normalize_reasons(blocks, "INVALID_SIGNAL_SCORE")
        if evaluation.get("signal_status") != "SHADOW_PASS":
            blocks = _normalize_reasons(blocks, "SIGNAL_RUNTIME_STATUS_CONFLICT")
        if evaluation.get("strategy_eligible") is not True:
            blocks = _normalize_reasons(blocks, "SIGNAL_RUNTIME_ELIGIBILITY_CONFLICT")
        if evaluation.get("authorization") != "SHADOW_ONLY":
            blocks = _normalize_reasons(blocks, "SIGNAL_RUNTIME_AUTHORIZATION_CONFLICT")
        if evaluation.get("execution_authorized") is not False:
            blocks = _normalize_reasons(blocks, "SIGNAL_RUNTIME_EXECUTION_CONFLICT")
        if blocks:
            blocks = _normalize_reasons(blocks, "SIGNAL_RUNTIME_RESULT_CONTRACT_CONFLICT")
            decision = "HOLD"

    eligible = decision in {"BUY", "SELL"} and not blocks
    status = "SHADOW_PASS" if eligible else "SHADOW_BLOCKED"
    reason_code = str(
        evaluation.get("signal_reason_code") or "SIGNAL_NOT_EVALUATED"
    ).strip().upper()
    if blocks:
        reason_code = blocks[0]

    evaluation.update({
        "signal_decision": decision,
        "signal_status": status,
        "signal_score": score,
        "signal_block_reasons": blocks,
        "signal_reason_code": reason_code,
        "strategy_eligible": eligible,
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
    })
    analysis = {
        "final_decision": decision,
        "signal_engine_version": evaluation.get("signal_engine", "stock-signal-v1"),
        "signal_decision": decision,
        "signal_status": status,
        "signal_score": score,
        "signal_block_reasons": blocks,
        "signal_reason_code": reason_code,
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
        "tactic_opinion": "",
        "critic_opinion": "",
    }
    return {
        "evaluation": evaluation,
        "decision": decision,
        "reason_code": reason_code,
        "score": score,
        "block_reasons": blocks,
        "analysis": analysis,
    }
