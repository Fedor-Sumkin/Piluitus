"""Deterministic stock signal engine.

This layer translates market evidence into a research signal. It deliberately
cannot authorize order execution; the execution/risk pipeline remains separate.
"""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

from strategy.numeric_metrics import finite_value
from strategy.scalping_strategy import evaluate_scalping_candidate
from strategy.signal_result_contract import build_empty_signal_result


SIGNAL_ENGINE_VERSION = "stock-signal-v1"
DEFAULT_SCORE_MINIMUM = 80.0


def _normalize_blocks(value: Any) -> list[str]:
    """Normalize block attribution without splitting strings into characters."""
    if isinstance(value, str):
        candidates = [value]
    elif isinstance(value, (list, tuple, set)):
        candidates = value
    else:
        candidates = ()
    result: list[str] = []
    for item in candidates:
        label = str(item or "").strip()
        if label and label not in result:
            result.append(label)
    return result


def _failed_evaluation(side: str, reason: str) -> dict[str, Any]:
    """Build the common fail-closed result when evaluation cannot be trusted."""
    result = build_empty_signal_result(side, DEFAULT_SCORE_MINIMUM)
    result["hard_blocks"] = [reason]
    result["strategy_hard_blocks"] = [reason]
    result["reasons"] = [reason]
    return result


def evaluate_stock_signal(
    direction: str,
    metrics: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Evaluate one directional candidate and return a non-executable signal.

    signal_score is a strategy diagnostic, not a probability or confidence
    estimate. Authorization is always SHADOW_ONLY; the caller must use the
    independent entry, risk, sizing and session guards.
    """
    side = str(direction or "").strip().upper()
    try:
        evaluation = evaluate_scalping_candidate(direction, metrics)
    except Exception:
        evaluation = _failed_evaluation(side, "SIGNAL_EVALUATION_ERROR")

    if not isinstance(evaluation, Mapping):
        evaluation = _failed_evaluation(side, "INVALID_SIGNAL_EVALUATION_RESULT")

    result = dict(evaluation)
    raw_score = evaluation.get("strategy_score", evaluation.get("score"))
    parsed_score = finite_value(raw_score, math.nan)
    score_is_valid = math.isfinite(parsed_score)
    score_value = parsed_score if score_is_valid else 0.0

    raw_minimum = evaluation.get("strategy_score_min", DEFAULT_SCORE_MINIMUM)
    parsed_minimum = finite_value(raw_minimum, math.nan)
    minimum_is_valid = math.isfinite(parsed_minimum) and parsed_minimum >= 0.0
    score_minimum = parsed_minimum if minimum_is_valid else DEFAULT_SCORE_MINIMUM

    blocks = _normalize_blocks(evaluation.get("strategy_hard_blocks"))
    for reason in _normalize_blocks(evaluation.get("hard_blocks")):
        if reason not in blocks:
            blocks.append(reason)

    if not score_is_valid and "INVALID_SIGNAL_SCORE" not in blocks:
        blocks.append("INVALID_SIGNAL_SCORE")
    if not minimum_is_valid and "INVALID_SIGNAL_SCORE_THRESHOLD" not in blocks:
        blocks.append("INVALID_SIGNAL_SCORE_THRESHOLD")
    if side not in {"BUY", "SELL"} and "NO_DIRECTIONAL_CANDIDATE" not in blocks:
        blocks.append("NO_DIRECTIONAL_CANDIDATE")

    evaluator_eligible = evaluation.get("strategy_eligible") is True
    if evaluator_eligible and blocks and "SIGNAL_RESULT_CONTRACT_CONFLICT" not in blocks:
        blocks.append("SIGNAL_RESULT_CONTRACT_CONFLICT")
    if evaluator_eligible and score_is_valid and minimum_is_valid:
        if score_value < score_minimum and "strategy_score_below_minimum" not in blocks:
            blocks.append("strategy_score_below_minimum")

    eligible = (
        evaluator_eligible
        and side in {"BUY", "SELL"}
        and score_is_valid
        and minimum_is_valid
        and score_value >= score_minimum
        and not blocks
    )

    signal_decision = side if eligible else "HOLD"
    if side not in {"BUY", "SELL"}:
        signal_reason_code = "NO_DIRECTIONAL_CANDIDATE"
    elif eligible:
        signal_reason_code = "SIGNAL_ELIGIBLE"
    elif blocks:
        signal_reason_code = blocks[0]
    else:
        signal_reason_code = "NO_DIRECTIONAL_CANDIDATE"

    result.update({
        "strategy_eligible": eligible,
        "strategy_hard_blocks": blocks,
        "signal_engine": SIGNAL_ENGINE_VERSION,
        "signal": signal_decision,
        "signal_decision": signal_decision,
        "signal_status": "SHADOW_PASS" if eligible else "SHADOW_BLOCKED",
        "signal_score": round(score_value, 2),
        "signal_block_reasons": blocks,
        "signal_reason_code": signal_reason_code,
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
    })
    return result
