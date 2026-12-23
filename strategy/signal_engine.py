"""Deterministic stock signal engine.

This layer translates market evidence into a research signal. It deliberately
cannot authorize order execution; the execution/risk pipeline remains separate.
"""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

from strategy.scalping_strategy import evaluate_scalping_candidate


SIGNAL_ENGINE_VERSION = "stock-signal-v1"


def evaluate_stock_signal(
    direction: str,
    metrics: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Evaluate one directional candidate and return a non-executable signal.

    signal_score is a strategy diagnostic, not a probability or confidence
    estimate. Authorization is always SHADOW_ONLY; the caller must use the
    independent entry, risk, sizing and session guards.
    """
    evaluation = evaluate_scalping_candidate(direction, metrics)
    side = str(direction or "").strip().upper()
    eligible = bool(evaluation.get("strategy_eligible", False))
    blocks = list(evaluation.get("strategy_hard_blocks") or evaluation.get("hard_blocks") or [])
    score_value = evaluation.get("strategy_score", evaluation.get("score"))
    try:
        signal_score = float(score_value)
    except (TypeError, ValueError, OverflowError):
        signal_score = 0.0
    if not math.isfinite(signal_score):
        signal_score = 0.0
    signal_decision = side if eligible and side in {"BUY", "SELL"} else "HOLD"
    if side not in {"BUY", "SELL"}:
        signal_reason_code = "NO_DIRECTIONAL_CANDIDATE"
    elif eligible:
        signal_reason_code = "SIGNAL_ELIGIBLE"
    elif blocks:
        signal_reason_code = str(blocks[0])
    else:
        signal_reason_code = "NO_DIRECTIONAL_CANDIDATE"
    result = dict(evaluation)
    result.update({
        "signal_engine": SIGNAL_ENGINE_VERSION,
        "signal": signal_decision,
        "signal_decision": signal_decision,
        "signal_status": "SHADOW_PASS" if eligible else "SHADOW_BLOCKED",
        "signal_score": round(signal_score, 2),
        "signal_block_reasons": blocks,
        "signal_reason_code": signal_reason_code,
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
    })
    return result
