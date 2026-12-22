"""Deterministic stock signal engine.

This layer translates market evidence into a research signal. It deliberately
cannot authorize order execution; the execution/risk pipeline remains separate.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from strategy.scalping_strategy import evaluate_scalping_candidate


SIGNAL_ENGINE_VERSION = "stock-signal-v1"


def evaluate_stock_signal(
    direction: str,
    metrics: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Evaluate one directional candidate and return a non-executable signal."""
    evaluation = evaluate_scalping_candidate(direction, metrics)
    side = str(direction or "").strip().upper()
    eligible = bool(evaluation.get("strategy_eligible", False))
    blocks = list(evaluation.get("strategy_hard_blocks") or evaluation.get("hard_blocks") or [])
    result = dict(evaluation)
    result.update({
        "signal_engine": SIGNAL_ENGINE_VERSION,
        "signal": side if eligible and side in {"BUY", "SELL"} else "HOLD",
        "signal_status": "SHADOW_PASS" if eligible else "SHADOW_BLOCKED",
        "signal_block_reasons": blocks,
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
    })
    return result
