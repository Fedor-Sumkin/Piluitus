"""Runtime adapter for deterministic stock-signal evaluation.

Keeps the signal-engine contract and the legacy execution payload construction
in one place. This module never authorizes execution or supplies confidence.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from strategy.signal_engine import evaluate_stock_signal


def build_signal_runtime_result(
    direction: str,
    metrics: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Evaluate a candidate and return normalized runtime fields.

    The returned analysis payload is diagnostic metadata only. Independent
    entry-evidence, risk, sizing, session and execution gates remain mandatory.
    """
    evaluation = evaluate_stock_signal(direction, metrics)
    decision = str(evaluation.get("signal_decision") or "HOLD").strip().upper()
    if decision not in {"BUY", "SELL", "HOLD"}:
        decision = "HOLD"
    reason_code = str(
        evaluation.get("signal_reason_code") or "SIGNAL_NOT_EVALUATED"
    ).strip().upper()
    score = evaluation.get("signal_score")
    block_reasons = list(evaluation.get("signal_block_reasons") or [])
    analysis = {
        "final_decision": decision,
        "signal_engine_version": evaluation.get("signal_engine", "stock-signal-v1"),
        "signal_decision": decision,
        "signal_status": evaluation.get("signal_status", "SHADOW_BLOCKED"),
        "signal_score": score,
        "signal_block_reasons": block_reasons,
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
        "block_reasons": block_reasons,
        "analysis": analysis,
    }
