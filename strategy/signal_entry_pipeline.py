"""Orchestrate deterministic signal evaluation and existing entry evidence guards.

The pipeline joins two independent contracts without granting execution
authorization. Risk, sizing, session and execution controls remain downstream.
"""
from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from typing import Any

from strategy.candidate_pipeline import validate_candidate_entry
from strategy.signal_runtime import build_signal_runtime_result


def _validated_runtime(
    direction: str,
    evidence: Mapping[str, Any] | None,
    supplied: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Accept only a complete, internally consistent precomputed runtime result."""
    if supplied is None:
        return build_signal_runtime_result(direction, evidence)
    if not isinstance(supplied, Mapping):
        supplied = {}

    runtime = dict(supplied)
    evaluation = runtime.get("evaluation")
    decision = runtime.get("decision")
    blocks = runtime.get("block_reasons")
    evaluation_blocks = (
        evaluation.get("signal_block_reasons")
        if isinstance(evaluation, Mapping) else None
    )
    score = runtime.get("score")
    try:
        score_is_finite = (
            isinstance(score, (int, float))
            and not isinstance(score, bool)
            and math.isfinite(float(score))
        )
    except (TypeError, ValueError, OverflowError):
        score_is_finite = False
    valid = (
        isinstance(evaluation, Mapping)
        and isinstance(decision, str)
        and decision in {"BUY", "SELL", "HOLD"}
        and evaluation.get("signal_decision") == decision
        and evaluation.get("signal_status") == (
            "SHADOW_PASS" if decision in {"BUY", "SELL"} else "SHADOW_BLOCKED"
        )
        and evaluation.get("authorization") == "SHADOW_ONLY"
        and evaluation.get("execution_authorized") is False
        and runtime.get("reason_code") not in (None, "")
        and isinstance(blocks, (list, tuple))
        and isinstance(evaluation_blocks, (list, tuple))
        and list(evaluation_blocks) == list(blocks)
        and score_is_finite
    )
    if decision in {"BUY", "SELL"}:
        valid = (
            valid
            and evaluation.get("strategy_eligible") is True
            and not blocks
            and float(score) >= 0.0
        )
    else:
        valid = valid and evaluation.get("strategy_eligible") is False

    if valid:
        return runtime

    # A caller-supplied result is a trust boundary. Malformed or contradictory
    # state cannot reach the entry guard as a directional decision.
    reason = "INVALID_PRECOMPUTED_SIGNAL_RUNTIME"
    failed_evaluation = dict(evaluation) if isinstance(evaluation, Mapping) else {}
    failed_evaluation.update({
        "signal_decision": "HOLD",
        "signal_status": "SHADOW_BLOCKED",
        "signal_block_reasons": [reason],
        "signal_reason_code": reason,
        "strategy_eligible": False,
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
    })
    analysis = dict(runtime.get("analysis")) if isinstance(runtime.get("analysis"), Mapping) else {}
    analysis.update({
        "final_decision": "HOLD",
        "signal_decision": "HOLD",
        "signal_status": "SHADOW_BLOCKED",
        "signal_block_reasons": [reason],
        "signal_reason_code": reason,
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
    })
    return {
        **runtime,
        "evaluation": failed_evaluation,
        "decision": "HOLD",
        "reason_code": reason,
        "score": 0.0,
        "block_reasons": [reason],
        "analysis": analysis,
    }


def evaluate_signal_entry_pipeline(
    direction: str,
    evidence: Mapping[str, Any] | None,
    *,
    paper_mode: bool,
    require_strategy_quality: bool,
    queue_flow_conflict_reason: Callable[
        [str, Mapping[str, Any] | None], str
    ] | None = None,
    signal_runtime_result: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Evaluate the deterministic signal, then apply independent entry guards."""
    runtime = _validated_runtime(direction, evidence, signal_runtime_result)
    decision = str(runtime.get("decision") or "HOLD").strip().upper()

    try:
        entry = validate_candidate_entry(
            decision,
            direction,
            evidence,
            paper_mode=paper_mode,
            require_strategy_quality=require_strategy_quality,
            queue_flow_conflict_reason=queue_flow_conflict_reason,
        )
    except Exception:
        entry = {
            "valid": False,
            "reason": "SIGNAL_ENTRY_PIPELINE_ERROR",
            "status": "SIGNAL_ENTRY_PIPELINE_ERROR",
        }

    if (
        not isinstance(entry, Mapping)
        or not isinstance(entry.get("valid"), bool)
        or not isinstance(entry.get("status"), str)
    ):
        entry = {
            "valid": False,
            "reason": "SIGNAL_ENTRY_PIPELINE_INVALID_RESULT",
            "status": "SIGNAL_ENTRY_PIPELINE_INVALID_RESULT",
        }
    else:
        entry = {
            "valid": entry["valid"],
            "reason": str(entry.get("reason") or ""),
            "status": entry["status"],
        }

    return {
        "signal_runtime": runtime,
        "entry_validation": entry,
        "entry_eligible": decision in {"BUY", "SELL"} and entry["valid"],
        "execution_authorized": False,
    }
