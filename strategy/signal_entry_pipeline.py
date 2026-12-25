"""Orchestrate deterministic signal evaluation and existing entry evidence guards.

The pipeline joins two independent contracts without granting execution
authorization. Risk, sizing, session and execution controls remain downstream.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from strategy.candidate_pipeline import validate_candidate_entry
from strategy.signal_runtime import build_signal_runtime_result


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
    runtime = (
        dict(signal_runtime_result)
        if isinstance(signal_runtime_result, Mapping)
        else build_signal_runtime_result(direction, evidence)
    )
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
