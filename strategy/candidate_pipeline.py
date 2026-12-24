"""Deterministic candidate evidence validation shared by the stock runtime.

This module applies the existing entry-evidence guards. It does not create
signals, alter strategy thresholds, or authorize execution by itself.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from signal_guard import validate_entry_evidence


def _blocked(reason: str, status: str) -> dict[str, Any]:
    return {"valid": False, "reason": reason, "status": status}


def validate_candidate_entry(
    decision: str,
    candidate_direction: str,
    evidence: Mapping[str, Any] | None,
    *,
    paper_mode: bool,
    require_strategy_quality: bool,
    queue_flow_conflict_reason: Callable[[str, Mapping[str, Any] | None], str] | None = None,
) -> dict[str, Any]:
    """Run directional-consistency and existing measurable entry guards.

    Non-directional decisions are not evaluated, matching the runtime's
    previous behavior. The caller retains responsibility for risk checks,
    sizing, session-generation checks, and order execution. Guard failures,
    exceptions and malformed guard results fail closed.
    """
    side = str(decision or "").strip().upper()
    candidate = str(candidate_direction or "").strip().upper()
    metrics = evidence if isinstance(evidence, Mapping) else {}

    if side not in {"BUY", "SELL"}:
        return {"valid": True, "reason": "", "status": "NOT_APPLICABLE"}

    if candidate in {"BUY", "SELL"} and side != candidate:
        return {
            "valid": False,
            "reason": (
                f"Противоположное направление запрещено: локально подтверждён {candidate}, "
                f"модель предложила {side}."
            ),
            "status": "DIRECTION_MISMATCH",
        }

    if queue_flow_conflict_reason is not None:
        try:
            conflict = queue_flow_conflict_reason(side, metrics)
        except Exception:
            return _blocked("QUEUE_FLOW_CHECK_ERROR", "QUEUE_FLOW_CHECK_ERROR")
        if conflict is not None and not isinstance(conflict, str):
            return _blocked(
                "QUEUE_FLOW_CHECK_INVALID_RESULT",
                "QUEUE_FLOW_CHECK_INVALID_RESULT",
            )
        if isinstance(conflict, str) and conflict.strip():
            return {
                "valid": False,
                "reason": conflict.strip(),
                "status": "QUEUE_FLOW_CONFLICT",
            }

    try:
        guard_result = validate_entry_evidence(
            side,
            metrics,
            paper_mode=bool(paper_mode),
            require_strategy_quality=bool(require_strategy_quality),
        )
    except Exception:
        return _blocked("ENTRY_EVIDENCE_CHECK_ERROR", "ENTRY_EVIDENCE_CHECK_ERROR")

    if (
        not isinstance(guard_result, tuple)
        or len(guard_result) != 2
        or not isinstance(guard_result[0], bool)
        or not isinstance(guard_result[1], str)
    ):
        return _blocked(
            "ENTRY_EVIDENCE_CHECK_INVALID_RESULT",
            "ENTRY_EVIDENCE_CHECK_INVALID_RESULT",
        )

    valid, reason = guard_result
    if not valid:
        return {
            "valid": False,
            "reason": reason.strip(),
            "status": "EVIDENCE_BLOCKED",
        }
    return {"valid": True, "reason": "", "status": "PASS"}
