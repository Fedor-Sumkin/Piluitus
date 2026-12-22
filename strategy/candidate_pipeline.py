"""Deterministic candidate evidence validation shared by the stock runtime.

This module applies the existing entry-evidence guards. It does not create
signals, alter strategy thresholds, or authorize execution by itself.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from signal_guard import validate_entry_evidence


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
    sizing, session-generation checks, and order execution.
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
        conflict = str(queue_flow_conflict_reason(side, metrics) or "").strip()
        if conflict:
            return {"valid": False, "reason": conflict, "status": "QUEUE_FLOW_CONFLICT"}

    valid, reason = validate_entry_evidence(
        side,
        metrics,
        paper_mode=bool(paper_mode),
        require_strategy_quality=bool(require_strategy_quality),
    )
    return {
        "valid": bool(valid),
        "reason": str(reason or ""),
        "status": "PASS" if valid else "EVIDENCE_BLOCKED",
    }
