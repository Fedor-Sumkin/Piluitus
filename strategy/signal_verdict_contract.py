"""Canonical validation and snapshot contract for deterministic Signal Verdicts."""
from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from typing import Any

from strategy.execution_status import normalize_execution_status

_SIGNAL_DECISIONS = frozenset({"BUY", "SELL", "HOLD"})
_SIGNAL_STATUSES = frozenset({"APPROVED", "BLOCKED", "NO_ENTRY"})


def build_signal_verdict_contract(verdict: Mapping[str, Any]) -> dict[str, Any]:
    """Validate core verdict invariants and return an isolated canonical snapshot.

    This is a schema boundary, not a strategy decision-maker: it never changes
    BUY/SELL/HOLD, scores, thresholds, or execution permissions.
    """
    if not isinstance(verdict, Mapping):
        raise ValueError("SIGNAL_VERDICT_NOT_A_MAPPING")

    snapshot = deepcopy(dict(verdict))
    verdict_id = snapshot.get("verdict_id")
    ticker = snapshot.get("ticker")
    if not isinstance(verdict_id, str) or not verdict_id.strip():
        raise ValueError("SIGNAL_VERDICT_ID_MISSING")
    if not isinstance(ticker, str) or not ticker.strip():
        raise ValueError("SIGNAL_VERDICT_TICKER_MISSING")

    decision = snapshot.get("decision")
    candidate_decision = snapshot.get("candidate_decision")
    signal_decision = snapshot.get("signal_decision")
    if not isinstance(decision, str) or decision not in _SIGNAL_DECISIONS:
        raise ValueError("SIGNAL_VERDICT_DECISION_INVALID")
    if not isinstance(candidate_decision, str) or candidate_decision not in _SIGNAL_DECISIONS:
        raise ValueError("SIGNAL_VERDICT_CANDIDATE_DECISION_INVALID")
    if signal_decision != decision:
        raise ValueError("SIGNAL_VERDICT_SIGNAL_DECISION_MISMATCH")

    expected_status = (
        "APPROVED" if decision in {"BUY", "SELL"}
        else "BLOCKED" if candidate_decision in {"BUY", "SELL"}
        else "NO_ENTRY"
    )
    status = snapshot.get("signal_status")
    if not isinstance(status, str) or status not in _SIGNAL_STATUSES or status != expected_status:
        raise ValueError("SIGNAL_VERDICT_STATUS_INCONSISTENT")

    execution_status = normalize_execution_status(snapshot.get("execution_status"))
    if execution_status is None:
        raise ValueError("SIGNAL_VERDICT_EXECUTION_STATUS_INVALID")

    if decision in {"BUY", "SELL"} and candidate_decision != decision:
        raise ValueError("SIGNAL_VERDICT_DIRECTION_MISMATCH")

    blocks = snapshot.get("signal_block_reasons", [])
    if not isinstance(blocks, (list, tuple)):
        raise ValueError("SIGNAL_VERDICT_BLOCK_REASONS_INVALID")

    candidate_id = snapshot.get("shadow_candidate_id")
    if candidate_id is not None and (
        not isinstance(candidate_id, str) or not candidate_id.strip()
    ):
        raise ValueError("SIGNAL_VERDICT_SHADOW_CANDIDATE_ID_INVALID")

    snapshot.update({
        "verdict_contract_version": 1,
        "verdict_id": verdict_id.strip(),
        "ticker": ticker.strip().upper(),
        "decision": decision,
        "candidate_decision": candidate_decision,
        "signal_decision": signal_decision,
        "signal_status": status,
        "execution_status": execution_status,
        "signal_block_reasons": [str(reason) for reason in blocks],
        "shadow_candidate_id": candidate_id.strip() if candidate_id else None,
    })
    if "shadow_linked" in snapshot:
        snapshot["shadow_linked"] = bool(snapshot["shadow_linked"])
    return snapshot
