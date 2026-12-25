"""Coordinate deterministic signal-verdict attribution and durable publication."""
from __future__ import annotations

from collections.abc import MutableMapping, MutableSequence
from copy import deepcopy
from typing import Any

from strategy.signal_verdict_history import append_signal_verdict


def link_signal_verdict_to_shadow(
    verdict: MutableMapping[str, Any],
    *,
    candidate_id: str | None,
    shadow_tracker: Any,
) -> bool:
    """Attach a verdict to its Shadow candidate and annotate the same payload."""
    identifier = str(candidate_id or "").strip()
    if not identifier:
        verdict["shadow_linked"] = False
        return False

    # The event payload and canonical verdict are separate runtime surfaces.
    # Never attach a valid verdict to a different candidate if those identities
    # drift during orchestration or a retry.
    verdict_candidate_id = verdict.get("shadow_candidate_id")
    if (
        verdict_candidate_id is not None
        and (
            not isinstance(verdict_candidate_id, str)
            or verdict_candidate_id.strip() != identifier
        )
    ):
        verdict["shadow_linked"] = False
        verdict["shadow_link_error"] = "CANDIDATE_IDENTITY_MISMATCH"
        return False

    try:
        linked = bool(shadow_tracker.attach_signal_verdict(
            identifier,
            verdict_id=verdict.get("verdict_id"),
            engine_version=str(verdict.get("signal_engine_version") or "stock-signal-v1"),
            decision=str(verdict.get("signal_decision") or verdict.get("decision") or "HOLD"),
            signal_status=str(verdict.get("signal_status") or "SHADOW_BLOCKED"),
            signal_score=verdict.get("signal_score"),
            block_reasons=verdict.get("signal_block_reasons", []),
            reason_code=str(verdict.get("signal_reason_code") or "NOT_PROVIDED"),
            execution_status=str(verdict.get("execution_status") or "NOT_REQUESTED"),
            candidate_decision=verdict.get("candidate_decision"),
            verdict_status=verdict.get("signal_status"),
        ))
    except Exception as exc:
        # Shadow attribution is diagnostic. A tracker fault must not discard the
        # canonical verdict or abort the downstream durable-publication path.
        verdict["shadow_link_error"] = type(exc).__name__
        linked = False
    verdict["shadow_linked"] = linked
    return linked


async def persist_signal_verdict_lifecycle(
    verdict: MutableMapping[str, Any],
    *,
    history: MutableSequence[dict[str, Any]],
    max_size: int,
    archive: Any,
) -> dict[str, bool]:
    """Publish a detached history snapshot, then durably persist the same verdict.

    History remains available in memory if the durable archive reports failure,
    matching the runtime's existing degraded-mode behavior.
    """
    snapshot = deepcopy(dict(verdict))
    append_signal_verdict(history, snapshot, max_size=max_size)
    try:
        persisted = bool(await archive.persist_verdict(snapshot))
    except Exception:
        # Keep the established degraded mode: history remains available in
        # memory and the caller receives an explicit non-durable result.
        persisted = False
    return {"history_appended": bool(max_size > 0), "persisted": persisted}
