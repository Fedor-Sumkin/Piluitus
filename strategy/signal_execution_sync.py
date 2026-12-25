"""Coordinate one execution outcome across the stock signal attribution surfaces."""
from __future__ import annotations

from collections.abc import Mapping, MutableSequence
from typing import Any

from strategy.signal_verdict_history import update_signal_verdict_execution

_ALLOWED_EXECUTION_STATUSES = frozenset({
    "PENDING", "OPENED", "ACCEPTED", "BLOCKED", "FAILED",
})


async def synchronize_signal_execution_update(
    *,
    candidate_id: str | None,
    verdict_id: str,
    update: Mapping[str, Any],
    verdict_history: MutableSequence[dict[str, Any]],
    shadow_tracker: Any,
    verdict_archive: Any,
    shadow_archive: Any = None,
) -> dict[str, bool]:
    """Apply a validated execution update to shadow, memory and durable history.

    The durable verdict archive is written first. A pending Shadow candidate is
    updated in place; if its horizons have completed, the durable Shadow archive
    records the late attribution against the same candidate/verdict identity.
    Identity errors are rejected before any mutation.
    """
    result = {
        "identity_valid": False,
        "shadow_attempted": False,
        "shadow_updated": False,
        "history_updated": False,
        "persisted": False,
        "consistent": False,
    }
    if (
        not isinstance(verdict_id, str)
        or not verdict_id.strip()
        or not isinstance(update, Mapping)
        or update.get("verdict_id") != verdict_id
    ):
        return result
    status = update.get("execution_status")
    if not isinstance(status, str) or status.strip().upper() not in _ALLOWED_EXECUTION_STATUSES:
        return result
    result["identity_valid"] = True

    # The durable archive is the authority for execution state. Do not publish
    # a newer in-memory/Shadow status when the durable write has failed: doing
    # so would make the current process disagree with the state recovered after
    # restart. Once the archive accepts the transition, update the projections.
    try:
        result["persisted"] = bool(
            await verdict_archive.persist_execution_update(verdict_id, update)
        )
    except Exception:
        result["persisted"] = False
    if not result["persisted"]:
        return result

    identifier = str(candidate_id or "").strip()
    if identifier:
        result["shadow_attempted"] = True
        try:
            result["shadow_updated"] = bool(
                shadow_tracker.update_execution_result(
                    identifier,
                    execution_status=status,
                    expected_verdict_id=verdict_id,
                )
            )
        except Exception:
            result["shadow_updated"] = False
        if not result["shadow_updated"] and shadow_archive is not None:
            try:
                result["shadow_updated"] = bool(await shadow_archive.update_execution_result(
                    identifier, expected_verdict_id=verdict_id, execution_status=status,
                ))
            except Exception:
                result["shadow_updated"] = False

    try:
        result["history_updated"] = bool(
            update_signal_verdict_execution(verdict_history, verdict_id, update)
        )
    except Exception:
        result["history_updated"] = False

    result["consistent"] = (
        result["history_updated"]
        and result["persisted"]
        and (not result["shadow_attempted"] or result["shadow_updated"])
    )
    return result
