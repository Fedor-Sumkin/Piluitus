"""Coordinate execution outcomes across stock signal attribution surfaces."""
from __future__ import annotations

from collections.abc import Mapping, MutableSequence
from typing import Any

from strategy.execution_status import normalize_execution_status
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
    """Apply a validated execution update to Shadow, memory and durable history."""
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
    status = normalize_execution_status(update.get("execution_status"))
    if status not in _ALLOWED_EXECUTION_STATUSES:
        return result
    result["identity_valid"] = True

    # Durable verdict state is authoritative. Never publish an uncommitted state.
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


async def reconcile_signal_execution_updates(
    *,
    verdict_history: MutableSequence[dict[str, Any]],
    shadow_tracker: Any,
    shadow_archive: Any,
) -> dict[str, int]:
    """Replay durable verdict execution states into restored Shadow attribution.

    This closes the cross-store recovery gap after a process restart: verdict
    execution updates are restored independently from completed Shadow labels.
    Candidate and verdict identities are checked by the same update methods used
    during live synchronization. Missing/evicted candidates are reported, never
    guessed or attached to another label.
    """
    stats = {"scanned": 0, "reconciled": 0, "missing": 0, "invalid": 0}
    for verdict in verdict_history:
        if not isinstance(verdict, Mapping):
            stats["invalid"] += 1
            continue
        candidate_id = verdict.get("shadow_candidate_id")
        verdict_id = verdict.get("verdict_id")
        status = normalize_execution_status(verdict.get("execution_status"))
        if not isinstance(candidate_id, str) or not candidate_id.strip():
            continue
        stats["scanned"] += 1
        if (
            not isinstance(verdict_id, str) or not verdict_id.strip()
            or status not in _ALLOWED_EXECUTION_STATUSES
        ):
            stats["invalid"] += 1
            continue
        updated = False
        try:
            updated = bool(shadow_tracker.update_execution_result(
                candidate_id,
                execution_status=status,
                expected_verdict_id=verdict_id,
            ))
        except Exception:
            updated = False
        if not updated:
            try:
                updated = bool(await shadow_archive.update_execution_result(
                    candidate_id,
                    expected_verdict_id=verdict_id,
                    execution_status=status,
                ))
            except Exception:
                updated = False
        if updated:
            stats["reconciled"] += 1
        else:
            stats["missing"] += 1
    return stats
