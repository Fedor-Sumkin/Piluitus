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
    identifier = str(candidate_id or "").strip()
    if identifier:
        matching_verdicts = [
            row for row in verdict_history
            if isinstance(row, Mapping) and row.get("verdict_id") == verdict_id
        ]
        # A candidate-bound execution update must resolve to exactly one
        # retained verdict with the same immutable Shadow candidate identity.
        # Reject before durable publication so a mismatched update cannot
        # poison the verdict archive and later be replayed after restart.
        if (
            len(matching_verdicts) != 1
            or matching_verdicts[0].get("shadow_candidate_id") != identifier
        ):
            return result
        update_ticker = update.get("ticker")
        verdict_ticker = matching_verdicts[0].get("ticker")
        if (
            ("ticker" in update and (
                not isinstance(update_ticker, str) or not update_ticker.strip()
            ))
            or (verdict_ticker is not None and (
                not isinstance(verdict_ticker, str) or not verdict_ticker.strip()
            ))
        ):
            return result
        if (
            isinstance(update_ticker, str)
            and isinstance(verdict_ticker, str)
            and update_ticker.strip().upper() != verdict_ticker.strip().upper()
        ):
            return result
        expected_ticker = (
            update_ticker.strip() if isinstance(update_ticker, str) and update_ticker.strip()
            else verdict_ticker.strip() if isinstance(verdict_ticker, str) and verdict_ticker.strip()
            else None
        )
    else:
        expected_ticker = None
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

    if identifier:
        result["shadow_attempted"] = True
        tracker_updated = False
        archive_updated = False
        try:
            tracker_updated = bool(
                shadow_tracker.update_execution_result(
                    identifier,
                    execution_status=status,
                    expected_verdict_id=verdict_id,
                    expected_ticker=expected_ticker,
                )
            )
        except Exception:
            tracker_updated = False

        # The tracker owns in-flight candidates, while the archive owns already
        # completed labels. Both can contain the same candidate during the
        # transition from live observation to persisted outcome, so update both
        # independently rather than treating a tracker hit as an archive hit.
        if shadow_archive is not None:
            try:
                archive_updated = bool(await shadow_archive.update_execution_result(
                    identifier, expected_verdict_id=verdict_id, execution_status=status,
                    expected_ticker=expected_ticker,
                ))
            except Exception:
                archive_updated = False
        result["shadow_updated"] = tracker_updated or archive_updated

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
    # Preflight the complete restored history before mutating either Shadow
    # surface. Duplicate candidate or verdict identities make attribution
    # ambiguous; reject every row in the conflicting identity group.
    prepared: list[tuple[str, str, str, str | None]] = []
    candidate_counts: dict[str, int] = {}
    verdict_counts: dict[str, int] = {}
    for verdict in verdict_history:
        if not isinstance(verdict, Mapping):
            stats["invalid"] += 1
            continue
        candidate_id = verdict.get("shadow_candidate_id")
        # Empty candidate IDs represent verdicts that were never linked to
        # Shadow; they are outside this reconciliation stream. Non-string,
        # non-empty values remain candidate-bound but malformed.
        if candidate_id is None or candidate_id == "":
            continue
        stats["scanned"] += 1
        verdict_id = verdict.get("verdict_id")
        # Count every syntactically usable identity before validating the rest
        # of its row, so a malformed duplicate cannot leave a valid twin eligible.
        if isinstance(candidate_id, str) and candidate_id.strip():
            candidate_key = candidate_id.strip()
            candidate_counts[candidate_key] = candidate_counts.get(candidate_key, 0) + 1
        if isinstance(verdict_id, str) and verdict_id.strip():
            verdict_key = verdict_id.strip()
            verdict_counts[verdict_key] = verdict_counts.get(verdict_key, 0) + 1
        status = normalize_execution_status(verdict.get("execution_status"))
        ticker = verdict.get("ticker")
        if (
            not isinstance(candidate_id, str) or not candidate_id.strip()
            or not isinstance(verdict_id, str) or not verdict_id.strip()
            or status not in _ALLOWED_EXECUTION_STATUSES
            or (ticker is not None and (not isinstance(ticker, str) or not ticker.strip()))
        ):
            stats["invalid"] += 1
            continue
        candidate = candidate_id.strip()
        identifier = verdict_id.strip()
        expected_ticker = ticker.strip() if isinstance(ticker, str) and ticker.strip() else None
        prepared.append((candidate, identifier, status, expected_ticker))

    for candidate_id, verdict_id, status, expected_ticker in prepared:
        if candidate_counts[candidate_id] != 1 or verdict_counts[verdict_id] != 1:
            stats["invalid"] += 1
            continue
        tracker_updated = False
        archive_updated = False
        try:
            tracker_updated = bool(shadow_tracker.update_execution_result(
                candidate_id,
                execution_status=status,
                expected_verdict_id=verdict_id,
                expected_ticker=expected_ticker,
            ))
        except Exception:
            tracker_updated = False
        try:
            archive_updated = bool(await shadow_archive.update_execution_result(
                candidate_id,
                expected_verdict_id=verdict_id,
                execution_status=status,
                expected_ticker=expected_ticker,
            ))
        except Exception:
            archive_updated = False
        if tracker_updated or archive_updated:
            stats["reconciled"] += 1
        else:
            stats["missing"] += 1
    return stats
