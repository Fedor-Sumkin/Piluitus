"""Bounded in-memory history helpers for deterministic signal verdicts."""
from __future__ import annotations

from collections.abc import Iterable, MutableSequence, Mapping
from copy import deepcopy
from typing import Any

from strategy.execution_status import (
    is_execution_status_transition_allowed,
    normalize_execution_status,
)


_EXECUTION_UPDATE_FIELDS = frozenset({
    "execution_status",
    "execution_message",
    "order_id",
    "executed_lots",
    "executed_shares",
    "actual_notional_rub",
    "execution_timestamp",
})


def append_signal_verdict(
    history: MutableSequence[dict[str, Any]],
    verdict: Mapping[str, Any],
    *,
    max_size: int,
) -> None:
    """Append a detached verdict snapshot and enforce the configured history bound."""
    limit = max(0, int(max_size))
    if limit == 0:
        history.clear()
        return
    history.append(deepcopy(dict(verdict)))
    if len(history) > limit:
        del history[:-limit]


def update_signal_verdict_execution(
    history: Iterable[dict[str, Any]],
    verdict_id: Any,
    update: Mapping[str, Any],
) -> bool:
    """Apply only execution-owned fields to the matching retained verdict."""
    if verdict_id is None or not isinstance(update, Mapping):
        return False
    update_verdict_id = update.get("verdict_id")
    if update_verdict_id is not None and update_verdict_id != verdict_id:
        return False
    detached_update = {
        key: deepcopy(value)
        for key, value in update.items()
        if key in _EXECUTION_UPDATE_FIELDS
    }
    if not detached_update:
        return False
    if "execution_status" in detached_update:
        proposed_status = normalize_execution_status(detached_update["execution_status"])
        if proposed_status is None:
            return False
        detached_update["execution_status"] = proposed_status
    for cached in history:
        if not isinstance(cached, dict) or cached.get("verdict_id") != verdict_id:
            continue
        update_ticker = update.get("ticker")
        cached_ticker = cached.get("ticker")
        if (
            isinstance(update_ticker, str)
            and isinstance(cached_ticker, str)
            and update_ticker.strip().upper() != cached_ticker.strip().upper()
        ):
            return False
        if "execution_status" in detached_update:
            current_status = cached.get("execution_status", "NOT_REQUESTED")
            if not is_execution_status_transition_allowed(
                current_status, detached_update["execution_status"],
            ):
                return False
        cached.update(detached_update)
        return True
    return False


def restore_signal_verdict_history(
    records: Iterable[Any],
    *,
    max_size: int,
) -> list[dict[str, Any]]:
    """Restore valid mapping records in chronological order, bounded to max_size."""
    restored = [deepcopy(dict(record)) for record in records if isinstance(record, Mapping)]
    limit = max(0, int(max_size))
    return restored[-limit:] if limit else []


def restore_signal_verdict_execution_updates(
    history: Iterable[dict[str, Any]],
    updates_by_verdict_id: Mapping[str, Any],
) -> int:
    """Reattach separately persisted execution outcomes to restored verdict snapshots.

    Materialize history once: callers may provide a one-shot iterator, while each
    update must search the same complete set of restored verdicts.
    """
    if not isinstance(updates_by_verdict_id, Mapping):
        return 0
    history_records = list(history)
    restored = 0
    for verdict in history_records:
        if not isinstance(verdict, dict):
            continue
        verdict_id = verdict.get("verdict_id")
        if not isinstance(verdict_id, str) or not verdict_id:
            continue
        update = updates_by_verdict_id.get(verdict_id)
        if not isinstance(update, Mapping):
            continue
        update_verdict_id = update.get("verdict_id")
        if update_verdict_id is not None and update_verdict_id != verdict_id:
            continue
        if update_signal_verdict_execution(history_records, verdict_id, update):
            restored += 1
    return restored
