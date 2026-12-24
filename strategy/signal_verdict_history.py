"""Bounded in-memory history helpers for deterministic signal verdicts."""
from __future__ import annotations

from collections.abc import Iterable, MutableSequence, Mapping
from copy import deepcopy
from typing import Any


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
    """Apply execution metadata to the matching in-memory verdict, if retained."""
    if verdict_id is None or not isinstance(update, Mapping):
        return False
    update_verdict_id = update.get("verdict_id")
    if update_verdict_id is not None and update_verdict_id != verdict_id:
        return False
    detached_update = deepcopy(dict(update))
    # The cache identity is authoritative; execution metadata may enrich it,
    # but must never re-key a verdict.
    detached_update.pop("verdict_id", None)
    for cached in history:
        if isinstance(cached, dict) and cached.get("verdict_id") == verdict_id:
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
