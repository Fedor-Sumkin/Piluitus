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
    if verdict_id is None:
        return False
    for cached in history:
        if isinstance(cached, dict) and cached.get("verdict_id") == verdict_id:
            cached.update(deepcopy(dict(update)))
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
