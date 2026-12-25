"""Orchestrate durable Signal Verdict and Shadow recovery after process restart."""
from __future__ import annotations

from collections.abc import MutableSequence
from typing import Any


async def restore_signal_shadow_lifecycle(
    *,
    verdict_archive: Any,
    shadow_archive: Any,
    verdict_history: MutableSequence[dict[str, Any]],
    mode: str,
    active_session: str,
) -> dict[str, dict[str, int]]:
    """Restore Shadow outcomes, then verdict metadata, then reconcile both stores.

    Ordering is deliberate: completed Shadow labels must be available before
    verdict execution updates are replayed. Either archive restore failure
    propagates and prevents reconciliation against a partial startup snapshot.
    """
    # A failed Shadow restore must abort startup reconciliation. The archive's
    # default non-strict mode remains available to diagnostic/manual callers.
    shadow_restore = await shadow_archive.restore(
        mode=mode,
        active_session=active_session,
        strict=True,
    )
    verdict_restore = await verdict_archive.restore(verdict_history)
    reconciliation = await reconcile_signal_execution_updates(
        verdict_history=verdict_history,
        shadow_tracker=shadow_archive.tracker,
        shadow_archive=shadow_archive,
    )
    return {
        "shadow_restore": shadow_restore,
        "verdict_restore": verdict_restore,
        "reconciliation": reconciliation,
    }


async def reconcile_signal_execution_updates(
    *,
    verdict_history: MutableSequence[dict[str, Any]],
    shadow_tracker: Any,
    shadow_archive: Any,
) -> dict[str, int]:
    """Replay restored execution states into in-memory and completed Shadow data."""
    from strategy.signal_execution_sync import reconcile_signal_execution_updates as reconcile

    return await reconcile(
        verdict_history=verdict_history,
        shadow_tracker=shadow_tracker,
        shadow_archive=shadow_archive,
    )
