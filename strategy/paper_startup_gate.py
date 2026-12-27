from __future__ import annotations

from collections.abc import Iterable
from typing import Any


def apply_paper_startup_integrity_gate(
    execution_engine: Any,
    failures: Iterable[object],
) -> dict[str, Any]:
    """Latch PAPER maintenance whenever a critical startup integrity check fails.

    This gate never clears an existing maintenance lock. It only confirms that
    startup integrity checks passed when no prior lock is active.
    """
    reasons: list[str] = []
    seen: set[str] = set()
    for failure in failures:
        reason = str(failure or "").strip()
        if reason and reason not in seen:
            reasons.append(reason)
            seen.add(reason)

    already_locked = bool(getattr(execution_engine, "_maintenance_active", False))
    existing_reason = str(getattr(execution_engine, "_maintenance_reason", "") or "").strip()
    if already_locked and not reasons:
        reasons.append(existing_reason or "Ранее установленная блокировка PAPER-обслуживания активна.")

    if reasons:
        execution_engine._maintenance_active = True
        execution_engine._maintenance_reason = (
            "PAPER startup integrity gate: " + " | ".join(reasons)
        )
        return {"ready": False, "reasons": reasons}

    return {"ready": True, "reasons": []}
