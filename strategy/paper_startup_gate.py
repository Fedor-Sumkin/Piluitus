from __future__ import annotations

from collections.abc import Iterable, Mapping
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


def paper_session_resume_block_reasons(
    snapshot: object,
    *,
    unresolved_memory_positions: object = 0,
) -> list[str]:
    """Return fail-closed reasons when a persisted PAPER session is unsafe to resume."""
    if not isinstance(snapshot, Mapping):
        return ["Снимок PAPER-хранилища недоступен или имеет неверный формат."]

    reasons: list[str] = []
    try:
        stale_count = int(snapshot.get("paper_stale_count", 0) or 0)
    except (TypeError, ValueError, OverflowError):
        stale_count = -1
    if stale_count != 0:
        reasons.append(
            "Количество STALE_REVIEW-позиций не равно нулю или не может быть проверено."
        )

    for field, label in (
        ("live_trade_count", "LIVE-сделки"),
        ("live_history_count", "LIVE-история"),
        ("live_active_order_count", "LIVE-активные заявки"),
    ):
        try:
            count = int(snapshot.get(field, 0) or 0)
        except (TypeError, ValueError, OverflowError):
            count = -1
        if count != 0:
            reasons.append(f"Обнаружены записи {label} или их количество неизвестно.")

    try:
        unresolved_count = int(unresolved_memory_positions or 0)
    except (TypeError, ValueError, OverflowError):
        unresolved_count = -1
    if unresolved_count != 0:
        reasons.append(
            "В памяти процесса остаются неразрешённые PAPER-позиции или их количество неизвестно."
        )

    audit = snapshot.get("paper_session_audit")
    if not isinstance(audit, Mapping):
        reasons.append("Общий аудит PAPER-журнала недоступен.")
    elif audit.get("healthy") is not True:
        status = str(audit.get("status") or "UNKNOWN")
        issue_count = audit.get("issue_count", "UNKNOWN")
        reasons.append(
            f"Общий аудит PAPER-журнала не пройден (status={status}, issues={issue_count})."
        )

    return reasons
