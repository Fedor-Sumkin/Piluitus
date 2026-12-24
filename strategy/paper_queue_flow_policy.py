"""Pure PAPER policy for persistent queue/trade-flow contradictions."""
from __future__ import annotations

import math
from typing import Any


def _finite_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def build_paper_queue_flow_conflict_reason(
    *,
    paper_mode: bool,
    guard_enabled: bool,
    conflict_detected: bool,
    queue_imbalance: Any,
    trade_flow_imbalance: Any,
) -> str:
    """Return a block reason only when the PAPER guard and conflict are active."""
    if not paper_mode or not guard_enabled or not conflict_detected:
        return ""

    queue = _finite_number(queue_imbalance)
    flow = _finite_number(trade_flow_imbalance)
    if queue is not None and flow is not None:
        return (
            "Устойчивый дисбаланс очереди 5s противоречит агрессивному потоку сделок 30s "
            f"(queue={queue:+.3f}, flow={flow:+.3f}); PAPER-вход заблокирован."
        )
    return "Устойчивый дисбаланс очереди противоречит потоку сделок; PAPER-вход заблокирован."
