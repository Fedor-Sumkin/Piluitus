"""Bounded sizing for deterministic market-data processing workers."""
from __future__ import annotations


def _positive_int(value: object, default: int) -> int:
    if isinstance(value, bool):
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return max(1, parsed)


def effective_market_worker_count(
    configured_workers: object = 3,
    *,
    hard_max: int = 4,
) -> int:
    """Clamp market workers independently of any external model capacity."""
    safe_hard_max = max(1, min(4, _positive_int(hard_max, 4)))
    requested = _positive_int(configured_workers, 3)
    return max(1, min(requested, safe_hard_max))
