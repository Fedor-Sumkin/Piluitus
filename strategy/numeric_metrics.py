"""Shared finite numeric parsing for deterministic signal metrics."""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any


def finite_number(metrics: Mapping[str, Any], key: str, default: float = 0.0) -> float:
    """Parse a numeric metric using the established fallback semantics."""
    value = metrics.get(key, default)
    if isinstance(value, bool):
        return float(value)
    if not isinstance(value, (int, float, str)):
        return default
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return number if math.isfinite(number) else default
