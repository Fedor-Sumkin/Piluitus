"""Shared finite numeric parsing for deterministic signal metrics."""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any


def finite_value(value: Any, default: float = 0.0) -> float:
    """Convert supported scalar values, replacing invalid/non-finite values."""
    if isinstance(value, bool):
        return float(value)
    if not isinstance(value, (int, float, str)):
        return default
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return number if math.isfinite(number) else default


def finite_number(metrics: Mapping[str, Any], key: str, default: float = 0.0) -> float:
    """Parse a numeric metric using the established fallback semantics."""
    return finite_value(metrics.get(key, default), default)
