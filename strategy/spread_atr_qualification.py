"""Spread-to-ATR qualification policy for deterministic signal scoring."""
from __future__ import annotations

import math
from typing import Any


def _finite_number(value: Any) -> float:
    if isinstance(value, bool):
        return float(value)
    if not isinstance(value, (int, float, str)):
        return math.nan
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return math.nan
    return number if math.isfinite(number) else math.nan


def normalize_max_spread_atr_ratio(configured_value: Any) -> float:
    """Normalize the configured hard limit with the legacy fallback and clamp."""
    try:
        maximum = float(configured_value)
    except (TypeError, ValueError, OverflowError):
        maximum = 0.50
    if not math.isfinite(maximum) or maximum <= 0.0:
        maximum = 0.50
    return min(2.0, max(0.05, maximum))


def evaluate_spread_atr(
    *,
    spread_pct: Any,
    atr_pct: Any,
    configured_max_ratio: Any = "0.50",
) -> dict[str, Any]:
    """Return spread/ATR ratio, score contribution, reasons and hard blocks.

    Scoring breakpoints and configured hard-limit semantics preserve the
    previous evaluator contract. Invalid measurements fail closed.
    """
    spread = _finite_number(spread_pct)
    atr = _finite_number(atr_pct)
    maximum = normalize_max_spread_atr_ratio(configured_max_ratio)
    hard_blocks: list[str] = []
    if not math.isfinite(atr) or atr <= 0.0 or not math.isfinite(spread) or spread < 0.0:
        ratio = math.inf
        hard_blocks.append("spread_atr_unavailable")
    else:
        ratio = spread / atr

    if math.isfinite(ratio) and ratio > maximum:
        hard_blocks.append("spread_to_atr_above_limit")

    if ratio <= 0.10:
        component = 15.0
    elif ratio <= 0.20:
        component = 12.0
    elif ratio <= 0.35:
        component = 8.0
    elif ratio <= 0.50:
        component = 4.0
    else:
        component = 0.0

    reasons = (
        ["spread_to_atr_ratio=%.3f" % ratio]
        if math.isfinite(ratio) else ["spread_to_atr_ratio_unavailable"]
    )
    return {
        "ratio": ratio,
        "max_ratio": maximum,
        "component": component,
        "hard_blocks": hard_blocks,
        "reasons": reasons,
    }
