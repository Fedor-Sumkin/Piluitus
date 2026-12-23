"""M1 closed-candle pattern qualification for deterministic signal scoring."""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any


def _number(metrics: Mapping[str, Any], key: str, default: float = 0.0) -> float:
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


def evaluate_m1_pattern(
    direction: str,
    metrics: Mapping[str, Any],
    *,
    now_monotonic: float,
    max_age_sec: float,
) -> dict[str, Any]:
    """Evaluate pattern identity, direction, freshness and its score contribution.

    Time and configured age are explicit inputs to keep this policy deterministic.
    Legacy fixtures without a quality score retain the original full 20-point weight.
    """
    side = str(direction or "").strip().upper()
    pattern_name = str(metrics.get("bar_pattern_name") or "").strip().upper()
    pattern_flags = {
        "M1_RANGE_BREAKOUT_BUY": ("bar_breakout_up", 1.0),
        "M1_RANGE_BREAKOUT_SELL": ("bar_breakout_down", -1.0),
        "M1_EMA_PULLBACK_BUY": ("bar_pullback_buy", 1.0),
        "M1_EMA_PULLBACK_SELL": ("bar_pullback_sell", -1.0),
    }
    pattern_confirmed = (
        _number(metrics, "bar_pattern_confirmed") >= 0.5
        and pattern_name in pattern_flags
        and _number(metrics, pattern_flags[pattern_name][0]) >= 0.5
        and _number(metrics, "bar_pattern_direction_code") * pattern_flags[pattern_name][1] >= 0.5
    )
    if pattern_confirmed:
        signal_at = _number(metrics, "_bar_pattern_signal_at_monotonic", -1.0)
        pattern_age = now_monotonic - signal_at if signal_at > 0.0 else math.inf
        pattern_confirmed = -0.25 <= pattern_age <= max_age_sec

    pattern_side = "BUY" if pattern_name.endswith("_BUY") else "SELL" if pattern_name.endswith("_SELL") else ""
    matching_pattern = bool(pattern_confirmed and pattern_side == side)
    trend_aligned = (
        _number(metrics, "bar_trend_up") >= 0.5
        if side == "BUY"
        else _number(metrics, "bar_trend_down") >= 0.5
    )

    hard_blocks: list[str] = []
    reasons: list[str] = []
    if matching_pattern:
        pattern_quality = _number(metrics, "bar_pattern_quality_score", 0.0)
        component = (
            round(20.0 * min(100.0, max(0.0, pattern_quality)) / 100.0, 2)
            if pattern_quality > 0.0 else 20.0
        )
        reasons.append("fresh_matching_m1_pattern_with_quality_score")
    elif pattern_confirmed and pattern_side and pattern_side != side:
        component = 0.0
        hard_blocks.append("m1_pattern_conflicts_with_candidate")
        reasons.append("fresh_m1_pattern_opposes_candidate")
    else:
        component = 0.0
        hard_blocks.append("fresh_matching_m1_pattern_required")
        reasons.append("fresh_matching_m1_pattern_required")

    return {
        "pattern_name": pattern_name,
        "pattern_confirmed": pattern_confirmed,
        "pattern_side": pattern_side,
        "matching_pattern": matching_pattern,
        "trend_aligned": trend_aligned,
        "component": component,
        "hard_blocks": hard_blocks,
        "reasons": reasons,
    }
