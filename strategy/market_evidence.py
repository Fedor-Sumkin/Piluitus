"""Deterministic market-evidence classifiers shared by trading and research.

These helpers classify point-in-time market observations. They do not generate
orders, infer missing data, or authorize execution.
"""
from __future__ import annotations

import math
import os
from collections.abc import Mapping
from typing import Any


def _metric_number(metrics: Mapping[str, Any], key: str, default: float = math.nan) -> float:
    value = metrics.get(key)
    if isinstance(value, bool):
        return float(value)
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return number if math.isfinite(number) else default


def classify_m1_evidence_state(metrics: object, candidate_direction: str) -> str:
    """Classify closed M1 evidence as aligned/opposite/neutral/unavailable."""
    direction = str(candidate_direction or "").strip().upper()
    if direction not in {"BUY", "SELL"} or not isinstance(metrics, Mapping):
        return "UNAVAILABLE"

    bar_count = _metric_number(metrics, "bar_count", 0.0)
    atr_periods = _metric_number(metrics, "bar_atr_periods", 0.0)
    atr_age = _metric_number(metrics, "bar_atr_age_sec", math.nan)
    try:
        max_atr_age = max(1.0, float(os.getenv("PILUITUS_ATR_MAX_AGE_SEC", "120")))
    except (TypeError, ValueError, OverflowError):
        max_atr_age = 120.0
    if not math.isfinite(max_atr_age):
        max_atr_age = 120.0
    if (
        not math.isfinite(atr_age) or atr_age < 0.0
        or atr_age > max_atr_age or atr_periods < 5.0
    ):
        return "UNAVAILABLE"

    pattern_confirmed = _metric_number(
        metrics, "bar_pattern_confirmed",
        _metric_number(metrics, "m1_pattern_confirmed", 0.0),
    ) >= 0.5
    pattern_direction = _metric_number(
        metrics, "bar_pattern_direction_code",
        _metric_number(metrics, "m1_pattern_direction_code", 0.0),
    )
    if pattern_confirmed and pattern_direction in {-1.0, 1.0}:
        matching = (
            direction == "BUY" and pattern_direction > 0.0
        ) or (
            direction == "SELL" and pattern_direction < 0.0
        )
        return "ALIGNED" if matching else "OPPOSITE"

    # EMA9/EMA21 are not meaningful until 21 contiguous closed M1 bars exist.
    if bar_count < 21.0:
        return "UNAVAILABLE"
    trend_up = _metric_number(
        metrics, "bar_trend_up", _metric_number(metrics, "m1_trend_up", 0.0)
    ) >= 0.5
    trend_down = _metric_number(
        metrics, "bar_trend_down", _metric_number(metrics, "m1_trend_down", 0.0)
    ) >= 0.5
    if trend_up and trend_down:
        return "UNAVAILABLE"
    if direction == "BUY":
        if trend_down:
            return "OPPOSITE"
        if trend_up:
            return "ALIGNED"
    else:
        if trend_up:
            return "OPPOSITE"
        if trend_down:
            return "ALIGNED"
    return "NEUTRAL"
