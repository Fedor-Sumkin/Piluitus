"""Directional queue and aggressor-flow qualification policy."""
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


def has_queue_trade_flow_conflict(direction: str, metrics: Mapping[str, Any] | None) -> bool:
    """Detect only a fresh supporting queue opposed by fresh aggressor flow.

    Missing, warming-up, stale, or invalid measurements are not a conflict.
    This narrow predicate remains independently consumable by the PAPER guard.
    """
    side = str(direction or "").strip().upper()
    if side not in {"BUY", "SELL"} or not isinstance(metrics, Mapping):
        return False

    max_age = min(5.0, max(0.25, _number(metrics, "bbo_max_age_sec", 2.0)))
    queue_available = (
        _number(metrics, "queue_imbalance_5s_available") >= 0.5
        and _number(metrics, "queue_imbalance_available") >= 0.5
        and _number(metrics, "order_book_valid") >= 0.5
    )
    queue_age = _number(metrics, "queue_imbalance_5s_age_sec", math.inf)
    queue_imbalance = _number(metrics, "queue_imbalance_5s", math.nan)
    queue_coverage = _number(metrics, "queue_imbalance_5s_coverage_sec")
    flow_age = _number(metrics, "trade_metrics_age_sec", math.inf)
    flow_ready = _number(metrics, "trade_data_ready") >= 0.5 and 0.0 <= flow_age <= 5.0
    flow_imbalance = _number(metrics, "trade_flow_imbalance_30s", math.nan)
    if (
        not queue_available or queue_age < 0.0 or queue_age > max_age
        or not math.isfinite(queue_imbalance) or queue_coverage < 1.0
        or not flow_ready or not math.isfinite(flow_imbalance)
    ):
        return False

    signed_queue = queue_imbalance if side == "BUY" else -queue_imbalance
    signed_flow = flow_imbalance if side == "BUY" else -flow_imbalance
    return signed_queue >= 0.10 and signed_flow <= -0.10


def evaluate_queue_flow_confirmation(
    direction: str,
    metrics: Mapping[str, Any],
    readiness: Mapping[str, Any],
) -> dict[str, Any]:
    """Score directional queue/flow evidence using precomputed readiness facts."""
    side = str(direction or "").strip().upper()
    queue_available = bool(readiness["queue_available"])
    queue_age = float(readiness["queue_age"])
    queue_imbalance = float(readiness["queue_imbalance"])
    queue_coverage = float(readiness["queue_coverage"])
    flow_ready = bool(readiness["flow_ready"])
    flow_imbalance = float(readiness["flow_imbalance"])
    max_age = float(readiness["max_age"])
    reasons: list[str] = []
    hard_blocks: list[str] = []

    if (
        not queue_available or queue_age < 0.0 or queue_age > max_age
        or not math.isfinite(queue_imbalance) or queue_coverage < 1.0
    ):
        queue_component = 0.0
        flow_component = 0.0
        reasons.append("time_weighted_queue_imbalance_warmup_or_stale")
    else:
        signed_queue = queue_imbalance if side == "BUY" else -queue_imbalance
        if signed_queue >= 0.25:
            queue_component = 12.0
            reasons.append("persistent_best_queue_imbalance_strongly_supports_side")
        elif signed_queue >= 0.10:
            queue_component = 9.0
            reasons.append("persistent_best_queue_imbalance_supports_side")
        elif signed_queue > 0.0:
            queue_component = 6.0
            reasons.append("persistent_best_queue_imbalance_weak_support")
        elif signed_queue >= -0.10:
            queue_component = 3.0
            reasons.append("time_weighted_queue_imbalance_neutral")
        else:
            queue_component = -3.0
            reasons.append("time_weighted_queue_imbalance_opposes_side")

        if flow_ready and math.isfinite(flow_imbalance):
            signed_flow = flow_imbalance if side == "BUY" else -flow_imbalance
            if signed_flow >= 0.25:
                flow_component = 8.0
                reasons.append("aggressor_trade_flow_strongly_confirms_side")
            elif signed_flow >= 0.10:
                flow_component = 6.0
                reasons.append("aggressor_trade_flow_confirms_side")
            elif signed_flow > 0.0:
                flow_component = 4.0
                reasons.append("aggressor_trade_flow_weakly_confirms_side")
            elif signed_flow >= -0.10:
                flow_component = 2.0
                reasons.append("aggressor_trade_flow_neutral")
            else:
                flow_component = 0.0
                reasons.append("aggressor_trade_flow_opposes_side")
            if has_queue_trade_flow_conflict(side, metrics):
                hard_blocks.append("queue_trade_flow_conflict")
        else:
            flow_component = 0.0
            hard_blocks.append("trade_flow_unavailable_or_stale")
            reasons.append("aggressor_trade_flow_unavailable_or_stale")

    return {
        "queue_component": queue_component,
        "flow_component": flow_component,
        "reasons": reasons,
        "hard_blocks": hard_blocks,
    }
