"""Pure calculation of planned-move economics for shadow candidates.

The helper normalizes only the four existing entry metrics and preserves the
model-v3 definitions. It does not infer missing costs or authorize execution.
"""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any


def _finite_metric(metrics: Mapping[str, Any], key: str, default: float = math.nan) -> float:
    if key not in metrics:
        return default
    try:
        value = float(metrics[key])
    except (TypeError, ValueError, OverflowError):
        return math.nan
    return value if math.isfinite(value) else math.nan


def calculate_economic_metrics(metrics: Mapping[str, Any]) -> dict[str, float | bool]:
    """Return normalized economic metrics; unavailable inputs fail closed."""
    minimum_favorable_move = _finite_metric(
        metrics, "entry_minimum_favorable_move_pct"
    )
    planned_target_move = _finite_metric(metrics, "entry_target_move_pct")
    net_reward_to_risk = _finite_metric(metrics, "entry_net_reward_to_risk")
    minimum_net_reward_to_risk = _finite_metric(
        metrics, "entry_min_net_reward_to_risk", 1.0
    )
    available = (
        math.isfinite(minimum_favorable_move)
        and math.isfinite(planned_target_move)
        and math.isfinite(net_reward_to_risk)
        and math.isfinite(minimum_net_reward_to_risk)
        and minimum_favorable_move > 0.0
    )
    expected_net_edge = (
        planned_target_move - minimum_favorable_move if available else math.nan
    )
    coverage_ratio = (
        planned_target_move / minimum_favorable_move
        if available and minimum_favorable_move > 0.0 else math.nan
    )
    edge_to_cost_ratio = (
        expected_net_edge / minimum_favorable_move
        if available and minimum_favorable_move > 0.0 else math.nan
    )
    return {
        "minimum_favorable_move": minimum_favorable_move,
        "planned_target_move": planned_target_move,
        "net_reward_to_risk": net_reward_to_risk,
        "minimum_net_reward_to_risk": minimum_net_reward_to_risk,
        "available": available,
        "expected_net_edge": expected_net_edge,
        "coverage_ratio": coverage_ratio,
        "edge_to_cost_ratio": edge_to_cost_ratio,
    }
