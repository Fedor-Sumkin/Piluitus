"""Pure mathematical scoring contract for the regime-specific stock strategy.

Weights and the qualification floor are centralized here so score attribution
can be tested independently from market-data parsing and trading guards.
"""
from __future__ import annotations

import math

STRATEGY_SCORE_MINIMUM = 80.0
PATTERN_WEIGHT = 20.0
VOLUME_WEIGHT = 20.0
FLOW_WEIGHT = 20.0
QUEUE_WEIGHT = 15.0
ECONOMIC_EDGE_WEIGHT = 25.0


def calculate_strategy_score(
    *,
    matching_pattern: bool,
    volume_impulse_confirmed: bool,
    flow_support: bool,
    queue_support: bool,
    economic_edge_available: bool,
    expected_net_edge: float,
    net_edge_to_cost_ratio: float,
    net_reward_to_risk: float,
    minimum_net_reward_to_risk: float,
) -> tuple[float, float]:
    """Return (total score, economic-edge contribution) without side effects.

    The function intentionally preserves the existing model-v3 formula and
    its 80-point research qualification floor. It does not authorize orders.
    """
    edge_metrics_are_finite = all(
        math.isfinite(value)
        for value in (
            expected_net_edge,
            net_edge_to_cost_ratio,
            net_reward_to_risk,
            minimum_net_reward_to_risk,
        )
    )
    economic_edge_component = (
        min(
            ECONOMIC_EDGE_WEIGHT,
            max(0.0, net_edge_to_cost_ratio * ECONOMIC_EDGE_WEIGHT),
        )
        if economic_edge_available
        and edge_metrics_are_finite
        and expected_net_edge > 0.0
        and net_reward_to_risk >= minimum_net_reward_to_risk
        else 0.0
    )
    score = round(
        (PATTERN_WEIGHT if matching_pattern else 0.0)
        + (VOLUME_WEIGHT if volume_impulse_confirmed else 0.0)
        + (FLOW_WEIGHT if flow_support else 0.0)
        + (QUEUE_WEIGHT if queue_support else 0.0)
        + economic_edge_component,
        2,
    )
    return score, round(economic_edge_component, 2)
