"""Pure regime-specific candidate qualification policy.

This module produces research/shadow qualification blocks only. It never
authorizes orders and deliberately preserves the existing model-v3 criteria.
"""
from __future__ import annotations

import math
from typing import Any


_REGIME_VARIANTS = {
    "TREND": "TREND_CONTINUATION",
    "RANGE_OR_MIXED": "RANGE_BREAKOUT_PULLBACK",
    "LOW_LIQUIDITY": "BLOCKED_LOW_LIQUIDITY",
    "HIGH_VOLATILITY": "HIGH_VOLATILITY_CONFIRMED_IMPULSE",
}


def qualify_regime_candidate(
    *,
    side: str,
    market_regime: str,
    directional_regime: str,
    matching_pattern: bool,
    volume_impulse_confirmed: bool,
    flow_support: bool,
    queue_support: bool,
    queue_opposes: bool,
    signed_flow: float,
    signed_momentum: float,
    economic_edge_available: bool,
    economic_coverage: float,
    expected_net_edge: float,
    net_reward_to_risk: float,
    minimum_net_reward_to_risk: float,
) -> tuple[list[str], str]:
    """Return regime/economic hard blocks and the stable strategy variant ID.

    Inputs are point-in-time measurements already normalized by the caller.
    Missing/invalid evidence fails closed exactly as the previous inline policy.
    """
    regime_blocks: list[str] = []
    expected_direction = "TREND_UP" if side == "BUY" else "TREND_DOWN"

    if market_regime == "LOW_LIQUIDITY":
        regime_blocks.append("regime_low_liquidity")
    elif market_regime == "HIGH_VOLATILITY":
        if directional_regime != expected_direction:
            regime_blocks.append("high_volatility_direction_not_aligned")
        if (
            not matching_pattern
            or not volume_impulse_confirmed
            or not flow_support
            or not math.isfinite(signed_flow)
            or signed_flow < 0.20
        ):
            regime_blocks.append("high_volatility_needs_m1_volume_and_strong_flow")
    elif market_regime == "TREND":
        if directional_regime != expected_direction:
            regime_blocks.append("trend_direction_not_aligned")
        if (
            not matching_pattern
            or not volume_impulse_confirmed
            or not flow_support
            or not math.isfinite(signed_flow)
        ):
            regime_blocks.append("trend_needs_m1_volume_and_strong_flow_confirmation")
        if queue_opposes:
            regime_blocks.append("trend_queue_opposes_candidate")
    elif market_regime == "RANGE_OR_MIXED":
        if (
            not matching_pattern
            or not queue_support
            or not flow_support
            or not math.isfinite(signed_flow)
        ):
            regime_blocks.append("range_needs_fresh_breakout_queue_and_flow")
        if not math.isfinite(signed_momentum) or signed_momentum <= 0.0:
            regime_blocks.append("range_breakout_momentum_not_confirmed")
    else:
        regime_blocks.append("market_regime_unavailable")

    economic_values_finite = all(math.isfinite(value) for value in (
        economic_coverage,
        expected_net_edge,
        net_reward_to_risk,
        minimum_net_reward_to_risk,
    ))
    if not economic_edge_available or not economic_values_finite:
        regime_blocks.append("planned_move_vs_full_cost_or_net_rr_unavailable")
    else:
        if expected_net_edge <= 0.0:
            regime_blocks.append("planned_move_does_not_cover_full_round_trip_cost")
        if net_reward_to_risk < minimum_net_reward_to_risk:
            regime_blocks.append("net_reward_to_risk_below_minimum")

    return regime_blocks, _REGIME_VARIANTS.get(market_regime, "UNAVAILABLE")
