"""Deterministic microstructure candidate scorer for PILUITUS.

The evaluator never places orders and its score is not a calibrated probability.
Its regime-specific eligibility is consumed only by the explicit PAPER entry
quality gate; it must not authorize LIVE execution.
"""
from __future__ import annotations

import math
import os
import time
from collections.abc import Mapping
from typing import Any

from strategy.entry_confirmation import validate_m1_pullback_volume_override
from strategy.market_context import classify_market_regime
from strategy.signal_score import STRATEGY_SCORE_MINIMUM, calculate_strategy_score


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


def _minimum_atr_periods() -> int:
    try:
        return min(14, max(2, int(os.getenv("PILUITUS_ATR_MIN_PERIODS", "5"))))
    except (TypeError, ValueError, OverflowError):
        return 5


def has_queue_trade_flow_conflict(direction: str, metrics: Mapping[str, Any] | None) -> bool:
    """Return True only when fresh persistent queue and aggressor flow oppose each other.

    Missing or warming-up measurements are not treated as a conflict. The active
    PAPER guard uses this narrow condition; all other strategy-score criteria remain
    research-only until separately validated.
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
    # A conflict is a strong queue that supports the candidate while fresh
    # aggressor flow strongly opposes it. If flow confirms the candidate while
    # the queue opposes it, this predicate must not label the flow as a conflict.
    return signed_queue >= 0.10 and signed_flow <= -0.10


def evaluate_scalping_candidate(
    direction: str,
    metrics: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Score a BUY/SELL candidate without changing the active trading decision.

    Components:
      * price/VWAP directional agreement (25);
      * M1 pattern/trend agreement (20);
      * persistent time-weighted best-queue imbalance (12);
      * trade-size impulse (10);
      * spread relative to M1 ATR (15);
      * aggressor trade-flow confirmation (8);
      * quote freshness (10).

    Queue imbalance uses a time-weighted five-second history of coherent visible
    best Bid/Ask sizes, combined with 30-second aggressor trade-flow evidence.
    Event-based best-quote OFI is also supplied as a separate diagnostic. OFI
    deliberately contributes no score and creates no eligibility block until
    its per-ticker, out-of-sample relationship with executable outcomes is validated.
    """
    side = str(direction or "").strip().upper()
    empty = {
        "schema_version": 1,
        "side": side,
        "score": 0.0,
        "eligible": False,
        "regime": "UNKNOWN",
        "components": {},
        "reasons": [],
        "hard_blocks": [],
    }
    if side not in {"BUY", "SELL"}:
        empty["hard_blocks"] = ["invalid_direction"]
        empty["reasons"] = ["Направление не BUY/SELL."]
        return empty
    if not isinstance(metrics, Mapping):
        empty["hard_blocks"] = ["missing_metrics"]
        empty["reasons"] = ["Нет измеренных рыночных метрик."]
        return empty

    reasons: list[str] = []
    hard_blocks: list[str] = []
    components: dict[str, float] = {}

    # Hard data-integrity checks are intentionally stricter in this shadow
    # hypothesis than in the active baseline; they do not block real entries.
    if _number(metrics, "bid_ask_available") < 0.5 or _number(metrics, "spread_available") < 0.5:
        hard_blocks.append("bbo_unavailable")
    if _number(metrics, "order_book_valid") < 0.5:
        hard_blocks.append("order_book_not_confirmed")
    spread_value = _number(metrics, "spread_pct", math.nan)
    if not math.isfinite(spread_value) or spread_value < 0.0:
        hard_blocks.append("spread_unavailable_or_invalid")
    elif spread_value > 0.50:
        hard_blocks.append("spread_above_0.50_pct")

    bid = _number(metrics, "bid", math.nan)
    ask = _number(metrics, "ask", math.nan)
    if (
        not math.isfinite(bid) or not math.isfinite(ask)
        or bid <= 0.0 or ask <= 0.0 or ask < bid
    ):
        hard_blocks.append("bbo_prices_invalid")

    atr = _number(metrics, "bar_atr")
    atr_periods = int(max(0.0, _number(metrics, "bar_atr_periods")))
    min_periods = _minimum_atr_periods()
    if atr <= 0.0 or atr_periods < min_periods:
        hard_blocks.append("atr_not_ready")

    bid_age = _number(metrics, "bid_quote_age_sec", math.inf)
    ask_age = _number(metrics, "ask_quote_age_sec", math.inf)
    max_age = min(5.0, max(0.25, _number(metrics, "bbo_max_age_sec", 2.0)))
    if (
        bid_age < 0.0 or ask_age < 0.0
        or bid_age > max_age or ask_age > max_age
    ):
        hard_blocks.append("bbo_stale")

    price_change = _number(metrics, "price_change_pct")
    price_vs_vwap = _number(metrics, "price_vs_vwap_pct")
    direction_aligned = (
        price_change > 0.0 and price_vs_vwap > 0.0
        if side == "BUY"
        else price_change < 0.0 and price_vs_vwap < 0.0
    )
    components["direction"] = 25.0 if direction_aligned else 0.0
    if direction_aligned:
        reasons.append("price_momentum_and_vwap_aligned")
    else:
        reasons.append("price_momentum_or_vwap_not_aligned")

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
        try:
            max_pattern_age = max(2.0, float(os.getenv("PILUITUS_PATTERN_SIGNAL_MAX_AGE_SEC", "15")))
        except (TypeError, ValueError, OverflowError):
            max_pattern_age = 15.0
        pattern_age = time.monotonic() - signal_at if signal_at > 0.0 else math.inf
        pattern_confirmed = -0.25 <= pattern_age <= max_pattern_age
    pattern_side = "BUY" if pattern_name.endswith("_BUY") else "SELL" if pattern_name.endswith("_SELL") else ""
    matching_pattern = bool(pattern_confirmed and pattern_side == side)
    trend_aligned = (
        _number(metrics, "bar_trend_up") >= 0.5
        if side == "BUY"
        else _number(metrics, "bar_trend_down") >= 0.5
    )
    if matching_pattern:
        pattern_quality = _number(metrics, "bar_pattern_quality_score", 0.0)
        # Legacy fixtures without a quality score retain the historical full
        # pattern weight; live detector signals always carry a measured score.
        components["m1_pattern"] = (
            round(20.0 * min(100.0, max(0.0, pattern_quality)) / 100.0, 2)
            if pattern_quality > 0.0 else 20.0
        )
        reasons.append("fresh_matching_m1_pattern_with_quality_score")
    elif pattern_confirmed and pattern_side and pattern_side != side:
        components["m1_pattern"] = 0.0
        hard_blocks.append("m1_pattern_conflicts_with_candidate")
        reasons.append("fresh_m1_pattern_opposes_candidate")
    else:
        # EMA9/EMA21 is regime context, never a substitute for a closed-candle trigger.
        components["m1_pattern"] = 0.0
        hard_blocks.append("fresh_matching_m1_pattern_required")
        reasons.append("fresh_matching_m1_pattern_required")

    queue_available = (
        _number(metrics, "queue_imbalance_5s_available") >= 0.5
        and _number(metrics, "queue_imbalance_available") >= 0.5
        and _number(metrics, "order_book_valid") >= 0.5
    )
    queue_age = _number(metrics, "queue_imbalance_5s_age_sec", math.inf)
    queue_imbalance = _number(metrics, "queue_imbalance_5s", math.nan)
    queue_coverage = _number(metrics, "queue_imbalance_5s_coverage_sec")
    queue_samples = int(max(0.0, _number(metrics, "queue_imbalance_5s_samples")))
    flow_age = _number(metrics, "trade_metrics_age_sec", math.inf)
    flow_ready = _number(metrics, "trade_data_ready") >= 0.5 and 0.0 <= flow_age <= 5.0
    flow_imbalance = _number(metrics, "trade_flow_imbalance_30s", math.nan)
    if not queue_available or queue_age < 0.0 or queue_age > max_age or not math.isfinite(queue_imbalance) or queue_coverage < 1.0:
        components["queue_imbalance"] = 0.0
        components["trade_flow_confirmation"] = 0.0
        reasons.append("time_weighted_queue_imbalance_warmup_or_stale")
    else:
        signed_imbalance = queue_imbalance if side == "BUY" else -queue_imbalance
        if signed_imbalance >= 0.25:
            components["queue_imbalance"] = 12.0
            reasons.append("persistent_best_queue_imbalance_strongly_supports_side")
        elif signed_imbalance >= 0.10:
            components["queue_imbalance"] = 9.0
            reasons.append("persistent_best_queue_imbalance_supports_side")
        elif signed_imbalance > 0.0:
            components["queue_imbalance"] = 6.0
            reasons.append("persistent_best_queue_imbalance_weak_support")
        elif signed_imbalance >= -0.10:
            components["queue_imbalance"] = 3.0
            reasons.append("time_weighted_queue_imbalance_neutral")
        else:
            # A materially opposing persistent queue should lower the shadow
            # score, not merely remove the positive points: otherwise a very
            # strong momentum/volume setup can still cross the eligibility
            # threshold despite a clearly adverse book imbalance.
            components["queue_imbalance"] = -3.0
            reasons.append("time_weighted_queue_imbalance_opposes_side")
        if flow_ready and math.isfinite(flow_imbalance):
            signed_flow = flow_imbalance if side == "BUY" else -flow_imbalance
            if signed_flow >= 0.25:
                components["trade_flow_confirmation"] = 8.0
                reasons.append("aggressor_trade_flow_strongly_confirms_side")
            elif signed_flow >= 0.10:
                components["trade_flow_confirmation"] = 6.0
                reasons.append("aggressor_trade_flow_confirms_side")
            elif signed_flow > 0.0:
                components["trade_flow_confirmation"] = 4.0
                reasons.append("aggressor_trade_flow_weakly_confirms_side")
            elif signed_flow >= -0.10:
                components["trade_flow_confirmation"] = 2.0
                reasons.append("aggressor_trade_flow_neutral")
            else:
                components["trade_flow_confirmation"] = 0.0
                reasons.append("aggressor_trade_flow_opposes_side")
            if has_queue_trade_flow_conflict(side, metrics):
                hard_blocks.append("queue_trade_flow_conflict")
        else:
            components["trade_flow_confirmation"] = 0.0
            hard_blocks.append("trade_flow_unavailable_or_stale")
            reasons.append("aggressor_trade_flow_unavailable_or_stale")

    volume_spike = _number(metrics, "volume_spike")
    components["volume"] = 10.0 if volume_spike >= 2.0 else 7.0 if volume_spike >= 1.5 else 0.0
    if components["volume"]:
        reasons.append("trade_size_impulse_confirmed")
    else:
        reasons.append("trade_size_impulse_weak")

    atr_pct = _number(metrics, "bar_atr_pct", math.nan)
    spread_pct = _number(metrics, "spread_pct", math.nan)
    if (
        not math.isfinite(atr_pct) or atr_pct <= 0.0
        or not math.isfinite(spread_pct) or spread_pct < 0.0
    ):
        spread_atr_ratio = math.inf
        hard_blocks.append("spread_atr_unavailable")
    else:
        spread_atr_ratio = spread_pct / atr_pct

    try:
        max_spread_atr_ratio = float(os.getenv("PILUITUS_MAX_SPREAD_TO_ATR_RATIO", "0.50"))
    except (TypeError, ValueError, OverflowError):
        max_spread_atr_ratio = 0.50
    if not math.isfinite(max_spread_atr_ratio) or max_spread_atr_ratio <= 0.0:
        max_spread_atr_ratio = 0.50
    max_spread_atr_ratio = min(2.0, max(0.05, max_spread_atr_ratio))
    if math.isfinite(spread_atr_ratio) and spread_atr_ratio > max_spread_atr_ratio:
        hard_blocks.append("spread_to_atr_above_limit")

    if spread_atr_ratio <= 0.10:
        components["spread_vs_atr"] = 15.0
    elif spread_atr_ratio <= 0.20:
        components["spread_vs_atr"] = 12.0
    elif spread_atr_ratio <= 0.35:
        components["spread_vs_atr"] = 8.0
    elif spread_atr_ratio <= 0.50:
        components["spread_vs_atr"] = 4.0
    else:
        components["spread_vs_atr"] = 0.0
    if math.isfinite(spread_atr_ratio):
        reasons.append("spread_to_atr_ratio=%.3f" % spread_atr_ratio)
    else:
        reasons.append("spread_to_atr_ratio_unavailable")

    max_quote_age = max(bid_age, ask_age)
    if math.isfinite(max_quote_age) and max_quote_age <= max_age * 0.5:
        components["freshness"] = 10.0
    elif math.isfinite(max_quote_age) and max_quote_age <= max_age:
        components["freshness"] = 7.0
    else:
        components["freshness"] = 0.0
    reasons.append("bbo_age=%.3fs/max=%.3fs" % (max_quote_age, max_age))

    if trend_aligned:
        regime = "TREND_ALIGNED"
    elif pattern_confirmed and pattern_side == side:
        regime = "M1_PATTERN_TRANSITION"
    elif pattern_confirmed and pattern_side and pattern_side != side:
        regime = "COUNTER_PATTERN"
    else:
        regime = "TRANSITION_OR_RANGE"

    score = round(sum(components.values()), 2)
    eligible = not hard_blocks and score >= 85.0
    # Regime-specific hypotheses remain SHADOW_ONLY until independently calibrated.
    market_context = classify_market_regime(metrics)
    market_regime = str(market_context.get("market_regime") or "INSUFFICIENT_DATA")
    directional_regime = str(market_context.get("directional_regime") or "DIRECTION_UNAVAILABLE")
    volume_baseline_buckets = int(max(0.0, _number(metrics, "trade_baseline_bucket_count")))
    minimum_volume_buckets = int(max(1.0, _number(metrics, "trade_baseline_min_bucket_count", 4.0)))
    standard_volume_impulse = bool(
        volume_spike >= 1.5
        and volume_baseline_buckets >= minimum_volume_buckets
        and _number(metrics, "trade_data_ready") >= 0.5
    )
    pullback_volume_override, pullback_volume_reason = (
        validate_m1_pullback_volume_override(side, metrics)
        if not standard_volume_impulse else (False, "STANDARD_VOLUME_IMPULSE")
    )
    volume_impulse_confirmed = bool(standard_volume_impulse or pullback_volume_override)
    signed_flow = (flow_imbalance if side == "BUY" else -flow_imbalance) if flow_ready and math.isfinite(flow_imbalance) else math.nan
    signed_momentum = price_change if side == "BUY" else -price_change
    matching_pattern = bool(pattern_confirmed and pattern_side == side)
    m1_direction_confirmed = matching_pattern
    signed_queue = queue_imbalance if side == "BUY" else -queue_imbalance
    queue_history_ready = bool(
        queue_available and math.isfinite(queue_imbalance)
        and 0.0 <= queue_age <= max_age
        and queue_coverage >= 3.0 and queue_samples >= 5
    )
    queue_support = bool(queue_history_ready and signed_queue >= 0.10)
    queue_opposes = bool(queue_history_ready and signed_queue <= -0.10)
    minimum_flow_support = 0.20 if market_regime in {"TREND", "HIGH_VOLATILITY"} else 0.10
    flow_support = bool(math.isfinite(signed_flow) and signed_flow >= minimum_flow_support)
    try:
        minimum_favorable_move = float(metrics.get("entry_minimum_favorable_move_pct"))
        planned_target_move = float(metrics.get("entry_target_move_pct"))
        net_reward_to_risk = float(metrics.get("entry_net_reward_to_risk"))
        minimum_net_reward_to_risk = float(metrics.get("entry_min_net_reward_to_risk", 1.0))
        economic_edge_available = (
            math.isfinite(minimum_favorable_move)
            and math.isfinite(planned_target_move)
            and math.isfinite(net_reward_to_risk)
            and math.isfinite(minimum_net_reward_to_risk)
            and minimum_favorable_move > 0.0
        )
    except (TypeError, ValueError, OverflowError):
        minimum_favorable_move = planned_target_move = math.nan
        net_reward_to_risk = minimum_net_reward_to_risk = math.nan
        economic_edge_available = False
    expected_net_edge = (
        planned_target_move - minimum_favorable_move
        if economic_edge_available else math.nan
    )
    economic_coverage = (
        planned_target_move / minimum_favorable_move
        if economic_edge_available and minimum_favorable_move > 0.0 else math.nan
    )
    net_edge_to_cost_ratio = (
        expected_net_edge / minimum_favorable_move
        if economic_edge_available and minimum_favorable_move > 0.0 else math.nan
    )
    regime_blocks: list[str] = []
    if market_regime == "LOW_LIQUIDITY":
        regime_blocks.append("regime_low_liquidity")
    elif market_regime == "HIGH_VOLATILITY":
        expected_directional_regime = "TREND_UP" if side == "BUY" else "TREND_DOWN"
        if directional_regime != expected_directional_regime:
            regime_blocks.append("high_volatility_direction_not_aligned")
        if not matching_pattern or not volume_impulse_confirmed or not flow_support or signed_flow < 0.20:
            regime_blocks.append("high_volatility_needs_m1_volume_and_strong_flow")
    elif market_regime == "TREND":
        if directional_regime != ("TREND_UP" if side == "BUY" else "TREND_DOWN"):
            regime_blocks.append("trend_direction_not_aligned")
        if not m1_direction_confirmed or not volume_impulse_confirmed or not flow_support:
            regime_blocks.append("trend_needs_m1_volume_and_strong_flow_confirmation")
        if queue_opposes:
            regime_blocks.append("trend_queue_opposes_candidate")
    elif market_regime == "RANGE_OR_MIXED":
        if not matching_pattern or not queue_support or not flow_support:
            regime_blocks.append("range_needs_fresh_breakout_queue_and_flow")
        if not math.isfinite(signed_momentum) or signed_momentum <= 0.0:
            regime_blocks.append("range_breakout_momentum_not_confirmed")
    else:
        regime_blocks.append("market_regime_unavailable")
    if not economic_edge_available or not math.isfinite(economic_coverage):
        regime_blocks.append("planned_move_vs_full_cost_or_net_rr_unavailable")
    else:
        if expected_net_edge <= 0.0:
            regime_blocks.append("planned_move_does_not_cover_full_round_trip_cost")
        if net_reward_to_risk < minimum_net_reward_to_risk:
            regime_blocks.append("net_reward_to_risk_below_minimum")
    strategy_hard_blocks = sorted(set(hard_blocks + regime_blocks))
    strategy_variant = {
        "TREND": "TREND_CONTINUATION",
        "RANGE_OR_MIXED": "RANGE_BREAKOUT_PULLBACK",
        "LOW_LIQUIDITY": "BLOCKED_LOW_LIQUIDITY",
        "HIGH_VOLATILITY": "HIGH_VOLATILITY_CONFIRMED_IMPULSE",
    }.get(market_regime, "UNAVAILABLE")
    # Keep model-v3 arithmetic in a pure, independently tested scoring contract.
    strategy_score, economic_edge_component = calculate_strategy_score(
        matching_pattern=matching_pattern,
        volume_impulse_confirmed=volume_impulse_confirmed,
        flow_support=flow_support,
        queue_support=queue_support,
        economic_edge_available=economic_edge_available,
        expected_net_edge=expected_net_edge,
        net_edge_to_cost_ratio=net_edge_to_cost_ratio,
        net_reward_to_risk=net_reward_to_risk,
        minimum_net_reward_to_risk=minimum_net_reward_to_risk,
    )
    strategy_score_min = STRATEGY_SCORE_MINIMUM
    strategy_eligible = not strategy_hard_blocks and strategy_score >= strategy_score_min
    strategy_variant_id = f"{side}|{strategy_variant}"
    return {
        "schema_version": 2,
        "strategy_edge_model_version": 3,
        "side": side,
        "score": score,
        "eligible": eligible,
        "regime": regime,
        "components": components,
        "reasons": reasons,
        "hard_blocks": hard_blocks,
        "queue_imbalance": round(_number(metrics, "queue_imbalance"), 4) if _number(metrics, "queue_imbalance_available") >= 0.5 else None,
        "queue_imbalance_5s": round(queue_imbalance, 4) if queue_available else None,
        "queue_imbalance_5s_coverage_sec": round(queue_coverage, 3),
        "trade_flow_imbalance_30s": round(flow_imbalance, 4) if flow_ready and math.isfinite(flow_imbalance) else None,
        # OFI is reported for research only; it deliberately contributes no
        # points and creates no eligibility block until independently validated.
        "ofi_5s": (
            round(_number(metrics, "ofi_5s"), 6)
            if _number(metrics, "ofi_5s_available") >= 0.5 else None
        ),
        "ofi_5s_available": _number(metrics, "ofi_5s_available"),
        "ofi_5s_samples": int(max(0.0, _number(metrics, "ofi_5s_samples"))),
        "ofi_5s_coverage_sec": round(_number(metrics, "ofi_5s_coverage_sec"), 3),
        "ofi_directional_alignment": (
            "SUPPORTS" if (
                _number(metrics, "ofi_5s_available") >= 0.5
                and (_number(metrics, "ofi_5s") if side == "BUY" else -_number(metrics, "ofi_5s")) > 0.0
            ) else "OPPOSES" if (
                _number(metrics, "ofi_5s_available") >= 0.5
                and (_number(metrics, "ofi_5s") if side == "BUY" else -_number(metrics, "ofi_5s")) < 0.0
            ) else "NEUTRAL_OR_UNAVAILABLE"
        ),
        "spread_atr_ratio": round(spread_atr_ratio, 4) if math.isfinite(spread_atr_ratio) else None,
        "threshold": 85.0,
        "spread_atr_limit": max_spread_atr_ratio,
        "mode": "SHADOW_ONLY",
        "market_regime": market_regime,
        "directional_regime": directional_regime,
        "strategy_variant": strategy_variant,
        "strategy_variant_id": strategy_variant_id,
        "strategy_edge_model_version": 3,
        "expected_net_edge_pct": (
            round(expected_net_edge, 6) if economic_edge_available else None
        ),
        "net_edge_to_cost_ratio": (
            round(net_edge_to_cost_ratio, 4) if math.isfinite(net_edge_to_cost_ratio) else None
        ),
        "net_reward_to_risk": (
            round(net_reward_to_risk, 4) if economic_edge_available else None
        ),
        "minimum_net_reward_to_risk": (
            round(minimum_net_reward_to_risk, 4) if economic_edge_available else None
        ),
        "economic_edge_component": round(economic_edge_component, 2),
        "strategy_score": strategy_score,
        "strategy_score_min": strategy_score_min,
        "strategy_flow_minimum": minimum_flow_support,
        "strategy_queue_support": queue_support,
        "strategy_queue_opposes": queue_opposes,
        "strategy_eligible": strategy_eligible,
        "strategy_hard_blocks": strategy_hard_blocks,
        "volume_impulse_confirmed": volume_impulse_confirmed,
        "volume_confirmation_mode": (
            "M1_PULLBACK_CONFLUENCE" if pullback_volume_override else
            "VOLUME_IMPULSE" if standard_volume_impulse else "UNCONFIRMED"
        ),
        "volume_confirmation_reason": pullback_volume_reason,
        "planned_move_cost_coverage_ratio": round(economic_coverage, 4) if math.isfinite(economic_coverage) else None,
        "economic_edge_available": economic_edge_available,
    }
