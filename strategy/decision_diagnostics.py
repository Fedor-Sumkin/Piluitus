"""Deterministic diagnostics helpers for stock signal evaluation."""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any


_NUMERIC_FIELDS = {
    "price_change_pct": "price_change_pct",
    "price_vs_vwap_pct": "price_vs_vwap_pct",
    "volume_spike": "volume_spike",
    "volume_spike_raw": "volume_spike_raw",
    "trade_data_mode": "trade_data_mode",
    "trade_data_ready": "trade_data_ready",
    "trade_vwap_60s": "trade_vwap_60s",
    "trade_volume_5s": "trade_volume_5s",
    "trade_volume_baseline_5s": "trade_volume_baseline_5s",
    "trade_flow_imbalance_30s": "trade_flow_imbalance_30s",
    "trade_flow_ready": "trade_flow_ready",
    "trade_flow_known_trade_count_30s": "trade_flow_known_trade_count_30s",
    "trade_flow_unknown_trade_count_30s": "trade_flow_unknown_trade_count_30s",
    "trade_flow_known_volume_share_30s": "trade_flow_known_volume_share_30s",
    "trade_flow_known_volume_30s": "trade_flow_known_volume_30s",
    "trade_flow_total_volume_30s": "trade_flow_total_volume_30s",
    "trade_flow_min_known_trades_30s": "trade_flow_min_known_trades_30s",
    "trade_flow_min_known_volume_share": "trade_flow_min_known_volume_share",
    "trade_buy_volume_30s": "trade_buy_volume_30s",
    "trade_sell_volume_30s": "trade_sell_volume_30s",
    "trade_count_60s": "trade_count_60s",
    "trade_count_5s": "trade_count_5s",
    "current_price": "current_price",
    "bid": "bid",
    "ask": "ask",
    "bbo_age_sec": "bbo_age_sec",
    "bid_ask_age_sec": "bid_ask_age_sec",
    "bbo_max_age_sec": "bbo_max_age_sec",
    "order_book_age_sec": "order_book_age_sec",
    "order_book_valid": "order_book_valid",
    "post_signal_bbo_refresh_valid": "post_llm_bbo_refresh_valid",
    "post_signal_trade_refresh_valid": "post_llm_trade_refresh_valid",
    "trade_count_5s": "trade_count_5s",
    "trade_baseline_bucket_count": "trade_baseline_bucket_count",
    "trade_baseline_trade_count": "trade_baseline_trade_count",
    "trade_baseline_min_bucket_count": "trade_baseline_min_bucket_count",
    "trade_history_coverage_sec": "trade_history_coverage_sec",
    "trade_metrics_age_sec": "trade_metrics_age_sec",
    "trade_price_change_30s_pct": "trade_price_change_30s_pct",
    "trade_realized_volatility_60s_pct": "trade_realized_volatility_60s_pct",
    "spread_pct": "spread_pct",
    "m1_pattern_confirmed": "bar_pattern_confirmed",
    "m1_pattern_direction_code": "bar_pattern_direction_code",
    "m1_breakout_up": "bar_breakout_up",
    "m1_breakout_down": "bar_breakout_down",
    "m1_pullback_buy": "bar_pullback_buy",
    "m1_pullback_sell": "bar_pullback_sell",
    "m1_trend_up": "bar_trend_up",
    "m1_trend_down": "bar_trend_down",
    "m1_signal_gap_atr": "bar_signal_gap_atr",
    "m1_pattern_quality_score": "bar_pattern_quality_score",
    "m1_pattern_signal_close": "bar_pattern_signal_close",
    "m1_pattern_signal_age_sec": "bar_pattern_signal_age_sec",
    "m1_pattern_entry_gap_atr": "bar_pattern_entry_gap_atr",
    "bid_size_drop_pct": "bid_size_drop_pct",
    "ask_size_drop_pct": "ask_size_drop_pct",
    "top_bid_history_samples": "top_bid_history_samples",
    "top_ask_history_samples": "top_ask_history_samples",
    "bid_size_drop_age_sec": "bid_size_drop_age_sec",
    "ask_size_drop_age_sec": "ask_size_drop_age_sec",
    "bid_size_available": "bid_size_available",
    "ask_size_available": "ask_size_available",
    "bid_ask_available": "bid_ask_available",
    "spread_available": "spread_available",
    "m1_atr": "bar_atr",
    "m1_atr_periods": "bar_atr_periods",
    "m1_close_position": "bar_close_position",
    "m1_body_ratio": "bar_body_ratio",
    "queue_imbalance": "queue_imbalance",
    "queue_imbalance_available": "queue_imbalance_available",
    "queue_imbalance_age_sec": "queue_imbalance_age_sec",
    "queue_imbalance_5s": "queue_imbalance_5s",
    "queue_imbalance_5s_available": "queue_imbalance_5s_available",
    "queue_imbalance_5s_coverage_sec": "queue_imbalance_5s_coverage_sec",
    "queue_imbalance_5s_age_sec": "queue_imbalance_5s_age_sec",
    "queue_imbalance_5s_samples": "queue_imbalance_5s_samples",
    "queue_imbalance_5s_positive_time_pct": "queue_imbalance_5s_positive_time_pct",
    "ofi_5s": "ofi_5s",
    "ofi_5s_available": "ofi_5s_available",
    "ofi_5s_samples": "ofi_5s_samples",
    "ofi_5s_coverage_sec": "ofi_5s_coverage_sec",
    "ofi_5s_age_sec": "ofi_5s_age_sec",
    "entry_cost_to_atr_ratio": "entry_cost_to_atr_ratio",
    "estimated_round_trip_spread_cost_pct": "estimated_round_trip_spread_cost_pct",
    "estimated_round_trip_commission_cost_pct": "estimated_round_trip_commission_cost_pct",
    "estimated_round_trip_slippage_cost_pct": "estimated_round_trip_slippage_cost_pct",
    "entry_cost_to_atr_limit": "entry_cost_to_atr_limit",
    "entry_minimum_favorable_move_pct": "entry_minimum_favorable_move_pct",
    "entry_risk_reward_available": "entry_risk_reward_available",
    "entry_planned_reward_to_risk": "entry_planned_reward_to_risk",
    "entry_net_reward_to_risk": "entry_net_reward_to_risk",
    "entry_min_net_reward_to_risk": "entry_min_net_reward_to_risk",
    "entry_stop_distance_pct": "entry_stop_distance_pct",
    "entry_target_move_pct": "entry_target_move_pct",
    "entry_net_reward_pct": "entry_net_reward_pct",
    "bid_quote_age_sec": "bid_quote_age_sec",
    "ask_quote_age_sec": "ask_quote_age_sec",
}


def _finite_number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def build_signal_snapshot(metrics: object) -> dict[str, Any]:
    """Return a stable, JSON-safe snapshot of metrics used by the signal engine."""
    if not isinstance(metrics, Mapping):
        return {}
    snapshot = {
        public_name: _finite_number(metrics.get(source_name))
        for public_name, source_name in _NUMERIC_FIELDS.items()
    }
    snapshot["direction_evidence_state"] = str(
        metrics.get("direction_evidence_state") or "UNAVAILABLE"
    )
    snapshot["m1_evidence_state"] = str(metrics.get("m1_evidence_state") or "UNAVAILABLE")
    snapshot["m1_pattern"] = str(metrics.get("bar_pattern_name") or "")
    snapshot["entry_cost_model_status"] = str(
        metrics.get("entry_cost_model_status") or "UNAVAILABLE"
    )
    return snapshot


def classify_signal_block_reason(reason_code: object) -> str:
    """Map deterministic signal blocks to bounded, model-independent buckets."""
    reason = str(reason_code or "").strip().upper()
    if any(token in reason for token in ("M1", "PATTERN", "ATR")):
        return "signal_quality"
    if any(token in reason for token in ("QUEUE", "FLOW", "ORDER_BOOK", "MICROSTRUCTURE")):
        return "microstructure"
    if any(token in reason for token in ("COST", "SPREAD", "REWARD", "RISK_REWARD", "ECONOMIC")):
        return "economics"
    if any(token in reason for token in ("DIRECTION", "MOMENTUM", "REGIME", "TREND")):
        return "direction_regime"
    if "VOLUME" in reason:
        return "volume"
    if any(token in reason for token in ("STALE", "BBO", "QUOTE", "FRESH")):
        return "freshness"
    if "RISK" in reason or "POSITION" in reason:
        return "risk"
    return "other"


# Backward-compatible aliases for persisted diagnostics and callers during migration.
def build_llm_feature_snapshot(metrics: object) -> dict[str, Any]:
    return build_signal_snapshot(metrics)


def classify_hold_reason_bucket(reason_code: object) -> str:
    """Preserve the historical bucket contract while callers migrate to signal buckets."""
    reason = str(reason_code or "").strip().upper()
    if not reason or reason == "NOT_PROVIDED":
        return "other"
    if "M1" in reason or "PATTERN" in reason or "ATR" in reason:
        return "m1"
    if "SUPPORT" in reason:
        return "support"
    if "RISK_REWARD" in reason or "REWARD_TO_RISK" in reason:
        return "risk_reward"
    if "DIRECTION" in reason or "MOMENTUM" in reason or "REGIME" in reason or "TREND" in reason:
        return "direction"
    if "VOLUME" in reason:
        return "volume"
    if "SPREAD" in reason or "COST" in reason:
        return "spread"
    if any(token in reason for token in ("STALE", "BBO", "QUOTE", "FRESH")):
        return "stale"
    return "other"
