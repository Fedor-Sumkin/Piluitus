from __future__ import annotations

import time
from unittest.mock import patch

from strategy.entry_confirmation import validate_m1_pullback_volume_override
from strategy.signal_guard import validate_entry_evidence


def pullback_metrics(**overrides):
    metrics = {
        "price_change_pct": 0.20, "price_vs_vwap_pct": 0.12, "volume_spike": 1.10,
        "spread_pct": 0.08, "spread_available": 1.0, "bid_ask_available": 1.0,
        "bid_quote_age_sec": 0.2, "ask_quote_age_sec": 0.2, "bid": 99.9, "ask": 100.0,
        "order_book_valid": 1.0, "order_book_age_sec": 0.2, "bbo_max_age_sec": 2.0,
        "bar_atr": 0.3998, "bar_atr_pct": 0.40, "bar_atr_periods": 14.0,
        "bar_atr_age_sec": 1.0, "current_price": 100.0,
        "bar_pattern_confirmed": 1.0, "bar_pattern_direction_code": 1.0,
        "bar_pattern_name": "M1_EMA_PULLBACK_BUY", "bar_breakout_up": 0.0,
        "bar_breakout_down": 0.0, "bar_pullback_buy": 1.0, "bar_pullback_sell": 0.0,
        "bar_pattern_quality_score": 85.0, "bar_pattern_signal_close": 100.0,
        "bar_pattern_invalidation_price": 99.5,
        "_bar_pattern_signal_at_monotonic": time.monotonic() - 0.1,
        "bar_trend_up": 1.0, "bar_trend_down": 0.0, "trade_data_mode": 1.0,
        "trade_data_ready": 1.0, "trade_metrics_age_sec": 0.2,
        "trade_history_coverage_sec": 120.0, "trade_count_60s": 100.0,
        "trade_baseline_bucket_count": 8.0, "trade_baseline_min_bucket_count": 4.0,
        "trade_flow_ready": 1.0, "trade_flow_known_trade_count_30s": 18.0,
        "trade_flow_known_volume_share_30s": 0.90,
        "trade_flow_min_known_trades_30s": 3.0,
        "trade_flow_min_known_volume_share": 0.50, "trade_flow_imbalance_30s": 0.35,
        "queue_imbalance_available": 1.0, "queue_imbalance_5s_available": 1.0,
        "queue_imbalance_5s": 0.32, "queue_imbalance_5s_age_sec": 0.2,
        "queue_imbalance_5s_coverage_sec": 4.0, "queue_imbalance_5s_samples": 12.0,
    }
    metrics.update(overrides)
    return metrics


def test_high_quality_pullback_can_use_narrow_lower_volume_path():
    metrics = pullback_metrics()
    with patch.dict("os.environ", {
        "PILUITUS_M1_PULLBACK_VOLUME_OVERRIDE_ENABLED": "true",
        "PILUITUS_PAPER_MIN_KNOWN_TRADES_30S": "10",
    }, clear=False):
        allowed, reason = validate_m1_pullback_volume_override("BUY", metrics)
    assert allowed, reason
    assert "M1_PULLBACK_CONFLUENCE" in reason


def test_volume_override_rejects_breakout_patterns():
    metrics = pullback_metrics(bar_pattern_name="M1_RANGE_BREAKOUT_BUY",
                               bar_breakout_up=1.0, bar_pullback_buy=0.0)
    allowed, reason = validate_m1_pullback_volume_override("BUY", metrics)
    assert not allowed
    assert reason == "FRESH_MATCHING_EMA_PULLBACK_REQUIRED"


def test_volume_override_rejects_weak_or_stale_microstructure():
    allowed, reason = validate_m1_pullback_volume_override(
        "BUY", pullback_metrics(trade_flow_imbalance_30s=0.12)
    )
    assert not allowed
    assert reason == "AGGRESSOR_FLOW_NOT_ALIGNED"
    allowed, reason = validate_m1_pullback_volume_override(
        "BUY", pullback_metrics(queue_imbalance_5s=-0.25)
    )
    assert not allowed
    assert reason == "QUEUE_NOT_ALIGNED"


def test_volume_override_rejects_small_aggressor_samples_and_low_pattern_quality():
    allowed, reason = validate_m1_pullback_volume_override(
        "BUY", pullback_metrics(trade_flow_known_trade_count_30s=4.0)
    )
    assert not allowed
    assert reason == "AGGRESSOR_SAMPLE_TOO_SMALL"
    allowed, reason = validate_m1_pullback_volume_override(
        "BUY", pullback_metrics(bar_pattern_quality_score=65.0)
    )
    assert not allowed
    assert reason == "M1_PULLBACK_QUALITY_TOO_LOW"


def test_sell_override_uses_mirrored_flow_queue_and_pattern_evidence():
    metrics = pullback_metrics(
        price_change_pct=-0.20, price_vs_vwap_pct=-0.12,
        bar_pattern_direction_code=-1.0, bar_pattern_name="M1_EMA_PULLBACK_SELL",
        bar_pullback_buy=0.0, bar_pullback_sell=1.0,
        bar_trend_up=0.0, bar_trend_down=1.0,
        trade_flow_imbalance_30s=-0.35, queue_imbalance_5s=-0.32,
    )
    allowed, reason = validate_m1_pullback_volume_override("SELL", metrics)
    assert allowed, reason


def test_paper_execution_revalidates_same_pullback_confluence_after_llm():
    metrics = pullback_metrics()
    with patch.dict("os.environ", {
        "PAPER_TRADING": "true", "PILUITUS_PAPER_BUY_STRICT_GATE": "true",
        "PILUITUS_PAPER_BUY_MIN_FLOW_IMBALANCE": "0.10",
        "PILUITUS_PAPER_M1_NEUTRAL_VWAP_ENABLED": "true",
        "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_QUALITY_SCORE": "70",
        "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_FLOW_IMBALANCE": "0.20",
        "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
        "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
        "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
        "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
        "PILUITUS_PAPER_MIN_KNOWN_TRADES_30S": "10",
    }, clear=False):
        valid, reason = validate_entry_evidence(
            "BUY",
            metrics,
            paper_mode=True,
            require_complete_cost_model=True,
            pre_llm_evaluation=False,
            require_strategy_quality=True,
        )
    assert valid, reason
    assert metrics["entry_volume_confirmation_mode"] == "M1_PULLBACK_CONFLUENCE"
    assert metrics["entry_strategy_eligible"] == 1.0


def test_disabling_pullback_override_restores_standard_volume_requirement():
    metrics = pullback_metrics()
    with patch.dict("os.environ", {
        "PILUITUS_M1_PULLBACK_VOLUME_OVERRIDE_ENABLED": "false",
    }, clear=False):
        allowed, reason = validate_m1_pullback_volume_override("BUY", metrics)
    assert not allowed
    assert reason == "OVERRIDE_DISABLED"


def test_paper_entry_accepts_pullback_override_but_keeps_strategy_gate():
    metrics = pullback_metrics()
    with patch.dict("os.environ", {
        "PAPER_TRADING": "true", "PILUITUS_PAPER_BUY_STRICT_GATE": "true",
        "PILUITUS_PAPER_BUY_MIN_FLOW_IMBALANCE": "0.10",
        "PILUITUS_PAPER_M1_NEUTRAL_VWAP_ENABLED": "true",
        "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_QUALITY_SCORE": "70",
        "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_FLOW_IMBALANCE": "0.20",
        "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
        "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
        "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
        "PILUITUS_MAX_PRE_LLM_COST_TO_ATR_RATIO": "0.50",
        "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
        "PILUITUS_MAX_PRE_LLM_SPREAD_TO_ATR_RATIO": "0.50",
        "PILUITUS_PRE_LLM_MIN_VOLUME_SPIKE": "1.50",
        "PILUITUS_PAPER_MIN_KNOWN_TRADES_30S": "10",
        "PILUITUS_PAPER_STRATEGY_QUALITY_GATE": "true",
    }, clear=False):
        valid, reason = validate_entry_evidence(
            "BUY", metrics, paper_mode=True, require_complete_cost_model=False,
            pre_llm_evaluation=True, require_strategy_quality=True,
        )
    assert valid, reason
    assert metrics["entry_volume_confirmation_mode"] == "M1_PULLBACK_CONFLUENCE"
    assert metrics["entry_strategy_eligible"] == 1.0
    assert metrics["entry_strategy_volume_confirmation_mode"] == "M1_PULLBACK_CONFLUENCE"
