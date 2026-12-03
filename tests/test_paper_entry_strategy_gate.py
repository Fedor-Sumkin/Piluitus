from __future__ import annotations

import unittest
import time
from unittest.mock import patch

from strategy.signal_guard import validate_entry_evidence


def strong_paper_metrics() -> dict[str, object]:
    return {
        "price_change_pct": 0.20,
        "price_vs_vwap_pct": 0.12,
        "volume_spike": 2.4,
        "spread_pct": 0.08,
        "spread_available": 1.0,
        "bid_ask_available": 1.0,
        "bid_quote_age_sec": 0.2,
        "ask_quote_age_sec": 0.2,
        "bid": 99.9,
        "ask": 100.0,
        "order_book_valid": 1.0,
        "order_book_age_sec": 0.2,
        "bbo_max_age_sec": 2.0,
        "bar_atr": 0.3998,
        "bar_atr_pct": 0.40,
        "bar_atr_periods": 14.0,
        "bar_atr_age_sec": 1.0,
        "current_price": 100.0,
        "bar_pattern_confirmed": 1.0,
        "bar_pattern_direction_code": 1.0,
        "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
        "bar_breakout_up": 1.0,
        "bar_breakout_down": 0.0,
        "bar_pullback_buy": 0.0,
        "bar_pullback_sell": 0.0,
        "bar_pattern_quality_score": 90.0,
        "bar_pattern_signal_close": 100.0,
        "bar_signal_gap_atr": 0.0,
        "_bar_pattern_signal_at_monotonic": time.monotonic() - 0.1,
        "bar_trend_up": 1.0,
        "bar_trend_down": 0.0,
        "trade_data_ready": 1.0,
        "trade_metrics_age_sec": 0.2,
        "trade_history_coverage_sec": 120.0,
        "trade_count_60s": 100.0,
        "trade_flow_imbalance_30s": 0.35,
        "trade_baseline_bucket_count": 8.0,
        "trade_baseline_min_bucket_count": 4.0,
        "queue_imbalance_available": 1.0,
        "queue_imbalance_5s_available": 1.0,
        "queue_imbalance_5s": 0.32,
        "queue_imbalance_5s_age_sec": 0.2,
        "queue_imbalance_5s_coverage_sec": 4.0,
        "queue_imbalance_5s_samples": 12.0,
    }


class PaperEntryStrategyGateTests(unittest.TestCase):
    def _validate(self, metrics: dict[str, float], *, require_strategy: bool = True):
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_BUY_STRICT_GATE": "true",
            "PILUITUS_PAPER_BUY_MIN_FLOW_IMBALANCE": "0.10",
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_PRE_LLM_COST_TO_ATR_RATIO": "1.25",
            "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_PRE_LLM_SPREAD_TO_ATR_RATIO": "1.25",
            "PILUITUS_PRE_LLM_MIN_VOLUME_SPIKE": "0.50",
        }, clear=False):
            return validate_entry_evidence(
                "BUY", metrics, paper_mode=True, require_complete_cost_model=False,
                pre_llm_evaluation=True, require_strategy_quality=require_strategy,
            )

    def test_strong_trend_entry_passes_regime_score_and_full_cost_gate(self):
        metrics = strong_paper_metrics()
        valid, reason = self._validate(metrics)
        self.assertTrue(valid, reason)
        self.assertTrue(metrics["entry_strategy_eligible"])
        self.assertGreaterEqual(metrics["entry_strategy_score"], 80.0)
        self.assertEqual(metrics["market_regime"], "TREND")
        self.assertIn("strategy gate PASS", reason)

    def test_missing_m1_confirmation_is_blocked_before_llm_even_with_aligned_ema(self):
        metrics = strong_paper_metrics()
        metrics["bar_pattern_confirmed"] = 0.0
        metrics["bar_pattern_name"] = ""
        metrics["bar_pattern_direction_code"] = 0.0
        metrics["bar_breakout_up"] = 0.0
        # EMA alignment, momentum, VWAP and flow are deliberately strong.
        metrics["bar_trend_up"] = 1.0
        valid, reason = self._validate(metrics)
        self.assertFalse(valid)
        self.assertIn("M1-паттерн", reason)
        self.assertIn("не заменяют M1", reason)

    def test_stale_m1_pattern_is_blocked_before_llm(self):
        metrics = strong_paper_metrics()
        metrics["_bar_pattern_signal_at_monotonic"] = time.monotonic() - 20.0
        valid, reason = self._validate(metrics)
        self.assertFalse(valid)
        self.assertIn("сигнал устарел", reason)

    def test_opposite_m1_pattern_is_blocked(self):
        metrics = strong_paper_metrics()
        metrics["bar_pattern_name"] = "M1_RANGE_BREAKOUT_SELL"
        metrics["bar_pattern_direction_code"] = -1.0
        metrics["bar_breakout_up"] = 0.0
        metrics["bar_breakout_down"] = 1.0
        valid, reason = self._validate(metrics)
        self.assertFalse(valid)
        self.assertIn("противоположное направление", reason)

    def test_entry_is_blocked_when_price_chases_too_far_from_signal_candle(self):
        metrics = strong_paper_metrics()
        metrics["current_price"] = 100.20
        metrics["ask"] = 100.20  # BUY distance uses the executable Ask, not last price.
        valid, reason = self._validate(metrics)
        self.assertFalse(valid)
        self.assertIn("ушла от закрытия сигнальной M1-свечи", reason)

    def test_strategy_gate_is_opt_in_for_non_pipeline_compatibility_callers(self):
        metrics = strong_paper_metrics()
        metrics["bar_trend_up"] = 0.0
        metrics["bar_trend_down"] = 0.0
        metrics["price_vs_vwap_pct"] = 0.01
        valid, reason = self._validate(metrics, require_strategy=False)
        self.assertTrue(valid, reason)
        self.assertNotIn("entry_strategy_eligible", metrics)


    def test_pre_llm_cost_ceiling_is_separate_from_final_execution_ceiling(self):
        metrics = strong_paper_metrics()
        metrics["bar_atr"] = 0.2498
        metrics["bar_atr_pct"] = 0.25
        valid, reason = self._validate(metrics, require_strategy=False)
        self.assertTrue(valid, reason)
        self.assertGreater(metrics["entry_cost_to_atr_ratio"], 0.50)
        self.assertLessEqual(metrics["entry_cost_to_atr_ratio"], 1.25)
        self.assertEqual(metrics["entry_cost_evaluation_limit"], 1.25)
        self.assertEqual(metrics["entry_cost_to_atr_limit"], 0.50)

        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_BUY_STRICT_GATE": "true",
            "PILUITUS_PAPER_BUY_MIN_FLOW_IMBALANCE": "0.10",
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
        }, clear=False):
            final_ok, final_reason = validate_entry_evidence(
                "BUY", metrics, paper_mode=True, require_complete_cost_model=True,
                pre_llm_evaluation=False, require_strategy_quality=False,
            )
        self.assertFalse(final_ok)
        self.assertIn("лимит_исполнения=0.50", final_reason)

    def test_pre_llm_default_volume_gate_matches_final_minimum(self):
        metrics = strong_paper_metrics()
        metrics["volume_spike"] = 0.80
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_BUY_STRICT_GATE": "true",
            "PILUITUS_PAPER_BUY_MIN_FLOW_IMBALANCE": "0.10",
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_PRE_LLM_COST_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_PRE_LLM_SPREAD_TO_ATR_RATIO": "0.50",
        }, clear=True):
            valid, reason = validate_entry_evidence(
                "BUY", metrics, paper_mode=True, require_complete_cost_model=False,
                pre_llm_evaluation=True, require_strategy_quality=False,
            )
        self.assertFalse(valid)
        self.assertIn("при минимуме 1.50×", reason)

    def test_pre_llm_volume_is_advisory_but_final_volume_gate_is_unchanged(self):
        metrics = strong_paper_metrics()
        metrics["volume_spike"] = 0.80
        valid, reason = self._validate(metrics, require_strategy=False)
        self.assertTrue(valid, reason)

        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_BUY_STRICT_GATE": "true",
            "PILUITUS_PAPER_BUY_MIN_FLOW_IMBALANCE": "0.10",
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
        }, clear=False):
            final_ok, final_reason = validate_entry_evidence(
                "BUY", metrics, paper_mode=True, require_complete_cost_model=True,
                pre_llm_evaluation=False, require_strategy_quality=False,
            )
        self.assertFalse(final_ok)
        self.assertIn("при минимуме 1.50×", final_reason)

    def test_pre_llm_spread_ceiling_is_separate_from_final_execution_ceiling(self):
        metrics = strong_paper_metrics()
        metrics["spread_pct"] = 0.18
        metrics["bid"] = 99.86
        metrics["ask"] = 100.04
        metrics["bar_atr"] = 0.2998
        metrics["bar_atr_pct"] = 0.30
        valid, reason = self._validate(metrics, require_strategy=False)
        self.assertTrue(valid, reason)
        self.assertGreater(metrics["entry_cost_to_atr_ratio"], 0.50)
        self.assertLessEqual(metrics["entry_cost_to_atr_ratio"], 1.25)

        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_BUY_STRICT_GATE": "true",
            "PILUITUS_PAPER_BUY_MIN_FLOW_IMBALANCE": "0.10",
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
        }, clear=False):
            final_ok, final_reason = validate_entry_evidence(
                "BUY", metrics, paper_mode=True, require_complete_cost_model=True,
                pre_llm_evaluation=False, require_strategy_quality=False,
            )
        self.assertFalse(final_ok)
        self.assertIn("ratio=0.600", final_reason)


if __name__ == "__main__":
    unittest.main()
