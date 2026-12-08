from __future__ import annotations

import unittest
import time
from unittest.mock import patch

from strategy.signal_guard import (
    fresh_bar_pattern_direction,
    is_entry_candidate_trigger,
    validate_entry_evidence,
)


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
    def _validate(
        self, metrics: dict[str, object], *, direction: str = "BUY",
        require_strategy: bool = True,
    ):
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_BUY_STRICT_GATE": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
            "PILUITUS_PAPER_BUY_MIN_FLOW_IMBALANCE": "0.10",
            "PILUITUS_PAPER_SELL_MIN_FLOW_IMBALANCE": "0.10",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_ENABLED": "true",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_QUALITY_SCORE": "70",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_FLOW_IMBALANCE": "0.20",
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_PRE_LLM_COST_TO_ATR_RATIO": "1.25",
            "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_PRE_LLM_SPREAD_TO_ATR_RATIO": "1.25",
            "PILUITUS_PRE_LLM_MIN_VOLUME_SPIKE": "0.50",
            "PILUITUS_PRE_LLM_ANALYSIS_MAX_COST_TO_ATR_RATIO": "1.25",
            "PILUITUS_PRE_LLM_ANALYSIS_MAX_SPREAD_TO_ATR_RATIO": "1.00",
            "PILUITUS_PRE_LLM_ANALYSIS_MIN_VOLUME_SPIKE": "0.50",
            "PILUITUS_PRE_LLM_MIN_KNOWN_TRADES_30S": "5",
            "PILUITUS_PRE_LLM_MAX_OPPOSING_FLOW_IMBALANCE": "0.15",
        }, clear=False):
            return validate_entry_evidence(
                direction, metrics, paper_mode=True, require_complete_cost_model=False,
                pre_llm_evaluation=True, require_strategy_quality=require_strategy,
            )

    def test_fresh_m1_pattern_triggers_candidate_without_hft_anomaly(self):
        metrics = strong_paper_metrics()
        self.assertEqual(fresh_bar_pattern_direction(metrics), "BUY")
        self.assertTrue(is_entry_candidate_trigger(metrics))

    def test_stale_or_unconfirmed_m1_pattern_does_not_trigger_candidate(self):
        stale = strong_paper_metrics()
        stale["_bar_pattern_signal_at_monotonic"] = time.monotonic() - 20.0
        self.assertIsNone(fresh_bar_pattern_direction(stale))
        self.assertFalse(is_entry_candidate_trigger(stale))

        unconfirmed = strong_paper_metrics()
        unconfirmed["bar_pattern_confirmed"] = 0.0
        self.assertIsNone(fresh_bar_pattern_direction(unconfirmed))
        self.assertFalse(is_entry_candidate_trigger(unconfirmed))

    def test_hft_anomaly_remains_a_candidate_trigger_without_m1_pattern(self):
        metrics = strong_paper_metrics()
        metrics["bar_pattern_confirmed"] = 0.0
        self.assertFalse(is_entry_candidate_trigger(metrics))
        self.assertTrue(is_entry_candidate_trigger(metrics, is_anomaly=True))

    def test_strong_trend_entry_passes_regime_score_and_full_cost_gate(self):
        metrics = strong_paper_metrics()
        valid, reason = self._validate(metrics)
        self.assertTrue(valid, reason)
        self.assertTrue(metrics["entry_strategy_eligible"])
        self.assertGreaterEqual(metrics["entry_strategy_score"], 80.0)
        self.assertEqual(metrics["market_regime"], "TREND")
        self.assertIn("strategy gate PASS", reason)

    def test_neutral_vwap_high_quality_pattern_is_analysed_for_both_sides(self):
        for direction in ("BUY", "SELL"):
            with self.subTest(direction=direction):
                metrics = strong_paper_metrics()
                metrics["price_change_pct"] = 0.0
                metrics["price_vs_vwap_pct"] = 0.0
                metrics["bar_pattern_quality_score"] = 85.0
                if direction == "SELL":
                    metrics.update({
                        "bar_pattern_direction_code": -1.0,
                        "bar_pattern_name": "M1_RANGE_BREAKOUT_SELL",
                        "bar_breakout_up": 0.0,
                        "bar_breakout_down": 1.0,
                        "bar_trend_up": 0.0,
                        "bar_trend_down": 1.0,
                        "trade_flow_imbalance_30s": -0.35,
                        "queue_imbalance_5s": -0.32,
                    })
                valid, reason = self._validate(
                    metrics, direction=direction, require_strategy=False
                )
                self.assertTrue(valid, reason)
                self.assertIn("VWAP нейтрален", reason)
                self.assertEqual(metrics["entry_volume_confirmation_mode"], "ANALYSIS_ONLY_VOLUME")

    def test_neutral_vwap_weak_setup_is_analysed_but_not_executed(self):
        weak_pattern = strong_paper_metrics()
        weak_pattern["price_change_pct"] = 0.0
        weak_pattern["price_vs_vwap_pct"] = 0.0
        weak_pattern["bar_pattern_quality_score"] = 60.0
        valid, reason = self._validate(weak_pattern, require_strategy=False)
        self.assertTrue(valid, reason)
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_ENABLED": "true",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_QUALITY_SCORE": "70",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_FLOW_IMBALANCE": "0.20",
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
        }, clear=False):
            final_ok, final_reason = validate_entry_evidence(
                "BUY", weak_pattern, paper_mode=True, require_complete_cost_model=True,
                pre_llm_evaluation=False, require_strategy_quality=False,
            )
        self.assertFalse(final_ok)
        self.assertIn("при нейтральном VWAP", final_reason)

        weak_flow = strong_paper_metrics()
        weak_flow["price_change_pct"] = 0.0
        weak_flow["price_vs_vwap_pct"] = 0.0
        weak_flow["trade_flow_imbalance_30s"] = 0.15
        valid, reason = self._validate(weak_flow, require_strategy=False)
        self.assertTrue(valid, reason)
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_ENABLED": "true",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_QUALITY_SCORE": "70",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_FLOW_IMBALANCE": "0.20",
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
            "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
        }, clear=False):
            final_ok, final_reason = validate_entry_evidence(
                "BUY", weak_flow, paper_mode=True, require_complete_cost_model=True,
                pre_llm_evaluation=False, require_strategy_quality=False,
            )
        self.assertFalse(final_ok)
        self.assertIn("при нейтральном VWAP", final_reason)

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


    def test_pre_llm_cost_ceiling_is_analytical_and_final_execution_ceiling_is_preserved(self):
        metrics = strong_paper_metrics()
        metrics["bar_atr"] = 0.2498
        metrics["bar_atr_pct"] = 0.25
        valid, reason = self._validate(metrics, require_strategy=False)
        self.assertTrue(valid, reason)
        self.assertGreater(metrics["entry_cost_to_atr_ratio"], 0.50)
        self.assertLessEqual(metrics["entry_cost_to_atr_ratio"], 1.25)
        self.assertEqual(metrics["entry_cost_evaluation_limit"], 1.25)
        self.assertEqual(metrics["entry_cost_to_atr_limit"], 0.50)
        self.assertIn("предварительная оценка для LLM", reason)

    def test_pre_llm_volume_is_analysis_only_and_final_execution_remains_strict(self):
        metrics = strong_paper_metrics()
        metrics["volume_spike"] = 0.80
        valid, reason = self._validate(metrics, require_strategy=False)
        self.assertTrue(valid, reason)
        self.assertEqual(metrics["entry_volume_confirmation_mode"], "ANALYSIS_ONLY_VOLUME")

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

    def test_pre_llm_spread_ceiling_is_analytical_and_execution_remains_strict(self):
        metrics = strong_paper_metrics()
        metrics["spread_pct"] = 0.18
        metrics["bid"] = 99.86
        metrics["ask"] = 100.04
        metrics["bar_atr"] = 0.2998
        metrics["bar_atr_pct"] = 0.30
        valid, reason = self._validate(metrics, require_strategy=False)
        self.assertTrue(valid, reason)
        self.assertGreater(metrics["spread_pct"] / metrics["bar_atr_pct"], 0.50)
        self.assertLessEqual(metrics["spread_pct"] / metrics["bar_atr_pct"], 1.00)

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
        self.assertIn("Spread/ATR превышает лимит", final_reason)

    def test_pre_llm_rejects_small_aggressor_classification_sample(self):
        metrics = strong_paper_metrics()
        metrics["trade_flow_ready"] = 1.0
        metrics["trade_flow_known_trade_count_30s"] = 4.0
        metrics["trade_flow_known_volume_share_30s"] = 0.90
        metrics["trade_flow_min_known_trades_30s"] = 3.0
        metrics["trade_flow_min_known_volume_share"] = 0.50
        valid, reason = self._validate(metrics, require_strategy=False)
        self.assertFalse(valid)
        self.assertIn("недостаточная выборка агрессорного потока", reason)

    def test_pre_llm_neutral_direction_is_analytical_and_final_flow_stays_strict(self):
        metrics = strong_paper_metrics()
        metrics.update({
            "price_change_pct": 0.0,
            "price_vs_vwap_pct": 0.0,
            "trade_flow_imbalance_30s": 0.15,
        })
        pre_ok, pre_reason = self._validate(metrics, require_strategy=False)
        self.assertTrue(pre_ok, pre_reason)

        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_BUY_STRICT_GATE": "true",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_ENABLED": "true",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_QUALITY_SCORE": "70",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_MIN_FLOW_IMBALANCE": "0.20",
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
        self.assertIn("при нейтральном VWAP", final_reason)

class CandidateTriggerModeTests(unittest.TestCase):
    def test_paper_anomaly_without_fresh_m1_pattern_does_not_start_candidate(self):
        metrics = {"bar_pattern_confirmed": 0.0}
        self.assertFalse(is_entry_candidate_trigger(
            metrics, is_anomaly=True, paper_mode=True
        ))

    def test_paper_fresh_m1_pattern_starts_candidate_without_hft_anomaly(self):
        metrics = strong_paper_metrics()
        self.assertTrue(is_entry_candidate_trigger(
            metrics, is_anomaly=False, paper_mode=True
        ))

    def test_paper_stale_m1_pattern_does_not_start_candidate(self):
        metrics = strong_paper_metrics()
        metrics["_bar_pattern_signal_at_monotonic"] = time.monotonic() - 30.0
        self.assertFalse(is_entry_candidate_trigger(
            metrics, is_anomaly=True, paper_mode=True
        ))

    def test_live_keeps_legacy_hft_anomaly_trigger(self):
        self.assertTrue(is_entry_candidate_trigger(
            {"bar_pattern_confirmed": 0.0}, is_anomaly=True, paper_mode=False
        ))


if __name__ == "__main__":
    unittest.main()
