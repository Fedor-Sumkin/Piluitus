from __future__ import annotations

import os
import time
import unittest
from unittest.mock import patch

from scalping_strategy import evaluate_scalping_candidate, has_queue_trade_flow_conflict


def strong_buy_metrics() -> dict[str, float | str]:
    return {
        "price_change_pct": 0.20,
        "price_vs_vwap_pct": 0.12,
        "volume_spike": 2.4,
        "bid_ask_available": 1.0,
        "spread_available": 1.0,
        "spread_pct": 0.025,
        "bid": 100.0,
        "ask": 100.025,
        "bbo_max_age_sec": 2.0,
        "bid_quote_age_sec": 0.2,
        "ask_quote_age_sec": 0.3,
        "order_book_valid": 1.0,
        "queue_imbalance_available": 1.0,
        "queue_imbalance": 0.32,
        "queue_imbalance_age_sec": 0.2,
        "queue_imbalance_5s": 0.32,
        "queue_imbalance_5s_available": 1.0,
        "queue_imbalance_5s_coverage_sec": 3.0,
        "queue_imbalance_5s_samples": 20,
        "queue_imbalance_5s_age_sec": 0.2,
        "trade_data_ready": 1.0,
        "trade_metrics_age_sec": 0.2,
        "trade_flow_imbalance_30s": 0.35,
        "bar_atr": 0.20,
        "bar_atr_pct": 0.20,
        "bar_atr_periods": 8.0,
        "bar_pattern_confirmed": 1.0,
        "bar_pattern_direction_code": 1.0,
        "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
        "bar_breakout_up": 1.0,
        "bar_breakout_down": 0.0,
        "bar_pullback_buy": 0.0,
        "bar_pullback_sell": 0.0,
        "bar_pattern_quality_score": 90.0,
        "_bar_pattern_signal_at_monotonic": time.monotonic(),
        "bar_trend_up": 1.0,
        "bar_trend_down": 0.0,
        "entry_minimum_favorable_move_pct": 0.05,
        "entry_target_move_pct": 0.30,
        "entry_net_edge_pct": 0.25,
        "entry_net_reward_to_risk": 1.50,
        "entry_min_net_reward_to_risk": 1.0,
        "entry_risk_reward_available": 1.0,
    }


class ScalpingShadowStrategyTests(unittest.TestCase):
    def test_aligned_m1_momentum_queue_and_costs_score_as_shadow_eligible(self) -> None:
        with patch.dict(os.environ, {"PILUITUS_ATR_MIN_PERIODS": "5"}):
            result = evaluate_scalping_candidate("BUY", strong_buy_metrics())
        self.assertTrue(result["eligible"], result)
        self.assertGreaterEqual(result["score"], 85.0)
        self.assertEqual(result["mode"], "SHADOW_ONLY")
        self.assertEqual(result["regime"], "TREND_ALIGNED")

    def test_opposing_queue_imbalance_reduces_score_without_inverting_side(self) -> None:
        metrics = strong_buy_metrics()
        metrics["queue_imbalance"] = -0.45
        metrics["queue_imbalance_5s"] = -0.45
        result = evaluate_scalping_candidate("BUY", metrics)
        baseline = evaluate_scalping_candidate("BUY", strong_buy_metrics())
        self.assertFalse(result["eligible"])
        self.assertEqual(result["side"], "BUY")
        self.assertLess(result["score"], baseline["score"])
        self.assertEqual(result["components"]["queue_imbalance"], -3.0)
        self.assertIn("time_weighted_queue_imbalance_opposes_side", result["reasons"])

    def test_strong_opposing_queue_reduces_sell_score_without_inverting_side(self) -> None:
        metrics = strong_buy_metrics()
        metrics["price_change_pct"] = -0.20
        metrics["price_vs_vwap_pct"] = -0.12
        metrics["queue_imbalance"] = 0.45
        metrics["queue_imbalance_5s"] = 0.45
        metrics["bar_pattern_name"] = "M1_RANGE_BREAKOUT_SELL"
        metrics["bar_pattern_direction_code"] = -1.0
        metrics["bar_breakout_up"] = 0.0
        metrics["bar_breakout_down"] = 1.0
        metrics["bar_trend_up"] = 0.0
        metrics["bar_trend_down"] = 1.0
        metrics["trade_flow_imbalance_30s"] = -0.35
        result = evaluate_scalping_candidate("SELL", metrics)
        self.assertFalse(result["eligible"])
        self.assertEqual(result["side"], "SELL")
        self.assertEqual(result["components"]["queue_imbalance"], -3.0)
        self.assertIn("time_weighted_queue_imbalance_opposes_side", result["reasons"])

    def test_stale_or_invalid_book_is_a_shadow_hard_block(self) -> None:
        metrics = strong_buy_metrics()
        metrics["order_book_valid"] = 0.0
        metrics["bid_quote_age_sec"] = 3.0
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertFalse(result["eligible"])
        self.assertIn("order_book_not_confirmed", result["hard_blocks"])
        self.assertIn("bbo_stale", result["hard_blocks"])

    def test_insufficient_atr_history_is_a_shadow_hard_block(self) -> None:
        metrics = strong_buy_metrics()
        metrics["bar_atr_periods"] = 2.0
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertFalse(result["eligible"])
        self.assertIn("atr_not_ready", result["hard_blocks"])

    def test_conflicting_closed_m1_pattern_blocks_shadow_approval(self) -> None:
        metrics = strong_buy_metrics()
        metrics["bar_pattern_name"] = "M1_RANGE_BREAKOUT_SELL"
        metrics["bar_pattern_direction_code"] = -1.0
        metrics["bar_breakout_up"] = 0.0
        metrics["bar_breakout_down"] = 1.0
        metrics["bar_trend_up"] = 0.0
        metrics["bar_trend_down"] = 1.0
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertFalse(result["eligible"])
        self.assertIn("m1_pattern_conflicts_with_candidate", result["hard_blocks"])

    def test_stale_m1_pattern_is_not_treated_as_fresh_confirmation(self) -> None:
        metrics = strong_buy_metrics()
        metrics["_bar_pattern_signal_at_monotonic"] = time.monotonic() - 30.0
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertNotIn("fresh_matching_m1_pattern", result["reasons"])

    def test_spread_to_atr_above_configured_limit_is_a_hard_block(self) -> None:
        metrics = strong_buy_metrics()
        metrics["bar_atr_pct"] = 0.01
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertGreater(result["spread_atr_ratio"], result["spread_atr_limit"])
        self.assertFalse(result["eligible"])
        self.assertIn("spread_to_atr_above_limit", result["hard_blocks"])

    def test_missing_atr_percentage_cannot_receive_shadow_approval(self) -> None:
        metrics = strong_buy_metrics()
        metrics.pop("bar_atr_pct")
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertFalse(result["eligible"])
        self.assertIn("spread_atr_unavailable", result["hard_blocks"])

    def test_spread_atr_scoring_and_configuration_boundaries_are_integrated(self) -> None:
        for ratio, expected_component in (
            (0.10, 15.0), (0.20, 12.0), (0.35, 8.0), (0.50, 4.0), (0.501, 0.0),
        ):
            with self.subTest(ratio=ratio):
                metrics = strong_buy_metrics()
                metrics["spread_pct"] = ratio
                metrics["bar_atr_pct"] = 1.0
                with patch.dict(os.environ, {"PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "2.0"}):
                    result = evaluate_scalping_candidate("BUY", metrics)
                self.assertEqual(result["components"]["spread_vs_atr"], expected_component)
                self.assertAlmostEqual(result["spread_atr_ratio"], ratio, places=4)
                self.assertEqual(result["mode"], "SHADOW_ONLY")
                self.assertNotIn("execution_authorized", result)

    def test_invalid_spread_atr_configuration_preserves_default_limit(self) -> None:
        metrics = strong_buy_metrics()
        metrics["bar_atr_pct"] = 0.01
        with patch.dict(os.environ, {"PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "invalid"}):
            result = evaluate_scalping_candidate("BUY", metrics)
        self.assertEqual(result["spread_atr_limit"], 0.5)
        self.assertIn("spread_to_atr_above_limit", result["hard_blocks"])
        self.assertFalse(result["strategy_eligible"])

    def test_crossed_or_missing_bbo_prices_are_a_shadow_hard_block(self) -> None:
        metrics = strong_buy_metrics()
        metrics["ask"] = 99.9
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertFalse(result["eligible"])
        self.assertIn("bbo_prices_invalid", result["hard_blocks"])

    def test_ofi_is_reported_as_diagnostic_without_changing_shadow_score(self) -> None:
        metrics = strong_buy_metrics()
        baseline = evaluate_scalping_candidate("BUY", metrics)
        metrics["ofi_5s_available"] = 1.0
        metrics["ofi_5s"] = -0.25
        metrics["ofi_5s_samples"] = 8
        metrics["ofi_5s_coverage_sec"] = 2.0
        with_ofi = evaluate_scalping_candidate("BUY", metrics)

        self.assertEqual(with_ofi["score"], baseline["score"])
        self.assertEqual(with_ofi["eligible"], baseline["eligible"])
        self.assertEqual(with_ofi["ofi_5s"], -0.25)
        self.assertEqual(with_ofi["ofi_directional_alignment"], "OPPOSES")
        self.assertEqual(with_ofi["ofi_5s_samples"], 8)

    def test_unavailable_ofi_is_not_reported_as_zero_signal(self) -> None:
        result = evaluate_scalping_candidate("BUY", strong_buy_metrics())
        self.assertIsNone(result["ofi_5s"])
        self.assertEqual(
            result["ofi_directional_alignment"], "NEUTRAL_OR_UNAVAILABLE"
        )

    def test_missing_queue_measurement_is_explicit_not_fabricated(self) -> None:
        metrics = strong_buy_metrics()
        metrics["queue_imbalance_available"] = 0.0
        metrics["queue_imbalance_5s_available"] = 0.0
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertIsNone(result["queue_imbalance"])
        self.assertIn("time_weighted_queue_imbalance_warmup_or_stale", result["reasons"])

    def test_queue_and_aggressor_flow_conflict_blocks_shadow_qualification(self):
        metrics = strong_buy_metrics()
        metrics["trade_flow_imbalance_30s"] = -0.30
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertFalse(result["eligible"])
        self.assertIn("queue_trade_flow_conflict", result["hard_blocks"])
        self.assertFalse(result["strategy_eligible"])
        self.assertIn("queue_trade_flow_conflict", result["strategy_hard_blocks"])
        self.assertEqual(result["mode"], "SHADOW_ONLY")
        self.assertNotIn("execution_authorized", result)

    def test_zero_economic_edge_cannot_qualify_shadow_strategy(self) -> None:
        metrics = strong_buy_metrics()
        metrics.update({
            "trade_history_coverage_sec": 120.0,
            "trade_count_60s": 60.0,
            "trade_baseline_bucket_count": 8.0,
            "trade_baseline_min_bucket_count": 4.0,
            "entry_minimum_favorable_move_pct": 0.05,
            "entry_target_move_pct": 0.05,
        })
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertTrue(result["economic_edge_available"])
        self.assertEqual(result["expected_net_edge_pct"], 0.0)
        self.assertEqual(result["economic_edge_component"], 0.0)
        self.assertEqual(result["strategy_score"], 75.0)
        self.assertFalse(result["strategy_eligible"])
        self.assertIn(
            "planned_move_does_not_cover_full_round_trip_cost",
            result["strategy_hard_blocks"],
        )
        self.assertEqual(result["mode"], "SHADOW_ONLY")
        self.assertNotIn("execution_authorized", result)

    def test_insufficient_volume_baseline_blocks_trend_shadow_qualification(self) -> None:
        metrics = strong_buy_metrics()
        metrics.update({
            "trade_history_coverage_sec": 120.0,
            "trade_count_60s": 60.0,
            "trade_baseline_bucket_count": 3.0,
            "trade_baseline_min_bucket_count": 4.0,
            "entry_minimum_favorable_move_pct": 0.05,
            "entry_target_move_pct": 0.30,
        })
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertEqual(result["market_regime"], "TREND")
        self.assertFalse(result["volume_impulse_confirmed"])
        self.assertEqual(result["volume_confirmation_mode"], "UNCONFIRMED")
        self.assertFalse(result["strategy_eligible"])
        self.assertIn(
            "trend_needs_m1_volume_and_strong_flow_confirmation",
            result["strategy_hard_blocks"],
        )
        self.assertEqual(result["mode"], "SHADOW_ONLY")
        self.assertNotIn("execution_authorized", result)

    def test_fresh_queue_flow_conflict_is_directional_for_paper_guard(self):
        # Queue supports BUY while aggressive selling opposes BUY.
        metrics = strong_buy_metrics()
        metrics["trade_flow_imbalance_30s"] = -0.30
        self.assertTrue(has_queue_trade_flow_conflict("BUY", metrics))
        # The same raw measurements are not a conflict against SELL flow:
        # the queue opposes SELL, while aggressive selling confirms SELL.
        self.assertFalse(has_queue_trade_flow_conflict("SELL", metrics))

        # Mirror the case: queue supports SELL and aggressive buying opposes it.
        metrics["queue_imbalance_5s"] = -0.32
        metrics["trade_flow_imbalance_30s"] = 0.30
        self.assertTrue(has_queue_trade_flow_conflict("SELL", metrics))
        self.assertFalse(has_queue_trade_flow_conflict("BUY", metrics))

    def test_queue_flow_guard_ignores_unavailable_or_stale_measurements(self):
        metrics = strong_buy_metrics()
        metrics["trade_flow_imbalance_30s"] = -0.30
        metrics["queue_imbalance_5s_age_sec"] = 8.0
        self.assertFalse(has_queue_trade_flow_conflict("BUY", metrics))
        metrics["queue_imbalance_5s_age_sec"] = 0.2
        metrics["trade_data_ready"] = 0.0
        self.assertFalse(has_queue_trade_flow_conflict("BUY", metrics))

    def test_queue_warmup_does_not_fall_back_to_single_snapshot(self):
        metrics = strong_buy_metrics()
        metrics["queue_imbalance_5s_available"] = 0.0
        metrics["queue_imbalance_5s_coverage_sec"] = 0.4
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertFalse(result["eligible"])
        self.assertIn("time_weighted_queue_imbalance_warmup_or_stale", result["reasons"])

    def test_missing_or_stale_trade_flow_is_a_shadow_hard_block(self):
        metrics = strong_buy_metrics()
        metrics["trade_data_ready"] = 0.0
        metrics["trade_metrics_age_sec"] = -1.0
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertFalse(result["eligible"])
        self.assertIn("trade_flow_unavailable_or_stale", result["hard_blocks"])


    def test_regime_specific_shadow_variant_is_separate_from_baseline_score(self) -> None:
        metrics = strong_buy_metrics()
        metrics.update({
            "trade_history_coverage_sec": 60.0, "trade_count_60s": 40,
            "trade_baseline_bucket_count": 10, "trade_baseline_min_bucket_count": 4,
            "entry_minimum_favorable_move_pct": 0.05, "entry_target_move_pct": 0.30,
        })
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertEqual(result["mode"], "SHADOW_ONLY")
        self.assertEqual(result["market_regime"], "TREND")
        self.assertEqual(result["strategy_variant"], "TREND_CONTINUATION")
        self.assertEqual(result["strategy_variant_id"], "BUY|TREND_CONTINUATION")
        self.assertEqual(result["strategy_edge_model_version"], 3)
        self.assertGreater(result["expected_net_edge_pct"], 0.0)
        self.assertTrue(result["volume_impulse_confirmed"])
        self.assertTrue(result["economic_edge_available"])
        self.assertGreater(result["planned_move_cost_coverage_ratio"], 1.0)
        self.assertIsInstance(result["eligible"], bool)

    def test_strategy_score_floor_boundary_remains_shadow_only(self) -> None:
        for target_move, expected_score, expected_eligible in (
            (0.058, 79.0, False),
            (0.060, 80.0, True),
        ):
            with self.subTest(target_move=target_move):
                metrics = strong_buy_metrics()
                metrics.update({
                    "trade_history_coverage_sec": 120.0,
                    "trade_count_60s": 60.0,
                    "trade_baseline_bucket_count": 8.0,
                    "trade_baseline_min_bucket_count": 4.0,
                    "entry_minimum_favorable_move_pct": 0.05,
                    "entry_target_move_pct": target_move,
                    "entry_net_reward_to_risk": 1.0,
                    "entry_min_net_reward_to_risk": 1.0,
                })
                result = evaluate_scalping_candidate("BUY", metrics)

                self.assertEqual(result["strategy_score"], expected_score)
                self.assertEqual(result["strategy_score_min"], 80.0)
                self.assertEqual(result["strategy_eligible"], expected_eligible)
                self.assertEqual(result["mode"], "SHADOW_ONLY")
                self.assertNotIn("execution_authorized", result)

    def test_high_volatility_regime_rejects_candidate_against_directional_regime(self) -> None:
        metrics = strong_buy_metrics()
        metrics.update({
            "atr_reference_pct": 0.10,
            "atr_reference_samples": 20,
            "trade_history_coverage_sec": 120.0,
            "trade_count_60s": 60.0,
            "trade_baseline_bucket_count": 8.0,
            "trade_baseline_min_bucket_count": 4.0,
            "entry_minimum_favorable_move_pct": 0.05,
            "entry_target_move_pct": 0.30,
        })
        result = evaluate_scalping_candidate("SELL", metrics)
        self.assertEqual(result["market_regime"], "HIGH_VOLATILITY")
        self.assertEqual(result["directional_regime"], "TREND_UP")
        self.assertFalse(result["strategy_eligible"])
        self.assertIn("high_volatility_direction_not_aligned", result["strategy_hard_blocks"])

    def test_ema_pullback_with_confluence_uses_model_v3_volume_exception(self) -> None:
        metrics = strong_buy_metrics()
        metrics.update({
            "volume_spike": 1.10,
            "bar_pattern_name": "M1_EMA_PULLBACK_BUY",
            "bar_breakout_up": 0.0,
            "bar_pullback_buy": 1.0,
            "trade_history_coverage_sec": 120.0,
            "trade_baseline_bucket_count": 8.0,
            "trade_baseline_min_bucket_count": 4.0,
            "trade_flow_ready": 1.0,
            "trade_flow_known_trade_count_30s": 18.0,
            "trade_flow_known_volume_share_30s": 0.90,
            "trade_flow_min_known_trades_30s": 3.0,
            "trade_flow_min_known_volume_share": 0.50,
        })
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertEqual(result["strategy_edge_model_version"], 3)
        self.assertTrue(result["volume_impulse_confirmed"])
        self.assertEqual(result["volume_confirmation_mode"], "M1_PULLBACK_CONFLUENCE")

    def test_ema_trend_without_fresh_m1_pattern_cannot_pass_strategy_gate(self) -> None:
        metrics = strong_buy_metrics()
        metrics.update({
            "trade_history_coverage_sec": 120.0,
            "trade_count_60s": 60.0,
            "trade_baseline_bucket_count": 8.0,
            "trade_baseline_min_bucket_count": 4.0,
            "entry_minimum_favorable_move_pct": 0.05,
            "entry_target_move_pct": 0.30,
            "bar_pattern_confirmed": 0.0,
            "bar_pattern_name": "",
            "bar_pattern_direction_code": 0.0,
            "bar_breakout_up": 0.0,
            "bar_pullback_buy": 0.0,
            "bar_trend_up": 1.0,
        })
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertEqual(result["market_regime"], "TREND")
        self.assertFalse(result["strategy_eligible"])
        self.assertEqual(result["components"]["m1_pattern"], 0.0)
        self.assertIn("fresh_matching_m1_pattern_required", result["strategy_hard_blocks"])

    def test_regime_research_track_fails_closed_when_cost_or_volume_history_missing(self) -> None:
        metrics = strong_buy_metrics()
        metrics.pop("entry_minimum_favorable_move_pct")
        metrics.pop("entry_target_move_pct")
        metrics.pop("entry_net_reward_to_risk")
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertFalse(result["volume_impulse_confirmed"])
        self.assertFalse(result["economic_edge_available"])
        self.assertFalse(result["strategy_eligible"])
        self.assertIn("planned_move_vs_full_cost_or_net_rr_unavailable", result["strategy_hard_blocks"])



    def test_trend_regime_rejects_flow_below_strong_confirmation_floor(self) -> None:
        metrics = strong_buy_metrics()
        metrics.update({
            "trade_history_coverage_sec": 120.0,
            "trade_count_60s": 60.0,
            "trade_baseline_bucket_count": 8.0,
            "trade_baseline_min_bucket_count": 4.0,
            "entry_minimum_favorable_move_pct": 0.05,
            "entry_target_move_pct": 0.30,
            "trade_flow_imbalance_30s": 0.15,
        })
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertEqual(result["market_regime"], "TREND")
        self.assertFalse(result["strategy_eligible"])
        self.assertEqual(result["strategy_flow_minimum"], 0.20)
        self.assertIn(
            "trend_needs_m1_volume_and_strong_flow_confirmation",
            result["strategy_hard_blocks"],
        )

    def test_trend_regime_blocks_persistent_opposing_queue_even_with_strong_flow(self) -> None:
        metrics = strong_buy_metrics()
        metrics.update({
            "trade_history_coverage_sec": 120.0,
            "trade_count_60s": 60.0,
            "trade_baseline_bucket_count": 8.0,
            "trade_baseline_min_bucket_count": 4.0,
            "entry_minimum_favorable_move_pct": 0.05,
            "entry_target_move_pct": 0.30,
            "trade_flow_imbalance_30s": 0.35,
            "queue_imbalance": -0.15,
            "queue_imbalance_5s": -0.15,
            "queue_imbalance_5s_coverage_sec": 4.0,
            "queue_imbalance_5s_samples": 12,
        })
        result = evaluate_scalping_candidate("BUY", metrics)
        self.assertEqual(result["market_regime"], "TREND")
        self.assertFalse(result["strategy_eligible"])
        self.assertTrue(result["strategy_queue_opposes"])
        self.assertIn("trend_queue_opposes_candidate", result["strategy_hard_blocks"])

    def test_end_to_end_signal_qualification_pipeline_fails_closed_at_each_stage(self) -> None:
        baseline = strong_buy_metrics()
        baseline.update({
            "trade_history_coverage_sec": 120.0,
            "trade_count_60s": 60.0,
            "trade_baseline_bucket_count": 8.0,
            "trade_baseline_min_bucket_count": 4.0,
            "entry_minimum_favorable_move_pct": 0.05,
            "entry_target_move_pct": 0.30,
            "entry_net_reward_to_risk": 1.50,
            "entry_min_net_reward_to_risk": 1.0,
        })

        qualified = evaluate_scalping_candidate("BUY", baseline)
        self.assertEqual(qualified["market_regime"], "TREND")
        self.assertEqual(qualified["strategy_score"], 100.0)
        self.assertEqual(qualified["strategy_score_min"], 80.0)
        self.assertTrue(qualified["strategy_eligible"])
        self.assertEqual(qualified["mode"], "SHADOW_ONLY")
        self.assertNotIn("execution_authorized", qualified)

        failure_cases = (
            ("market_data", {"bid_quote_age_sec": 8.0}, "bbo_stale"),
            (
                "m1_pattern",
                {"_bar_pattern_signal_at_monotonic": time.monotonic() - 30.0},
                "fresh_matching_m1_pattern_required",
            ),
            ("trade_flow", {"trade_data_ready": 0.0}, "trade_flow_unavailable_or_stale"),
            (
                "queue_flow",
                {"trade_flow_imbalance_30s": -0.30},
                "queue_trade_flow_conflict",
            ),
            (
                "spread_atr",
                {"spread_pct": 0.15, "bar_atr_pct": 0.20},
                "spread_to_atr_above_limit",
            ),
            (
                "regime",
                {"trade_count_60s": 2.0, "trade_history_coverage_sec": 120.0},
                "regime_low_liquidity",
            ),
            (
                "economics",
                {"entry_target_move_pct": 0.05},
                "planned_move_does_not_cover_full_round_trip_cost",
            ),
            (
                "score_floor",
                {"entry_target_move_pct": 0.058, "entry_net_reward_to_risk": 1.0},
                None,
            ),
        )

        for stage, updates, expected_block in failure_cases:
            with self.subTest(stage=stage):
                metrics = dict(baseline)
                metrics.update(updates)
                result = evaluate_scalping_candidate("BUY", metrics)
                self.assertFalse(result["strategy_eligible"], result)
                self.assertEqual(result["mode"], "SHADOW_ONLY")
                self.assertNotIn("execution_authorized", result)
                if expected_block is not None:
                    self.assertIn(expected_block, result["strategy_hard_blocks"])
                else:
                    self.assertEqual(result["strategy_score"], 79.0)
                    self.assertEqual(result["strategy_score_min"], 80.0)
                    self.assertEqual(result["strategy_hard_blocks"], [])

    def test_end_to_end_sell_pipeline_is_directionally_symmetric(self) -> None:
        metrics = strong_buy_metrics()
        metrics.update({
            "price_change_pct": -0.20,
            "price_vs_vwap_pct": -0.12,
            "queue_imbalance": -0.32,
            "queue_imbalance_5s": -0.32,
            "trade_flow_imbalance_30s": -0.35,
            "bar_pattern_direction_code": -1.0,
            "bar_pattern_name": "M1_RANGE_BREAKOUT_SELL",
            "bar_breakout_up": 0.0,
            "bar_breakout_down": 1.0,
            "bar_trend_up": 0.0,
            "bar_trend_down": 1.0,
            "trade_history_coverage_sec": 120.0,
            "trade_count_60s": 60.0,
            "trade_baseline_bucket_count": 8.0,
            "trade_baseline_min_bucket_count": 4.0,
        })
        result = evaluate_scalping_candidate("SELL", metrics)

        self.assertEqual(result["side"], "SELL")
        self.assertEqual(result["directional_regime"], "TREND_DOWN")
        self.assertEqual(result["market_regime"], "TREND")
        self.assertEqual(result["strategy_score"], 100.0)
        self.assertEqual(result["strategy_score_min"], 80.0)
        self.assertTrue(result["strategy_eligible"], result)
        self.assertEqual(result["mode"], "SHADOW_ONLY")
        self.assertNotIn("execution_authorized", result)

    def test_invalid_market_data_never_passes_end_to_end_strategy_gate(self) -> None:
        cases = (
            ("nan_quote_age", {"bid_quote_age_sec": float("nan")}, "bbo_stale"),
            ("infinite_quote_age", {"ask_quote_age_sec": float("inf")}, "bbo_stale"),
            ("negative_quote_age", {"bid_quote_age_sec": -0.01}, "bbo_stale"),
            ("invalid_spread", {"spread_pct": float("nan")}, "spread_unavailable_or_invalid"),
            ("crossed_book", {"ask": 99.99}, "bbo_prices_invalid"),
            ("missing_book", {"order_book_valid": 0.0}, "order_book_not_confirmed"),
            ("invalid_atr", {"bar_atr": float("nan")}, "atr_not_ready"),
        )

        for case, updates, expected_block in cases:
            with self.subTest(case=case):
                metrics = strong_buy_metrics()
                metrics.update({
                    "trade_history_coverage_sec": 120.0,
                    "trade_count_60s": 60.0,
                    "trade_baseline_bucket_count": 8.0,
                    "trade_baseline_min_bucket_count": 4.0,
                    "entry_minimum_favorable_move_pct": 0.05,
                    "entry_target_move_pct": 0.30,
                    "entry_net_reward_to_risk": 1.50,
                    "entry_min_net_reward_to_risk": 1.0,
                })
                metrics.update(updates)
                result = evaluate_scalping_candidate("BUY", metrics)

                self.assertFalse(result["eligible"], result)
                self.assertFalse(result["strategy_eligible"], result)
                self.assertIn(expected_block, result["hard_blocks"])
                self.assertEqual(result["mode"], "SHADOW_ONLY")
                self.assertNotIn("execution_authorized", result)

    def test_invalid_signal_results_preserve_complete_success_schema(self) -> None:
        valid_metrics = strong_buy_metrics()
        valid_metrics.update({
            "trade_history_coverage_sec": 120.0,
            "trade_count_60s": 60.0,
            "trade_baseline_bucket_count": 8.0,
            "trade_baseline_min_bucket_count": 4.0,
            "entry_minimum_favorable_move_pct": 0.05,
            "entry_target_move_pct": 0.30,
            "entry_net_reward_to_risk": 1.50,
            "entry_min_net_reward_to_risk": 1.0,
        })
        valid = evaluate_scalping_candidate("BUY", valid_metrics)
        expected_keys = set(valid)

        for direction, metrics in (
            ("HOLD", valid_metrics),
            ("BUY", None),
            ("SELL", []),
        ):
            with self.subTest(direction=direction, metrics_type=type(metrics).__name__):
                result = evaluate_scalping_candidate(direction, metrics)
                self.assertEqual(set(result), expected_keys)
                self.assertFalse(result["strategy_eligible"])
                self.assertEqual(result["mode"], "SHADOW_ONLY")
                self.assertNotIn("execution_authorized", result)

    def test_invalid_direction_and_non_mapping_metrics_fail_closed(self) -> None:
        for direction, metrics in (
            ("HOLD", strong_buy_metrics()),
            ("", strong_buy_metrics()),
            ("BUY", None),
            ("SELL", []),
        ):
            with self.subTest(direction=direction, metrics_type=type(metrics).__name__):
                result = evaluate_scalping_candidate(direction, metrics)
                self.assertFalse(result["eligible"])
                self.assertFalse(result["strategy_eligible"])
                self.assertEqual(result["mode"], "SHADOW_ONLY")
                self.assertNotIn("execution_authorized", result)


    def test_end_to_end_sell_pipeline_fails_closed_symmetrically(self) -> None:
        baseline = strong_buy_metrics()
        baseline.update({
            "price_change_pct": -0.20,
            "price_vs_vwap_pct": -0.12,
            "queue_imbalance": -0.32,
            "queue_imbalance_5s": -0.32,
            "trade_flow_imbalance_30s": -0.35,
            "bar_pattern_direction_code": -1.0,
            "bar_pattern_name": "M1_RANGE_BREAKOUT_SELL",
            "bar_breakout_up": 0.0,
            "bar_breakout_down": 1.0,
            "bar_trend_up": 0.0,
            "bar_trend_down": 1.0,
            "trade_history_coverage_sec": 120.0,
            "trade_count_60s": 60.0,
            "trade_baseline_bucket_count": 8.0,
            "trade_baseline_min_bucket_count": 4.0,
        })
        qualified = evaluate_scalping_candidate("SELL", baseline)
        self.assertTrue(qualified["strategy_eligible"], qualified)
        self.assertEqual(qualified["strategy_score"], 100.0)

        failure_cases = (
            ("stale_quote", {"bid_quote_age_sec": 8.0}, "bbo_stale"),
            (
                "stale_pattern",
                {"_bar_pattern_signal_at_monotonic": time.monotonic() - 30.0},
                "fresh_matching_m1_pattern_required",
            ),
            ("stale_flow", {"trade_data_ready": 0.0}, "trade_flow_unavailable_or_stale"),
            (
                "queue_flow_conflict",
                {"queue_imbalance_5s": -0.30, "queue_imbalance": -0.30,
                 "trade_flow_imbalance_30s": 0.30},
                "queue_trade_flow_conflict",
            ),
            (
                "spread_atr",
                {"spread_pct": 0.15, "bar_atr_pct": 0.20},
                "spread_to_atr_above_limit",
            ),
            (
                "low_liquidity",
                {"trade_count_60s": 2.0, "trade_history_coverage_sec": 120.0},
                "regime_low_liquidity",
            ),
            (
                "insufficient_economics",
                {"entry_target_move_pct": 0.05},
                "planned_move_does_not_cover_full_round_trip_cost",
            ),
            (
                "invalid_economics",
                {"entry_target_move_pct": float("nan")},
                "planned_move_vs_full_cost_or_net_rr_unavailable",
            ),
        )
        for stage, updates, expected_block in failure_cases:
            with self.subTest(stage=stage):
                metrics = dict(baseline)
                metrics.update(updates)
                result = evaluate_scalping_candidate("SELL", metrics)
                self.assertFalse(result["strategy_eligible"], result)
                self.assertIn(expected_block, result["strategy_hard_blocks"])
                self.assertEqual(result["mode"], "SHADOW_ONLY")
                self.assertNotIn("execution_authorized", result)

        below_floor = dict(baseline)
        below_floor.update({
            "entry_target_move_pct": 0.058,
            "entry_net_reward_to_risk": 1.0,
        })
        result = evaluate_scalping_candidate("SELL", below_floor)
        self.assertFalse(result["strategy_eligible"], result)
        self.assertEqual(result["strategy_score"], 79.0)
        self.assertEqual(result["strategy_score_min"], 80.0)
        self.assertEqual(result["strategy_hard_blocks"], [])

if __name__ == "__main__":
    unittest.main()
