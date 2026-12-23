from __future__ import annotations

import math
import unittest

from strategy.regime_qualification import qualify_regime_candidate


def valid_inputs(**overrides):
    values = {
        "side": "BUY",
        "market_regime": "TREND",
        "directional_regime": "TREND_UP",
        "matching_pattern": True,
        "volume_impulse_confirmed": True,
        "flow_support": True,
        "queue_support": True,
        "queue_opposes": False,
        "signed_flow": 0.30,
        "signed_momentum": 0.20,
        "economic_edge_available": True,
        "economic_coverage": 2.0,
        "expected_net_edge": 0.10,
        "net_reward_to_risk": 1.5,
        "minimum_net_reward_to_risk": 1.0,
    }
    values.update(overrides)
    return values


class RegimeQualificationPolicyTests(unittest.TestCase):
    def test_aligned_trend_candidate_passes_and_keeps_variant(self):
        blocks, variant = qualify_regime_candidate(**valid_inputs())
        self.assertEqual(blocks, [])
        self.assertEqual(variant, "TREND_CONTINUATION")

    def test_trend_requires_direction_pattern_volume_flow_and_queue(self):
        blocks, _ = qualify_regime_candidate(**valid_inputs(
            directional_regime="TREND_DOWN",
            matching_pattern=False,
            volume_impulse_confirmed=False,
            flow_support=False,
            queue_opposes=True,
        ))
        self.assertEqual(set(blocks), {
            "trend_direction_not_aligned",
            "trend_needs_m1_volume_and_strong_flow_confirmation",
            "trend_queue_opposes_candidate",
        })

    def test_high_volatility_requires_aligned_direction_and_strong_flow(self):
        blocks, variant = qualify_regime_candidate(**valid_inputs(
            market_regime="HIGH_VOLATILITY",
            directional_regime="TREND_DOWN",
            matching_pattern=False,
            signed_flow=0.19,
        ))
        self.assertEqual(set(blocks), {
            "high_volatility_direction_not_aligned",
            "high_volatility_needs_m1_volume_and_strong_flow",
        })
        self.assertEqual(variant, "HIGH_VOLATILITY_CONFIRMED_IMPULSE")

    def test_range_requires_pattern_queue_flow_and_positive_momentum(self):
        blocks, variant = qualify_regime_candidate(**valid_inputs(
            market_regime="RANGE_OR_MIXED",
            matching_pattern=False,
            queue_support=False,
            flow_support=False,
            signed_momentum=0.0,
        ))
        self.assertEqual(set(blocks), {
            "range_needs_fresh_breakout_queue_and_flow",
            "range_breakout_momentum_not_confirmed",
        })
        self.assertEqual(variant, "RANGE_BREAKOUT_PULLBACK")

    def test_low_liquidity_is_always_blocked(self):
        blocks, variant = qualify_regime_candidate(**valid_inputs(
            market_regime="LOW_LIQUIDITY",
        ))
        self.assertIn("regime_low_liquidity", blocks)
        self.assertEqual(variant, "BLOCKED_LOW_LIQUIDITY")

    def test_unknown_regime_fails_closed(self):
        blocks, variant = qualify_regime_candidate(**valid_inputs(
            market_regime="UNCLASSIFIED",
        ))
        self.assertIn("market_regime_unavailable", blocks)
        self.assertEqual(variant, "UNAVAILABLE")

    def test_economic_edge_missing_or_non_finite_fails_closed(self):
        for coverage in (math.nan, math.inf, -math.inf):
            with self.subTest(coverage=coverage):
                blocks, _ = qualify_regime_candidate(**valid_inputs(
                    economic_coverage=coverage,
                ))
                self.assertIn(
                    "planned_move_vs_full_cost_or_net_rr_unavailable", blocks
                )

    def test_non_positive_edge_and_low_net_reward_risk_are_independent_blocks(self):
        blocks, _ = qualify_regime_candidate(**valid_inputs(
            expected_net_edge=0.0,
            net_reward_to_risk=0.99,
        ))
        self.assertIn("planned_move_does_not_cover_full_round_trip_cost", blocks)
        self.assertIn("net_reward_to_risk_below_minimum", blocks)

    def test_non_finite_economic_inputs_fail_closed_individually(self):
        for key in (
            "economic_coverage",
            "expected_net_edge",
            "net_reward_to_risk",
            "minimum_net_reward_to_risk",
        ):
            for value in (math.nan, math.inf, -math.inf):
                with self.subTest(key=key, value=value):
                    blocks, _ = qualify_regime_candidate(**valid_inputs(**{key: value}))
                    self.assertIn(
                        "planned_move_vs_full_cost_or_net_rr_unavailable",
                        blocks,
                    )
                    self.assertNotIn(
                        "planned_move_does_not_cover_full_round_trip_cost",
                        blocks,
                    )
                    self.assertNotIn("net_reward_to_risk_below_minimum", blocks)

    def test_non_finite_directional_flow_cannot_satisfy_regime_confirmation(self):
        for regime, expected_block in (
            ("TREND", "trend_needs_m1_volume_and_strong_flow_confirmation"),
            ("HIGH_VOLATILITY", "high_volatility_needs_m1_volume_and_strong_flow"),
            ("RANGE_OR_MIXED", "range_needs_fresh_breakout_queue_and_flow"),
        ):
            with self.subTest(regime=regime):
                directional_regime = "TREND_UP" if regime != "HIGH_VOLATILITY" else "TREND_UP"
                blocks, _ = qualify_regime_candidate(**valid_inputs(
                    market_regime=regime,
                    directional_regime=directional_regime,
                    signed_flow=math.nan,
                    flow_support=True,
                    queue_support=True,
                ))
                self.assertIn(expected_block, blocks)


if __name__ == "__main__":
    unittest.main()
