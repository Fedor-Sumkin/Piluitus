from __future__ import annotations

import math
import unittest

from strategy.signal_score import (
    ECONOMIC_EDGE_WEIGHT,
    STRATEGY_SCORE_MINIMUM,
    calculate_strategy_score,
)


class StrategyScoreContractTests(unittest.TestCase):
    def _score(self, **overrides):
        values = {
            "matching_pattern": True,
            "volume_impulse_confirmed": True,
            "flow_support": True,
            "queue_support": True,
            "economic_edge_available": True,
            "expected_net_edge": 0.20,
            "net_edge_to_cost_ratio": 1.0,
            "net_reward_to_risk": 1.5,
            "minimum_net_reward_to_risk": 1.0,
        }
        values.update(overrides)
        return calculate_strategy_score(**values)

    def test_full_component_confluence_reaches_100_points(self):
        score, edge = self._score(net_edge_to_cost_ratio=2.0)
        self.assertEqual(score, 100.0)
        self.assertEqual(edge, ECONOMIC_EDGE_WEIGHT)

    def test_each_component_has_explicit_weight_and_total_is_additive(self):
        score, edge = self._score(
            matching_pattern=False,
            volume_impulse_confirmed=True,
            flow_support=False,
            queue_support=True,
            net_edge_to_cost_ratio=0.4,
        )
        self.assertEqual(edge, 10.0)
        self.assertEqual(score, 45.0)

    def test_economic_edge_is_zero_when_unavailable_or_non_positive(self):
        self.assertEqual(self._score(economic_edge_available=False)[1], 0.0)
        self.assertEqual(self._score(expected_net_edge=0.0)[1], 0.0)
        self.assertEqual(self._score(expected_net_edge=math.nan)[1], 0.0)

    def test_economic_edge_is_zero_below_minimum_net_reward_to_risk(self):
        score, edge = self._score(net_reward_to_risk=0.99)
        self.assertEqual(edge, 0.0)
        self.assertEqual(score, 75.0)

    def test_economic_edge_is_clamped_to_its_weight(self):
        self.assertEqual(self._score(net_edge_to_cost_ratio=10.0)[1], 25.0)
        self.assertEqual(self._score(net_edge_to_cost_ratio=-1.0)[1], 0.0)

    def test_score_floor_is_a_research_threshold_not_execution_authority(self):
        score, _ = self._score()
        self.assertEqual(STRATEGY_SCORE_MINIMUM, 80.0)
        self.assertEqual(score, 100.0)
        self.assertGreaterEqual(score, STRATEGY_SCORE_MINIMUM)


if __name__ == "__main__":
    unittest.main()
