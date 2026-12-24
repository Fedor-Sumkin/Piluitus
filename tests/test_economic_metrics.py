from __future__ import annotations

import math
import unittest

from strategy.economic_metrics import calculate_economic_metrics


class EconomicMetricsTests(unittest.TestCase):
    def valid_metrics(self, **overrides):
        values = {
            "entry_minimum_favorable_move_pct": 0.05,
            "entry_target_move_pct": 0.06,
            "entry_net_reward_to_risk": 1.2,
            "entry_min_net_reward_to_risk": 1.0,
        }
        values.update(overrides)
        return values

    def test_calculates_existing_model_v3_economic_ratios(self):
        result = calculate_economic_metrics(self.valid_metrics())
        self.assertTrue(result["available"])
        self.assertAlmostEqual(result["expected_net_edge"], 0.01)
        self.assertAlmostEqual(result["coverage_ratio"], 1.2)
        self.assertAlmostEqual(result["edge_to_cost_ratio"], 0.2)
        self.assertEqual(result["net_reward_to_risk"], 1.2)

    def test_missing_required_metric_fails_closed(self):
        for key in (
            "entry_minimum_favorable_move_pct",
            "entry_target_move_pct",
            "entry_net_reward_to_risk",
        ):
            with self.subTest(key=key):
                values = self.valid_metrics()
                values.pop(key)
                result = calculate_economic_metrics(values)
                self.assertFalse(result["available"])
                self.assertTrue(math.isnan(result["expected_net_edge"]))
                self.assertTrue(math.isnan(result["coverage_ratio"]))
                self.assertTrue(math.isnan(result["edge_to_cost_ratio"]))

    def test_invalid_non_finite_and_non_numeric_required_values_fail_closed(self):
        for key in (
            "entry_minimum_favorable_move_pct",
            "entry_target_move_pct",
            "entry_net_reward_to_risk",
        ):
            for value in (None, "bad", math.nan, math.inf, -math.inf):
                with self.subTest(key=key, value=value):
                    result = calculate_economic_metrics(self.valid_metrics(**{key: value}))
                    self.assertFalse(result["available"])

    def test_invalid_explicit_minimum_reward_risk_fails_closed(self):
        for value in (None, "bad", math.nan, math.inf, -math.inf):
            with self.subTest(value=value):
                result = calculate_economic_metrics(
                    self.valid_metrics(entry_min_net_reward_to_risk=value)
                )
                self.assertFalse(result["available"])
                self.assertTrue(math.isnan(result["minimum_net_reward_to_risk"]))

    def test_zero_or_negative_minimum_move_fails_closed(self):
        for value in (0.0, -0.01):
            with self.subTest(value=value):
                result = calculate_economic_metrics(
                    self.valid_metrics(entry_minimum_favorable_move_pct=value)
                )
                self.assertFalse(result["available"])

    def test_default_minimum_reward_risk_is_preserved_only_when_missing(self):
        values = self.valid_metrics()
        values.pop("entry_min_net_reward_to_risk")
        result = calculate_economic_metrics(values)
        self.assertTrue(result["available"])
        self.assertEqual(result["minimum_net_reward_to_risk"], 1.0)

    def test_numeric_boolean_conversion_matches_shared_parser(self):
        result = calculate_economic_metrics(
            self.valid_metrics(entry_net_reward_to_risk=True)
        )
        self.assertTrue(result["available"])
        self.assertEqual(result["net_reward_to_risk"], 1.0)

    def test_negative_edge_is_reported_not_clamped(self):
        result = calculate_economic_metrics(
            self.valid_metrics(entry_target_move_pct=0.04)
        )
        self.assertTrue(result["available"])
        self.assertAlmostEqual(result["expected_net_edge"], -0.01)
        self.assertAlmostEqual(result["edge_to_cost_ratio"], -0.2)


if __name__ == "__main__":
    unittest.main()
