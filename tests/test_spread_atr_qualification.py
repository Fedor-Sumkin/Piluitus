from __future__ import annotations

import math
import unittest

from strategy.spread_atr_qualification import evaluate_spread_atr, normalize_max_spread_atr_ratio


class SpreadAtrQualificationTests(unittest.TestCase):
    def test_scoring_breakpoints_are_inclusive(self):
        for ratio, component in ((0.10, 15.0), (0.20, 12.0), (0.35, 8.0), (0.50, 4.0)):
            with self.subTest(ratio=ratio):
                result = evaluate_spread_atr(
                    spread_pct=ratio * 0.2, atr_pct=0.2, configured_max_ratio=2.0,
                )
                self.assertAlmostEqual(result["ratio"], ratio)
                self.assertEqual(result["component"], component)
                self.assertEqual(result["hard_blocks"], [])

    def test_score_is_zero_above_last_scoring_breakpoint(self):
        result = evaluate_spread_atr(spread_pct=0.1002, atr_pct=0.2, configured_max_ratio=2.0)
        self.assertEqual(result["component"], 0.0)
        self.assertEqual(result["reasons"], ["spread_to_atr_ratio=0.501"])

    def test_configured_limit_is_strict_and_independent_from_score_breakpoints(self):
        at_limit = evaluate_spread_atr(spread_pct=0.1, atr_pct=0.2, configured_max_ratio=0.5)
        above_limit = evaluate_spread_atr(spread_pct=0.100001, atr_pct=0.2, configured_max_ratio=0.5)
        self.assertNotIn("spread_to_atr_above_limit", at_limit["hard_blocks"])
        self.assertIn("spread_to_atr_above_limit", above_limit["hard_blocks"])

    def test_invalid_measurements_fail_closed(self):
        for spread, atr in (
            (math.nan, 0.2), (math.inf, 0.2), (-0.001, 0.2),
            (0.02, math.nan), (0.02, math.inf), (0.02, 0.0), (0.02, -0.1),
            (None, 0.2), ("bad", 0.2),
        ):
            with self.subTest(spread=spread, atr=atr):
                result = evaluate_spread_atr(spread_pct=spread, atr_pct=atr, configured_max_ratio=0.5)
                self.assertTrue(math.isinf(result["ratio"]))
                self.assertEqual(result["component"], 0.0)
                self.assertEqual(result["hard_blocks"], ["spread_atr_unavailable"])
                self.assertEqual(result["reasons"], ["spread_to_atr_ratio_unavailable"])

    def test_limit_configuration_fallbacks_and_clamps(self):
        for configured, expected in (
            ("bad", 0.5), (None, 0.5), (math.nan, 0.5), (math.inf, 0.5),
            (0.0, 0.5), (-1.0, 0.5), (0.01, 0.05), (3.0, 2.0),
        ):
            with self.subTest(configured=configured):
                self.assertEqual(normalize_max_spread_atr_ratio(configured), expected)

    def test_default_configuration(self):
        result = evaluate_spread_atr(spread_pct=0.025, atr_pct=0.2)
        self.assertEqual(result["max_ratio"], 0.5)
        self.assertEqual(result["ratio"], 0.125)
        self.assertEqual(result["component"], 12.0)
        self.assertEqual(result["reasons"], ["spread_to_atr_ratio=0.125"])


if __name__ == "__main__":
    unittest.main()
