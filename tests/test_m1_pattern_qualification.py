from __future__ import annotations

import unittest

from strategy.m1_pattern_qualification import evaluate_m1_pattern


def metrics(**overrides):
    values = {
        "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
        "bar_pattern_confirmed": 1.0,
        "bar_breakout_up": 1.0,
        "bar_pattern_direction_code": 1.0,
        "_bar_pattern_signal_at_monotonic": 99.0,
        "bar_pattern_quality_score": 80.0,
        "bar_trend_up": 1.0,
        "bar_trend_down": 0.0,
    }
    values.update(overrides)
    return values


class M1PatternQualificationTests(unittest.TestCase):
    def test_fresh_matching_pattern_gets_quality_weight(self):
        result = evaluate_m1_pattern("BUY", metrics(), now_monotonic=100.0, max_age_sec=15.0)
        self.assertTrue(result["pattern_confirmed"])
        self.assertTrue(result["matching_pattern"])
        self.assertTrue(result["trend_aligned"])
        self.assertEqual(result["component"], 16.0)
        self.assertEqual(result["hard_blocks"], [])

    def test_legacy_missing_quality_retains_full_weight(self):
        data = metrics()
        data.pop("bar_pattern_quality_score")
        result = evaluate_m1_pattern("BUY", data, now_monotonic=100.0, max_age_sec=15.0)
        self.assertEqual(result["component"], 20.0)

    def test_quality_is_clamped_to_zero_and_one_hundred(self):
        low = evaluate_m1_pattern("BUY", metrics(bar_pattern_quality_score=-1), now_monotonic=100.0, max_age_sec=15.0)
        high = evaluate_m1_pattern("BUY", metrics(bar_pattern_quality_score=150), now_monotonic=100.0, max_age_sec=15.0)
        self.assertEqual(low["component"], 20.0)
        self.assertEqual(high["component"], 20.0)

    def test_stale_and_future_pattern_timestamps_fail_closed(self):
        stale = evaluate_m1_pattern("BUY", metrics(_bar_pattern_signal_at_monotonic=80.0), now_monotonic=100.0, max_age_sec=15.0)
        future = evaluate_m1_pattern("BUY", metrics(_bar_pattern_signal_at_monotonic=100.3), now_monotonic=100.0, max_age_sec=15.0)
        self.assertFalse(stale["pattern_confirmed"])
        self.assertFalse(future["pattern_confirmed"])
        self.assertIn("fresh_matching_m1_pattern_required", stale["hard_blocks"])

    def test_future_timestamp_tolerance_and_max_age_boundary_are_inclusive(self):
        early = evaluate_m1_pattern("BUY", metrics(_bar_pattern_signal_at_monotonic=100.25), now_monotonic=100.0, max_age_sec=15.0)
        old = evaluate_m1_pattern("BUY", metrics(_bar_pattern_signal_at_monotonic=85.0), now_monotonic=100.0, max_age_sec=15.0)
        self.assertTrue(early["matching_pattern"])
        self.assertTrue(old["matching_pattern"])

    def test_opposing_pattern_is_a_hard_block(self):
        result = evaluate_m1_pattern(
            "BUY",
            metrics(
                bar_pattern_name="M1_RANGE_BREAKOUT_SELL",
                bar_breakout_up=0.0,
                bar_breakout_down=1.0,
                bar_pattern_direction_code=-1.0,
            ),
            now_monotonic=100.0,
            max_age_sec=15.0,
        )
        self.assertTrue(result["pattern_confirmed"])
        self.assertFalse(result["matching_pattern"])
        self.assertIn("m1_pattern_conflicts_with_candidate", result["hard_blocks"])

    def test_missing_trigger_or_direction_confirmation_requires_pattern(self):
        for overrides in (
            {"bar_pattern_confirmed": 0.0},
            {"bar_breakout_up": 0.0},
            {"bar_pattern_direction_code": -1.0},
        ):
            with self.subTest(overrides=overrides):
                result = evaluate_m1_pattern("BUY", metrics(**overrides), now_monotonic=100.0, max_age_sec=15.0)
                self.assertFalse(result["matching_pattern"])
                self.assertIn("fresh_matching_m1_pattern_required", result["hard_blocks"])


if __name__ == "__main__":
    unittest.main()
