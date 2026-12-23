from __future__ import annotations

import unittest

from strategy.signal_input_context import build_signal_input_context


class SignalInputContextTests(unittest.TestCase):
    def test_builds_m1_state_and_feature_snapshot_without_mutating_source(self):
        metrics = {
            "bar_count": 24,
            "bar_atr_periods": 14,
            "bar_atr_age_sec": 5.0,
            "bar_trend_up": 1.0,
            "bar_trend_down": 0.0,
            "current_price": 101.5,
            "spread_pct": 0.02,
        }

        result = build_signal_input_context(metrics, "BUY")

        self.assertEqual(result["metrics"]["m1_evidence_state"], "ALIGNED")
        self.assertEqual(result["features"]["m1_evidence_state"], "ALIGNED")
        self.assertEqual(result["features"]["current_price"], 101.5)
        self.assertNotIn("m1_evidence_state", metrics)

    def test_invalid_or_non_mapping_input_fails_closed(self):
        for metrics in (None, [], "invalid"):
            with self.subTest(metrics=metrics):
                result = build_signal_input_context(metrics, "BUY")
                self.assertEqual(result["metrics"]["m1_evidence_state"], "UNAVAILABLE")
                self.assertEqual(result["features"]["m1_evidence_state"], "UNAVAILABLE")

    def test_non_directional_candidate_has_unavailable_m1_state(self):
        result = build_signal_input_context(
            {
                "bar_count": 24,
                "bar_atr_periods": 14,
                "bar_atr_age_sec": 5.0,
                "bar_trend_up": 1.0,
            },
            "HOLD",
        )
        self.assertEqual(result["metrics"]["m1_evidence_state"], "UNAVAILABLE")


if __name__ == "__main__":
    unittest.main()
