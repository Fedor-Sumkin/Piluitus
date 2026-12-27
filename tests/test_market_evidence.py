from __future__ import annotations

import math
import unittest
from unittest.mock import patch

from strategy.market_evidence import classify_m1_evidence_state


class M1EvidenceStateTests(unittest.TestCase):
    def _base(self):
        return {"bar_count": 30, "bar_atr_periods": 14, "bar_atr_age_sec": 5}

    def test_closed_pattern_alignment_and_opposition(self):
        metrics = {
            **self._base(),
            "bar_pattern_confirmed": 1,
            "bar_pattern_direction_code": 1,
        }
        self.assertEqual(classify_m1_evidence_state(metrics, "BUY"), "ALIGNED")
        self.assertEqual(classify_m1_evidence_state(metrics, "SELL"), "OPPOSITE")

    def test_legacy_metric_aliases_are_supported(self):
        metrics = {
            **self._base(),
            "m1_pattern_confirmed": 1,
            "m1_pattern_direction_code": -1,
        }
        self.assertEqual(classify_m1_evidence_state(metrics, "SELL"), "ALIGNED")

    def test_stale_or_incomplete_atr_fails_closed(self):
        metrics = {**self._base(), "bar_atr_age_sec": 121}
        self.assertEqual(classify_m1_evidence_state(metrics, "BUY"), "UNAVAILABLE")
        metrics = {**self._base(), "bar_atr_periods": 4}
        self.assertEqual(classify_m1_evidence_state(metrics, "BUY"), "UNAVAILABLE")

    def test_trend_fallback_requires_21_bars(self):
        metrics = {**self._base(), "bar_count": 20, "bar_trend_up": 1}
        self.assertEqual(classify_m1_evidence_state(metrics, "BUY"), "UNAVAILABLE")
        metrics["bar_count"] = 21
        self.assertEqual(classify_m1_evidence_state(metrics, "BUY"), "ALIGNED")
        self.assertEqual(classify_m1_evidence_state(metrics, "SELL"), "OPPOSITE")

    def test_conflicting_trend_flags_are_unavailable(self):
        metrics = {**self._base(), "bar_trend_up": 1, "bar_trend_down": 1}
        self.assertEqual(classify_m1_evidence_state(metrics, "BUY"), "UNAVAILABLE")

    def test_invalid_direction_or_metrics_are_unavailable(self):
        self.assertEqual(classify_m1_evidence_state({}, "SIDEWAYS"), "UNAVAILABLE")
        self.assertEqual(classify_m1_evidence_state(None, "BUY"), "UNAVAILABLE")

    def test_atr_age_setting_remains_configurable(self):
        metrics = {**self._base(), "bar_atr_age_sec": 30}
        with patch(
            "strategy.market_evidence.get_parameter",
            side_effect=lambda name, default=None: 20.0 if name == "ATR_MAX_AGE_SEC" else default,
        ):
            self.assertEqual(classify_m1_evidence_state(metrics, "BUY"), "UNAVAILABLE")

    def test_shared_numeric_parser_preserves_scalar_and_fail_closed_semantics(self):
        cases = [
            ({"bar_count": "21", "bar_atr_periods": "14", "bar_atr_age_sec": "5", "bar_trend_up": "1"}, "ALIGNED"),
            ({"bar_count": True, "bar_atr_periods": 14, "bar_atr_age_sec": 5, "bar_trend_up": True}, "UNAVAILABLE"),
            ({"bar_count": 30, "bar_atr_periods": 14, "bar_atr_age_sec": math.nan}, "UNAVAILABLE"),
            ({"bar_count": 30, "bar_atr_periods": 14, "bar_atr_age_sec": math.inf}, "UNAVAILABLE"),
            ({"bar_count": 30, "bar_atr_periods": 14, "bar_atr_age_sec": "invalid"}, "UNAVAILABLE"),
        ]
        for metrics, expected in cases:
            with self.subTest(metrics=metrics):
                self.assertEqual(classify_m1_evidence_state(metrics, "BUY"), expected)


if __name__ == "__main__":
    unittest.main()
