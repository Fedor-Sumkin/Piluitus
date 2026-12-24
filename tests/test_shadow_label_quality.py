import unittest
from unittest.mock import patch

from shadow_outcomes import ShadowForwardTracker
from strategy.shadow_label_quality import deduplicate_shadow_labels, positive_integer


def fresh_metrics():
    return {
        "bid": 99.0,
        "ask": 101.0,
        "bid_quote_age_sec": 0.1,
        "ask_quote_age_sec": 0.1,
        "bid_ask_available": 1.0,
        "spread_available": 1.0,
        "bbo_max_age_sec": 2.0,
        "price_change_pct": 0.25,
        "price_vs_vwap_pct": 0.12,
        "bar_pattern_confirmed": 1.0,
        "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
    }


class ShadowLabelQualityTests(unittest.TestCase):
    def test_valid_label_with_lag_over_ten_seconds_is_separated_as_delayed(self):
        tracker = ShadowForwardTracker(
            horizons_seconds=(1,),
            max_label_lag_sec=30.0,
            on_time_label_lag_sec=10.0,
        )
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 112.0]):
            tracker.record_candidate(
                "TEST", "BUY", fresh_metrics(), {"score": 90, "eligible": True}
            )
            labels = tracker.observe_market_tick("TEST", fresh_metrics())

        self.assertEqual(len(labels), 1)
        self.assertEqual(labels[0]["result"], "OK")
        self.assertEqual(labels[0]["label_quality"], "DELAYED")
        self.assertEqual(labels[0]["label_lag_sec"], 11.0)
        self.assertEqual(labels[0]["price_change_pct"], 0.25)
        self.assertEqual(labels[0]["price_vs_vwap_pct"], 0.12)

    def test_expired_label_window_with_fresh_bbo_is_classified_as_label_late(self):
        tracker = ShadowForwardTracker(
            horizons_seconds=(1,),
            max_label_lag_sec=1.0,
            on_time_label_lag_sec=0.1,
        )
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[300.0, 302.5]):
            tracker.record_candidate(
                "TEST", "BUY", fresh_metrics(), {"score": 86, "eligible": True}
            )
            labels = tracker.observe_market_tick("TEST", fresh_metrics())

        self.assertEqual(len(labels), 1)
        self.assertEqual(labels[0]["result"], "LABEL_LATE")
        self.assertEqual(labels[0]["label_quality"], "LABEL_LATE")
        self.assertEqual(labels[0]["bbo_unavailable_reason"], "LABEL_LATE")
        self.assertEqual(labels[0]["no_fresh_bbo_observations"], 0)

    def test_missing_fresh_bbo_is_not_mixed_with_valid_delayed_labels(self):
        tracker = ShadowForwardTracker(
            horizons_seconds=(1,),
            max_label_lag_sec=1.0,
            on_time_label_lag_sec=0.1,
        )
        stale = fresh_metrics()
        stale["bid_quote_age_sec"] = 5.0
        stale["ask_quote_age_sec"] = 5.0
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[200.0, 202.1]):
            tracker.record_candidate(
                "TEST", "SELL", fresh_metrics(), {"score": 88, "eligible": True}
            )
            labels = tracker.observe_market_tick("TEST", stale)

        self.assertEqual(len(labels), 1)
        self.assertEqual(labels[0]["result"], "NO_FRESH_BBO")
        self.assertEqual(labels[0]["label_quality"], "NO_FRESH_BBO")
        self.assertEqual(labels[0]["bbo_unavailable_reason"], "BID_STALE")
        self.assertEqual(labels[0]["no_fresh_bbo_observations"], 1)


    def test_fractional_horizons_are_rejected_instead_of_truncated(self):
        rows = [
            {"candidate_id": "candidate-60", "horizon_sec": 60, "result": "OK"},
            {"candidate_id": "candidate-60-fraction", "horizon_sec": 60.9, "result": "OK"},
            {"candidate_id": "candidate-subsecond", "horizon_sec": 0.9, "result": "OK"},
        ]
        selected = deduplicate_shadow_labels(rows)
        self.assertEqual([row["candidate_id"] for row in selected], ["candidate-60"])
        self.assertIsNone(positive_integer(60.9))
        self.assertIsNone(positive_integer(0.9))
        self.assertEqual(positive_integer("60"), 60)


if __name__ == "__main__":
    unittest.main()
