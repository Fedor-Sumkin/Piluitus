from __future__ import annotations

import math
import unittest

from strategy.market_data_readiness import assess_market_data_readiness


def ready_metrics(**overrides):
    values = {
        "bid_ask_available": 1.0, "spread_available": 1.0,
        "order_book_valid": 1.0, "spread_pct": 0.05,
        "bid": 100.0, "ask": 100.05, "bar_atr": 0.2,
        "bar_atr_periods": 5, "bbo_max_age_sec": 2.0,
        "bid_quote_age_sec": 0.2, "ask_quote_age_sec": 0.3,
        "queue_imbalance_5s_available": 1.0, "queue_imbalance_available": 1.0,
        "queue_imbalance_5s_age_sec": 0.2, "queue_imbalance_5s": 0.2,
        "queue_imbalance_5s_coverage_sec": 3.0, "queue_imbalance_5s_samples": 5,
        "trade_data_ready": 1.0, "trade_metrics_age_sec": 1.0,
        "trade_flow_imbalance_30s": 0.2,
    }
    values.update(overrides)
    return values


class MarketDataReadinessTests(unittest.TestCase):
    def test_complete_fresh_market_data_passes(self):
        result = assess_market_data_readiness(ready_metrics())
        self.assertEqual(result["hard_blocks"], [])
        self.assertTrue(result["queue_history_ready"])
        self.assertTrue(result["flow_ready"])

    def test_missing_bbo_and_order_book_fail_closed(self):
        result = assess_market_data_readiness(ready_metrics(
            bid_ask_available=0.0, order_book_valid=0.0,
        ))
        self.assertIn("bbo_unavailable", result["hard_blocks"])
        self.assertIn("order_book_not_confirmed", result["hard_blocks"])

    def test_spread_boundaries_are_preserved(self):
        self.assertNotIn("spread_above_0.50_pct", assess_market_data_readiness(
            ready_metrics(spread_pct=0.50)
        )["hard_blocks"])
        self.assertIn("spread_above_0.50_pct", assess_market_data_readiness(
            ready_metrics(spread_pct=0.500001)
        )["hard_blocks"])
        self.assertIn("spread_unavailable_or_invalid", assess_market_data_readiness(
            ready_metrics(spread_pct=math.nan)
        )["hard_blocks"])

    def test_invalid_bbo_and_atr_history_are_blocked(self):
        result = assess_market_data_readiness(ready_metrics(
            bid=0.0, bar_atr=0.0, bar_atr_periods=4,
        ))
        self.assertIn("bbo_prices_invalid", result["hard_blocks"])
        self.assertIn("atr_not_ready", result["hard_blocks"])

    def test_quote_age_clamp_and_boundaries_are_preserved(self):
        at_boundary = assess_market_data_readiness(ready_metrics(
            bbo_max_age_sec=20.0, bid_quote_age_sec=5.0, ask_quote_age_sec=5.0,
        ))
        self.assertNotIn("bbo_stale", at_boundary["hard_blocks"])
        stale = assess_market_data_readiness(ready_metrics(
            bbo_max_age_sec=20.0, bid_quote_age_sec=5.0001,
        ))
        self.assertIn("bbo_stale", stale["hard_blocks"])
        negative = assess_market_data_readiness(ready_metrics(bid_quote_age_sec=-0.01))
        self.assertIn("bbo_stale", negative["hard_blocks"])

    def test_queue_history_requires_freshness_coverage_and_sample_count(self):
        base = assess_market_data_readiness(ready_metrics())
        self.assertTrue(base["queue_history_ready"])
        for overrides in (
            {"queue_imbalance_5s_age_sec": 2.01},
            {"queue_imbalance_5s_coverage_sec": 2.99},
            {"queue_imbalance_5s_samples": 4},
            {"queue_imbalance_5s_available": 0.0},
        ):
            with self.subTest(overrides=overrides):
                result = assess_market_data_readiness(ready_metrics(**overrides))
                self.assertFalse(result["queue_history_ready"])

    def test_trade_flow_freshness_boundary_is_five_seconds(self):
        fresh = assess_market_data_readiness(ready_metrics(trade_metrics_age_sec=5.0))
        self.assertTrue(fresh["flow_ready"])
        stale = assess_market_data_readiness(ready_metrics(trade_metrics_age_sec=5.0001))
        self.assertFalse(stale["flow_ready"])
        negative = assess_market_data_readiness(ready_metrics(trade_metrics_age_sec=-0.01))
        self.assertFalse(negative["flow_ready"])


if __name__ == "__main__":
    unittest.main()
