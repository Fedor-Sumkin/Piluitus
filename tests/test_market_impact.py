from __future__ import annotations

import unittest

from execution.market_impact import estimate_book_execution


class MarketImpactTests(unittest.TestCase):
    def test_buy_sweeps_asks_best_to_worst_and_calculates_vwap(self):
        result = estimate_book_execution(
            [[101.0, 3], [100.0, 2], [102.0, 5]],
            transaction_side="BUY", quantity=4, best_bid=99.0, best_ask=100.0,
        )
        self.assertEqual(result["status"], "ESTIMATED")
        self.assertAlmostEqual(result["estimated_vwap"], 100.25)
        self.assertAlmostEqual(result["estimated_market_impact_bps"], 25.0)
        self.assertEqual(result["consumed_levels"], [
            {"price": 100.0, "quantity": 2.0},
            {"price": 101.0, "quantity": 2.0},
        ])

    def test_sell_sweeps_bids_best_to_worst(self):
        result = estimate_book_execution(
            [[98.0, 5], [100.0, 2], [99.0, 3]],
            transaction_side="SELL", quantity=4,
        )
        self.assertEqual(result["status"], "ESTIMATED")
        self.assertAlmostEqual(result["estimated_vwap"], 99.5)
        self.assertAlmostEqual(result["estimated_market_impact_bps"], 50.0)

    def test_insufficient_depth_does_not_extrapolate_or_claim_full_fill(self):
        result = estimate_book_execution(
            [[100.0, 2], [101.0, 1]], transaction_side="BUY", quantity=5,
        )
        self.assertEqual(result["status"], "INSUFFICIENT_DEPTH")
        self.assertEqual(result["filled_quantity"], 3.0)
        self.assertEqual(result["unfilled_quantity"], 2.0)
        self.assertNotIn("estimated_vwap", result)

    def test_invalid_levels_are_excluded_and_counted(self):
        result = estimate_book_execution(
            [[100.0, 2], [0.0, 10], ["bad", 3], [101.0, -1]],
            transaction_side="BUY", quantity=1,
        )
        self.assertEqual(result["status"], "ESTIMATED")
        self.assertEqual(result["rejected_level_count"], 3)

    def test_crossed_or_invalid_bbo_fails_closed(self):
        result = estimate_book_execution(
            [[100.0, 10]], transaction_side="BUY", quantity=1,
            best_bid=101.0, best_ask=100.0,
        )
        self.assertEqual(result["status"], "INVALID_BOOK")
        self.assertEqual(result["reason"], "BBO_CROSSED_OR_INVALID")

    def test_invalid_side_and_quantity_are_rejected(self):
        self.assertEqual(
            estimate_book_execution([], transaction_side="HOLD", quantity=1)["status"],
            "INVALID_INPUT",
        )
        self.assertEqual(
            estimate_book_execution([], transaction_side="BUY", quantity=0)["reason"],
            "QUANTITY_INVALID",
        )


if __name__ == "__main__":
    unittest.main()
