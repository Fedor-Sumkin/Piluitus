"""Cross-component regression tests for screener tiers and Finam subscriptions."""
from __future__ import annotations

import unittest

from screener_funnel import HFTMemoryScreener
from exchange.finam_subscription_policy import (
    build_finam_subscription_targets,
    retain_finam_subscriptions,
)


class FinamFunnelIntegrationTests(unittest.TestCase):
    def _ready_screener(self) -> HFTMemoryScreener:
        screener = HFTMemoryScreener(top_n=3)
        universe = ["SBER", "GAZP", "LKOH", "ROSN", "NVTK", "TATN", "YNDX", "GMKN"]
        screener.set_universe(universe)
        screener.selection_ready = True
        screener.eligible_count = len(universe)
        screener.selected_tickers = universe[:3]
        screener._ranking = {
            ticker: {"score": float(100 - index), "rank": index + 1}
            for index, ticker in enumerate(universe)
        }
        return screener

    def test_screener_active_cohort_drives_finam_targets_with_position_protection(self):
        screener = self._ready_screener()
        status = screener.get_status()

        active, positions, order_book, trades = build_finam_subscription_targets(
            status["selected_tickers"],
            ["YNDX", "SBER@MISX"],
            order_book_limit=3,
            trade_subscription_top_n=2,
        )

        self.assertEqual(active, ["SBER@MISX", "GAZP@MISX", "LKOH@MISX"])
        self.assertEqual(status["universe_count"], 8)
        self.assertEqual(status["qualified_count"], 8)
        self.assertEqual(status["active_count"], 3)
        self.assertEqual(status["reserve_count"], 5)
        self.assertEqual(positions, {"YNDX@MISX", "SBER@MISX"})
        self.assertEqual(
            order_book,
            {"SBER@MISX", "GAZP@MISX", "LKOH@MISX", "YNDX@MISX"},
        )
        self.assertEqual(trades, {"SBER@MISX", "GAZP@MISX", "YNDX@MISX"})

        reserve_symbols = {f"{ticker}@MISX" for ticker in status["reserve_tickers"]}
        unprotected_reserve_symbols = reserve_symbols - positions
        self.assertTrue(reserve_symbols)
        # Reserve symbols are excluded unless an open position explicitly protects them.
        self.assertEqual(reserve_symbols & positions, {"YNDX@MISX"})
        self.assertTrue(unprotected_reserve_symbols.isdisjoint(order_book))
        self.assertTrue(unprotected_reserve_symbols.isdisjoint(trades))
        self.assertTrue((reserve_symbols & positions).issubset(order_book))
        self.assertTrue((reserve_symbols & positions).issubset(trades))

    def test_active_rotation_bounds_overlap_and_keeps_open_position_in_both_streams(self):
        previous_active = {"A@MISX", "B@MISX", "C@MISX"}
        position = "POSITION@MISX"
        subscribed_order_book = previous_active | {position}
        subscribed_trades = previous_active | {position}
        since = {
            "A@MISX": 80.0,
            "B@MISX": 90.0,
            "C@MISX": 95.0,
            position: 70.0,
        }

        _, positions, desired_order_book, desired_trades = build_finam_subscription_targets(
            ["D", "E", "F"],
            ["POSITION"],
            order_book_limit=3,
            trade_subscription_top_n=2,
        )
        effective_order_book = retain_finam_subscriptions(
            subscribed_order_book,
            desired_order_book,
            since,
            now=100.0,
            min_hold_sec=60.0,
            max_overbook=1,
        )
        effective_trades = retain_finam_subscriptions(
            subscribed_trades,
            desired_trades,
            since,
            now=100.0,
            min_hold_sec=60.0,
            max_overbook=1,
        )

        self.assertEqual(positions, {position})
        self.assertIn(position, effective_order_book)
        self.assertIn(position, effective_trades)
        self.assertEqual(effective_order_book - desired_order_book, {"C@MISX"})
        self.assertEqual(effective_trades - desired_trades, {"C@MISX"})
        self.assertLessEqual(len(effective_order_book - desired_order_book), 1)
        self.assertLessEqual(len(effective_trades - desired_trades), 1)
        self.assertTrue({"D@MISX", "E@MISX", "F@MISX"}.issubset(effective_order_book))
        self.assertTrue({"D@MISX", "E@MISX"}.issubset(effective_trades))


if __name__ == "__main__":
    unittest.main()
