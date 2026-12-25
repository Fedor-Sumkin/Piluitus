from __future__ import annotations

import ast
from pathlib import Path
import unittest

from exchange.finam_subscription_policy import (
    build_finam_subscription_targets,
    retain_finam_subscriptions,
)


class FinamSubscriptionPolicyTests(unittest.TestCase):
class FinamSubscriptionPolicyTests(unittest.TestCase):
    def test_stream_rotation_diagnostics_define_both_protected_cohorts(self):
        source = (
            Path(__file__).resolve().parents[1]
            / "exchange"
            / "finam_market_stream.py"
        )
        tree = ast.parse(source.read_text(encoding="utf-8"))
        assigned_names = {
            node.id
            for node in ast.walk(tree)
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)
        }
        loaded_names = {
            node.id
            for node in ast.walk(tree)
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)
        }

        self.assertIn("protected", assigned_names)
        self.assertIn("protected", loaded_names)
        self.assertIn("protected_trade", assigned_names)
        self.assertIn("protected_trade", loaded_names)

    def test_active_rotation_excludes_reserve_but_keeps_open_positions(self):
        active, positions, order_book, trades = build_finam_subscription_targets(
            ["SBER", "GAZP", "LKOH", "ROSN"],
            ["YNDX", "SBER@MISX", "YNDX"],
            order_book_limit=3,
            trade_subscription_top_n=2,
        )

        self.assertEqual(active, ["SBER@MISX", "GAZP@MISX", "LKOH@MISX"])
        self.assertEqual(positions, {"YNDX@MISX", "SBER@MISX"})
        self.assertEqual(order_book, {"SBER@MISX", "GAZP@MISX", "LKOH@MISX", "YNDX@MISX"})
        self.assertEqual(trades, {"SBER@MISX", "GAZP@MISX", "YNDX@MISX"})
        self.assertNotIn("ROSN@MISX", order_book)
        self.assertNotIn("ROSN@MISX", trades)

    def test_temporary_coverage_dip_keeps_the_preserved_active_cohort(self):
        # The screener deliberately retains selected_tickers while its ranking is empty.
        active, _, order_book, trades = build_finam_subscription_targets(
            ["SBER", "GAZP"], [], order_book_limit=8, trade_subscription_top_n=8
        )
        self.assertEqual(active, ["SBER@MISX", "GAZP@MISX"])
        self.assertEqual(order_book, {"SBER@MISX", "GAZP@MISX"})
        self.assertEqual(trades, {"SBER@MISX", "GAZP@MISX"})

    def test_rotation_retains_only_newest_obsolete_symbols_within_overbook_cap(self):
        subscribed = {"OLD1@MISX", "OLD2@MISX", "OLD3@MISX"}
        desired = {"NEW1@MISX"}
        since = {"OLD1@MISX": 10.0, "OLD2@MISX": 20.0, "OLD3@MISX": 30.0}
        effective = retain_finam_subscriptions(
            subscribed, desired, since, now=35.0, min_hold_sec=60.0, max_overbook=2
        )
        self.assertEqual(effective, {"NEW1@MISX", "OLD2@MISX", "OLD3@MISX"})

    def test_retained_overlap_is_reported_as_protected_subscriptions(self):
        subscribed = {"OLD1@MISX", "OLD2@MISX"}
        desired = {"NEW@MISX"}
        since = {"OLD1@MISX": 10.0, "OLD2@MISX": 20.0}

        effective = retain_finam_subscriptions(
            subscribed, desired, since, now=35.0, min_hold_sec=60.0, max_overbook=1
        )

        protected = effective - desired
        self.assertEqual(effective, {"NEW@MISX", "OLD2@MISX"})
        self.assertEqual(protected, {"OLD2@MISX"})
        self.assertLessEqual(len(protected), 1)

    def test_expired_subscriptions_are_removed_after_minimum_hold(self):
        effective = retain_finam_subscriptions(
            {"OLD@MISX"}, {"NEW@MISX"}, {"OLD@MISX": 10.0},
            now=70.0, min_hold_sec=60.0, max_overbook=5
        )
        self.assertEqual(effective, {"NEW@MISX"})

    def test_open_position_is_not_dropped_when_it_leaves_active(self):
        _, positions, desired, trade_desired = build_finam_subscription_targets(
            ["SBER"], ["LKOH"], order_book_limit=1, trade_subscription_top_n=1
        )
        self.assertIn("LKOH@MISX", positions)
        self.assertIn("LKOH@MISX", desired)
        self.assertIn("LKOH@MISX", trade_desired)


if __name__ == "__main__":
    unittest.main()
