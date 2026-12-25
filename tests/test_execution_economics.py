from __future__ import annotations

import math
import unittest

from execution.economics import (
    apply_adverse_slippage,
    calculate_paper_round_trip_pnl,
    calculate_stop_risk_with_costs,
)


class SharedExecutionEconomicsTests(unittest.TestCase):
    def test_round_trip_pnl_charges_entry_and_exit_commission(self) -> None:
        gross, exit_fee, total_fee, net = calculate_paper_round_trip_pnl(
            100.0, 101.0, 10, "BUY", 0.1, 1.0
        )
        self.assertAlmostEqual(gross, 10.0)
        self.assertAlmostEqual(exit_fee, 1.01)
        self.assertAlmostEqual(total_fee, 2.01)
        self.assertAlmostEqual(net, 7.99)

    def test_short_round_trip_pnl_uses_inverse_price_direction(self) -> None:
        gross, _exit_fee, _total_fee, net = calculate_paper_round_trip_pnl(
            100.0, 99.0, 10, "SELL", 0.1, 1.0
        )
        self.assertAlmostEqual(gross, 10.0)
        self.assertAlmostEqual(net, 8.01)

    def test_slippage_is_adverse_for_both_transaction_sides(self) -> None:
        self.assertAlmostEqual(apply_adverse_slippage(100.0, "BUY", 10), 100.1)
        self.assertAlmostEqual(apply_adverse_slippage(100.0, "SELL", 10), 99.9)
        self.assertEqual(apply_adverse_slippage(100.0, "BUY", 10, enabled=False), 100.0)

    def test_invalid_slippage_side_is_rejected_when_enabled(self) -> None:
        with self.assertRaises(ValueError):
            apply_adverse_slippage(100.0, "UNKNOWN", 10)

    def test_paper_stop_risk_includes_two_commission_sides_and_exit_slippage(self) -> None:
        result = calculate_stop_risk_with_costs(
            entry_price=100.0,
            stop_price=99.0,
            quantity=10,
            side="BUY",
            paper_mode=True,
            commission_pct_per_side=0.1,
            slippage_bps=10,
        )
        expected_exit = 99.0 * 0.999
        expected = (100.0 - expected_exit) * 10 + (100.0 * 10 * 0.001) + (expected_exit * 10 * 0.001)
        self.assertAlmostEqual(result, expected)

    def test_live_stop_risk_does_not_apply_paper_cost_settings(self) -> None:
        result = calculate_stop_risk_with_costs(
            entry_price=100.0,
            stop_price=99.0,
            quantity=10,
            side="BUY",
            paper_mode=False,
            commission_pct_per_side=1.0,
            slippage_bps=100.0,
        )
        self.assertEqual(result, 10.0)

    def test_invalid_stop_geometry_fails_closed(self) -> None:
        result = calculate_stop_risk_with_costs(
            entry_price=100.0,
            stop_price=101.0,
            quantity=10,
            side="BUY",
            paper_mode=True,
            commission_pct_per_side=0.1,
        )
        self.assertTrue(math.isinf(result))


if __name__ == "__main__":
    unittest.main()
