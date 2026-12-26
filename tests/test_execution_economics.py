from __future__ import annotations

import math
import unittest

from execution.economics_audit import audit_closed_trade_economics, audit_partial_fill_economics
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

    def test_closed_trade_economics_reconciles_gross_fees_and_net(self) -> None:
        result = audit_closed_trade_economics({
            "status": "CLOSED", "gross_pnl": 100.0, "entry_commission_rub": 1.0,
            "exit_commission_rub": 1.1, "total_commission_rub": 2.1, "pnl": 97.9,
        })
        self.assertTrue(result["valid"])
        self.assertEqual(result["status"], "VERIFIED")

    def test_closed_trade_audits_prior_partial_fill_ledger(self) -> None:
        result = audit_closed_trade_economics({
            "status": "CLOSED", "gross_pnl": 15.0,
            "entry_commission_rub": 1.5, "exit_commission_rub": 1.5,
            "total_commission_rub": 3.0, "pnl": 12.0,
            "original_volume": 10, "exit_partial_fill_count": 1,
            "exit_partial_fills": [{
                "quantity_shares": 4, "gross_pnl_rub": 4.0,
                "allocated_entry_commission_rub": 0.4,
                "exit_commission_rub": 0.4, "net_pnl_rub": 3.2,
            }],
            "exit_partial_fill_summary": {
                "version": 1, "complete": True, "fill_count": 1,
                "quantity_shares": 4, "gross_pnl_rub": 4.0,
                "allocated_entry_commission_rub": 0.4,
                "exit_commission_rub": 0.4, "net_pnl_rub": 3.2,
            },
            "realized_gross_pnl_rub": 4.0,
            "realized_entry_commission_rub": 0.4,
            "realized_exit_commission_rub": 0.4,
            "realized_net_pnl_rub": 3.2,
        })
        self.assertTrue(result["valid"])
        self.assertEqual(
            result["partial_fill_reconciliation"]["status"], "VERIFIED"
        )

    def test_closed_trade_checks_partial_fill_detail_count_and_quantity(self) -> None:
        trade = {
            "status": "CLOSED", "gross_pnl": 15.0,
            "entry_commission_rub": 1.5, "exit_commission_rub": 1.5,
            "total_commission_rub": 3.0, "pnl": 12.0,
            "original_volume": 10, "exit_partial_fill_count": 1,
            "exit_partial_fills": [{
                "quantity_shares": 4, "gross_pnl_rub": 4.0,
                "allocated_entry_commission_rub": 0.4,
                "exit_commission_rub": 0.4, "net_pnl_rub": 3.2,
            }],
            "exit_partial_fill_summary": {
                "version": 1, "complete": True, "fill_count": 1,
                "quantity_shares": 4, "gross_pnl_rub": 4.0,
                "allocated_entry_commission_rub": 0.4,
                "exit_commission_rub": 0.4, "net_pnl_rub": 3.2,
            },
            "realized_gross_pnl_rub": 4.0,
            "realized_entry_commission_rub": 0.4,
            "realized_exit_commission_rub": 0.4,
            "realized_net_pnl_rub": 3.2,
        }
        result = audit_closed_trade_economics(trade)
        self.assertTrue(result["valid"])

        trade["exit_partial_fill_count"] = 2
        result = audit_closed_trade_economics(trade)
        self.assertFalse(result["valid"])
        self.assertIn("CLOSED_PARTIAL_FILL_COUNT_MISMATCH", result["reasons"])

    def test_closed_trade_rejects_partial_fill_detail_economics_mismatch(self) -> None:
        trade = {
            "status": "CLOSED", "gross_pnl": 15.0,
            "entry_commission_rub": 1.5, "exit_commission_rub": 1.5,
            "total_commission_rub": 3.0, "pnl": 12.0,
            "original_volume": 10, "exit_partial_fill_count": 1,
            "exit_partial_fills": [{
                "quantity_shares": 4, "gross_pnl_rub": 4.0,
                "allocated_entry_commission_rub": 0.4,
                "exit_commission_rub": 0.4, "net_pnl_rub": 3.1,
            }],
            "exit_partial_fill_summary": {
                "version": 1, "complete": True, "fill_count": 1,
                "quantity_shares": 4, "gross_pnl_rub": 4.0,
                "allocated_entry_commission_rub": 0.4,
                "exit_commission_rub": 0.4, "net_pnl_rub": 3.2,
            },
            "realized_gross_pnl_rub": 4.0,
            "realized_entry_commission_rub": 0.4,
            "realized_exit_commission_rub": 0.4,
            "realized_net_pnl_rub": 3.2,
        }
        result = audit_closed_trade_economics(trade)
        self.assertFalse(result["valid"])
        self.assertIn(
            "CLOSED_PARTIAL_FILL_DETAIL_0_NET_PNL_MISMATCH",
            result["reasons"],
        )

    def test_closed_trade_accepts_bounded_detail_window_for_long_partial_history(self) -> None:
        details = [{
            "quantity_shares": 1, "gross_pnl_rub": 1.0,
            "allocated_entry_commission_rub": 0.1,
            "exit_commission_rub": 0.1, "net_pnl_rub": 0.8,
        } for _ in range(100)]
        trade = {
            "status": "CLOSED", "gross_pnl": 150.0,
            "entry_commission_rub": 15.0, "exit_commission_rub": 15.0,
            "total_commission_rub": 30.0, "pnl": 120.0,
            "original_volume": 150, "exit_partial_fill_count": 120,
            "exit_partial_fills": details,
            "exit_partial_fill_summary": {
                "version": 1, "complete": True, "fill_count": 120,
                "quantity_shares": 120, "gross_pnl_rub": 120.0,
                "allocated_entry_commission_rub": 12.0,
                "exit_commission_rub": 12.0, "net_pnl_rub": 96.0,
            },
            "realized_gross_pnl_rub": 120.0,
            "realized_entry_commission_rub": 12.0,
            "realized_exit_commission_rub": 12.0,
            "realized_net_pnl_rub": 96.0,
        }
        result = audit_closed_trade_economics(trade)
        self.assertTrue(result["valid"])

    def test_closed_trade_requires_review_for_corrupt_partial_fill_ledger(self) -> None:
        result = audit_closed_trade_economics({
            "status": "CLOSED", "gross_pnl": 15.0,
            "entry_commission_rub": 1.5, "exit_commission_rub": 1.5,
            "total_commission_rub": 3.0, "pnl": 12.0,
            "original_volume": 10, "exit_partial_fill_count": 1,
            "exit_partial_fills": [{
                "quantity_shares": 4, "gross_pnl_rub": 4.0,
                "allocated_entry_commission_rub": 0.4,
                "exit_commission_rub": 0.4, "net_pnl_rub": 3.2,
            }],
            "exit_partial_fill_summary": {
                "version": 1, "complete": True, "fill_count": 1,
                "quantity_shares": 4, "gross_pnl_rub": 4.0,
                "allocated_entry_commission_rub": 0.4,
                "exit_commission_rub": 0.4, "net_pnl_rub": 3.1,
            },
            "realized_gross_pnl_rub": 4.0,
            "realized_entry_commission_rub": 0.4,
            "realized_exit_commission_rub": 0.4,
            "realized_net_pnl_rub": 3.2,
        })
        self.assertFalse(result["valid"])
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn(
            "PARTIAL_FILL_SUMMARY_GROSS_FEES_NET_MISMATCH",
            result["reasons"],
        )

    def test_closed_trade_economics_flags_component_mismatch(self) -> None:
        result = audit_closed_trade_economics({
            "status": "CLOSED", "gross_pnl": 100.0, "entry_commission_rub": 1.0,
            "exit_commission_rub": 1.1, "total_commission_rub": 2.0, "pnl": 98.0,
        })
        self.assertFalse(result["valid"])
        self.assertIn("CLOSED_TRADE_COMMISSION_COMPONENTS_MISMATCH", result["reasons"])

    def test_partial_fill_economics_reconciles_all_fee_components(self) -> None:
        result = audit_partial_fill_economics({
            "exit_partial_fill_summary": {
                "version": 1, "complete": True, "fill_count": 1, "quantity_shares": 10, "gross_pnl_rub": 100.0,
                "allocated_entry_commission_rub": 1.0,
                "exit_commission_rub": 1.1, "net_pnl_rub": 97.9,
            },
            "realized_gross_pnl_rub": 100.0,
            "realized_entry_commission_rub": 1.0,
            "realized_exit_commission_rub": 1.1,
            "realized_net_pnl_rub": 97.9,
        })
        self.assertTrue(result["valid"])

    def test_partial_fill_economics_flags_net_pnl_mismatch(self) -> None:
        result = audit_partial_fill_economics({
            "exit_partial_fill_summary": {
                "version": 1, "complete": True, "fill_count": 1, "quantity_shares": 10, "gross_pnl_rub": 100.0,
                "allocated_entry_commission_rub": 1.0,
                "exit_commission_rub": 1.1, "net_pnl_rub": 99.0,
            }
        })
        self.assertFalse(result["valid"])
        self.assertIn("PARTIAL_FILL_SUMMARY_GROSS_FEES_NET_MISMATCH", result["reasons"])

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


class EconomicsAuditHardeningTests(unittest.TestCase):
    def test_closed_trade_rejects_negative_commission_even_within_tolerance(self) -> None:
        result = audit_closed_trade_economics({
            "status": "CLOSED", "gross_pnl": 10.0, "entry_commission_rub": -0.01,
            "exit_commission_rub": 0.0, "total_commission_rub": -0.01, "pnl": 10.0,
        })
        self.assertFalse(result["valid"])
        self.assertIn("CLOSED_TRADE_NEGATIVE_COMMISSION", result["reasons"])

    def test_closed_trade_rejects_invalid_tolerance(self) -> None:
        for tolerance in (-0.01, float("nan"), float("inf"), True):
            result = audit_closed_trade_economics(
                {"status": "CLOSED"}, tolerance_rub=tolerance
            )
            self.assertEqual(result["status"], "REVIEW_REQUIRED")
            self.assertIn("ECONOMICS_TOLERANCE_INVALID", result["reasons"])

    def test_partial_summary_requires_valid_count_and_integer_quantity(self) -> None:
        result = audit_partial_fill_economics({
            "exit_partial_fill_summary": {
                "version": 1, "complete": True, "fill_count": 1.5,
                "quantity_shares": 10.5, "gross_pnl_rub": 10.0,
                "allocated_entry_commission_rub": 0.1,
                "exit_commission_rub": 0.1, "net_pnl_rub": 9.8,
            }
        })
        self.assertFalse(result["valid"])
        self.assertIn("PARTIAL_FILL_SUMMARY_COUNT_INVALID", result["reasons"])
        self.assertIn("PARTIAL_FILL_SUMMARY_QUANTITY_INVALID", result["reasons"])

    def test_partial_summary_does_not_ignore_invalid_recorded_reference(self) -> None:
        result = audit_partial_fill_economics({
            "exit_partial_fill_summary": {
                "version": 1, "complete": True, "fill_count": 1,
                "quantity_shares": 10, "gross_pnl_rub": 10.0,
                "allocated_entry_commission_rub": 0.1,
                "exit_commission_rub": 0.1, "net_pnl_rub": 9.8,
            },
            "realized_net_pnl_rub": "invalid",
        })
        self.assertFalse(result["valid"])
        self.assertIn(
            "PARTIAL_FILL_SUMMARY_NET_PNL_RUB_REFERENCE_INVALID", result["reasons"]
        )


if __name__ == "__main__":
    unittest.main()
