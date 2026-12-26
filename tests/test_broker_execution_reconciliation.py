from __future__ import annotations

import unittest

from execution.broker_execution_reconciliation import (
    normalize_broker_execution_report,
    reconcile_broker_executions,
)


def broker_row(execution_id, order_id, leg, side, quantity, price, commission):
    return {
        "execution_id": execution_id, "order_id": order_id, "ticker": "SBER",
        "leg": leg, "side": side, "quantity_shares": quantity,
        "price": price, "commission_rub": commission,
    }


def closed_trade(**overrides):
    trade = {
        "id": "PAPER_1", "ticker": "SBER", "side": "BUY", "status": "CLOSED",
        "volume": 10, "entry_price": 100.0, "exit_price": 101.0,
        "total_commission_rub": 2.01,
        "entry_broker_order_id": "BR-ENTRY-1",
        "exit_broker_order_ids": ["BR-EXIT-1", "BR-EXIT-2"],
    }
    trade.update(overrides)
    return trade


class BrokerExecutionReconciliationTests(unittest.TestCase):
    def report(self):
        return normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
            broker_row("X1", "BR-EXIT-1", "EXIT", "SELL", 4, 101.0, 0.404),
            broker_row("X2", "BR-EXIT-2", "EXIT", "SELL", 6, 101.0, 0.606),
        ])

    def test_normalizes_and_deduplicates_identical_execution_rows(self):
        row = broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0)
        result = normalize_broker_execution_report([row, dict(row)])
        self.assertEqual(result["accepted_count"], 1)
        self.assertEqual(result["duplicate_count"], 1)
        self.assertEqual(result["status"], "NORMALIZED")

    def test_conflicting_execution_id_is_rejected_not_silently_overwritten(self):
        first = broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0)
        second = broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.1, 1.0)
        result = normalize_broker_execution_report([first, second])
        self.assertEqual(result["accepted_count"], 0)
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertEqual(result["rejected"][0]["reason"], "EXECUTION_ID_CONFLICT")

    def test_exact_order_ids_reconcile_partial_exit_fills_and_commissions(self):
        result = reconcile_broker_executions([closed_trade()], self.report())
        self.assertEqual(result["status"], "VERIFIED")
        self.assertEqual(result["matched_trades"], 1)
        row = result["trades"][0]
        self.assertEqual(row["exit_execution_count"], 2)
        self.assertAlmostEqual(row["broker_commission_rub"], 2.01)

    def test_ticker_match_without_broker_order_ids_is_not_inferred(self):
        result = reconcile_broker_executions(
            [closed_trade(entry_broker_order_id=None, exit_broker_order_ids=[])],
            self.report(),
        )
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn("ENTRY_BROKER_ORDER_ID_MISSING", result["trades"][0]["reasons"])
        self.assertEqual(result["matched_trades"], 0)

    def test_missing_journal_price_and_commission_references_prevent_verified_status(self):
        trade = closed_trade()
        trade.pop("entry_price")
        trade.pop("exit_price")
        trade.pop("total_commission_rub")
        result = reconcile_broker_executions([trade], self.report())
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        reasons = result["trades"][0]["reasons"]
        self.assertIn("ENTRY_PRICE_REFERENCE_MISSING", reasons)
        self.assertIn("EXIT_PRICE_REFERENCE_MISSING", reasons)
        self.assertIn("COMMISSION_REFERENCE_MISSING", reasons)

    def test_normalizer_rejects_non_iterable_report_payloads(self):
        for payload in (None, "not-a-report", {"execution_id": "E1"}, 42):
            result = normalize_broker_execution_report(payload)
            self.assertEqual(result["status"], "REVIEW_REQUIRED")
            self.assertEqual(result["rejected"][0]["reason"], "REPORT_ROWS_NOT_ITERABLE")

    def test_reconciliation_rejects_duplicate_execution_ids_in_untrusted_normalized_report(self):
        row = broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0)
        result = reconcile_broker_executions(
            [closed_trade()], {"executions": [row, dict(row)]}
        )
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn("BROKER_EXECUTION_ID_DUPLICATED", result["reasons"])

    def test_reconciliation_rejects_malformed_normalized_execution_rows(self):
        row = broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0)
        row["commission_rub"] = float("nan")
        result = reconcile_broker_executions(
            [closed_trade()], {"executions": [row]}
        )
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn("BROKER_EXECUTION_ROW_INVALID", result["reasons"])

    def test_reconciliation_rejects_inconsistent_report_counts(self):
        report = self.report()
        report["accepted_count"] += 1
        result = reconcile_broker_executions([closed_trade()], report)
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn("BROKER_REPORT_ACCEPTED_COUNT_MISMATCH", result["reasons"])

    def test_reconciliation_rejects_invalid_trade_journal_container(self):
        result = reconcile_broker_executions(None, self.report())
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn("TRADE_JOURNAL_NOT_ITERABLE", result["reasons"])

    def test_open_trade_without_exit_does_not_require_exit_price_reference(self):
        trade = {
            "id": "LIVE_OPEN_NO_EXIT_PRICE", "ticker": "SBER", "side": "BUY",
            "status": "OPEN", "volume": 10, "original_volume": 10,
            "entry_price": 100.0, "entry_commission_rub": 1.0,
            "entry_broker_order_id": "BR-ENTRY-1",
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
        ])
        result = reconcile_broker_executions([trade], report)
        self.assertEqual(result["status"], "VERIFIED")

    def test_realized_gross_pnl_is_reconciled_from_broker_vwaps(self):
        trade = {
            "id": "LIVE_PARTIAL_PNL", "ticker": "SBER", "side": "BUY", "status": "OPEN",
            "volume": 6, "original_volume": 10, "entry_price": 100.0,
            "entry_commission_rub": 0.6, "realized_entry_commission_rub": 0.4,
            "realized_exit_quantity_shares": 4, "realized_exit_notional_rub": 404.0,
            "realized_exit_commission_rub": 0.404, "realized_gross_pnl_rub": 4.0,
            "entry_broker_order_id": "BR-ENTRY-1",
            "exit_broker_order_ids": ["BR-EXIT-1"],
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
            broker_row("X1", "BR-EXIT-1", "EXIT", "SELL", 4, 101.0, 0.404),
        ])
        result = reconcile_broker_executions([trade], report)
        row = result["trades"][0]
        self.assertEqual(row["status"], "VERIFIED")
        self.assertAlmostEqual(row["broker_realized_gross_pnl_rub"], 4.0)
        self.assertAlmostEqual(row["comparisons"]["realized_gross_pnl_delta_rub"], 0.0)

    def test_realized_gross_pnl_mismatch_requires_review(self):
        trade = {
            "id": "LIVE_PARTIAL_PNL_BAD", "ticker": "SBER", "side": "BUY", "status": "OPEN",
            "volume": 6, "original_volume": 10, "entry_price": 100.0,
            "entry_commission_rub": 0.6, "realized_entry_commission_rub": 0.4,
            "realized_exit_quantity_shares": 4, "realized_exit_notional_rub": 404.0,
            "realized_exit_commission_rub": 0.404, "realized_gross_pnl_rub": 5.0,
            "entry_broker_order_id": "BR-ENTRY-1",
            "exit_broker_order_ids": ["BR-EXIT-1"],
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
            broker_row("X1", "BR-EXIT-1", "EXIT", "SELL", 4, 101.0, 0.404),
        ])
        result = reconcile_broker_executions([trade], report)
        row = result["trades"][0]
        self.assertEqual(row["status"], "REVIEW_REQUIRED")
        self.assertIn("BROKER_REALIZED_GROSS_PNL_MISMATCH", row["reasons"])
        self.assertAlmostEqual(row["comparisons"]["realized_gross_pnl_delta_rub"], -1.0)

    def test_commission_mismatch_is_reported(self):
        result = reconcile_broker_executions(
            [closed_trade(total_commission_rub=1.0)], self.report()
        )
        self.assertIn("BROKER_COMMISSION_MISMATCH", result["trades"][0]["reasons"])

    def test_commission_reference_requires_both_legs_when_total_is_absent(self):
        trade = closed_trade()
        trade.pop("total_commission_rub")
        trade.pop("exit_commission_rub", None)
        trade.pop("realized_exit_commission_rub", None)
        trade["entry_commission_rub"] = 2.01
        result = reconcile_broker_executions([trade], self.report())
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn("COMMISSION_REFERENCE_MISSING", result["trades"][0]["reasons"])

    def test_malformed_commission_component_is_not_treated_as_zero(self):
        trade = closed_trade(entry_commission_rub="not-a-fee")
        trade.pop("total_commission_rub")
        trade["exit_commission_rub"] = 1.01
        result = reconcile_broker_executions([trade], self.report())
        self.assertIn("ENTRY_COMMISSION_REFERENCE_INVALID", result["trades"][0]["reasons"])
        self.assertIn("COMMISSION_REFERENCE_MISSING", result["trades"][0]["reasons"])

    def test_invalid_reconciliation_tolerances_fail_closed(self):
        result = reconcile_broker_executions(
            [closed_trade()], self.report(), commission_tolerance_rub=float("nan")
        )
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertEqual(result["reasons"], ["RECONCILIATION_TOLERANCE_INVALID"])

    def test_report_with_rejected_rows_cannot_be_fully_verified(self):
        report = self.report()
        report["rejected_count"] = 1
        result = reconcile_broker_executions([closed_trade()], report)
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn("BROKER_REPORT_CONTAINS_REJECTED_ROWS", result["reasons"])

    def test_wrong_execution_side_is_an_identity_mismatch(self):
        rows = self.report()["executions"]
        rows[0] = dict(rows[0], side="SELL")
        result = reconcile_broker_executions([closed_trade()], {"executions": rows})
        self.assertIn(
            "ENTRY_BROKER_REPORT_IDENTITY_MISMATCH",
            result["trades"][0]["reasons"],
        )

    def test_unmatched_report_orders_remain_visible(self):
        rows = self.report()["executions"] + [
            broker_row("E2", "UNLINKED-ORDER", "ENTRY", "BUY", 1, 100.0, 0.1)
        ]
        result = reconcile_broker_executions(
            [closed_trade()], {"executions": rows}
        )
        self.assertEqual(result["unmatched_report_orders"], 1)
        self.assertEqual(result["unmatched_order_ids"], ["UNLINKED-ORDER"])

    def test_broker_order_id_reused_by_multiple_trades_requires_review(self):
        first = closed_trade()
        second = closed_trade(
            id="LIVE_2",
            entry_broker_order_id="BR-ENTRY-1",
            exit_broker_order_ids=["BR-EXIT-OTHER"],
        )
        result = reconcile_broker_executions([first, second], self.report())
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertEqual(result["reused_broker_order_ids"], ["BR-ENTRY-1"])
        for row in result["trades"]:
            self.assertIn("BROKER_ORDER_ID_REUSED", row["reasons"])

    def test_open_trade_reconciles_entry_without_inventing_exit_requirement(self):
        trade = {
            "id": "LIVE_OPEN", "ticker": "SBER", "side": "BUY", "status": "OPEN",
            "volume": 10, "original_volume": 10, "entry_price": 100.0,
            "entry_commission_rub": 1.0, "entry_broker_order_id": "BR-ENTRY-1",
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
        ])
        result = reconcile_broker_executions([trade], report)
        self.assertEqual(result["status"], "VERIFIED")
        self.assertEqual(result["trades"][0]["expected_realized_exit_quantity_shares"], 0.0)
        self.assertEqual(result["trades"][0]["broker_exit_quantity_shares"], 0.0)

    def test_partially_exited_open_trade_checks_cumulative_exit_quantity_and_fees(self):
        trade = {
            "id": "LIVE_PARTIAL", "ticker": "SBER", "side": "BUY", "status": "OPEN",
            "volume": 6, "original_volume": 10, "entry_price": 100.0,
            "entry_commission_rub": 0.6, "realized_entry_commission_rub": 0.4,
            "realized_exit_quantity_shares": 4, "realized_exit_notional_rub": 404.0,
            "realized_exit_commission_rub": 0.404,
            "entry_broker_order_id": "BR-ENTRY-1",
            "exit_broker_order_ids": ["BR-EXIT-1"],
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
            broker_row("X1", "BR-EXIT-1", "EXIT", "SELL", 4, 101.0, 0.404),
        ])
        result = reconcile_broker_executions([trade], report)
        self.assertEqual(result["status"], "VERIFIED")
        row = result["trades"][0]
        self.assertEqual(row["journal_state"], "OPEN")
        self.assertEqual(row["expected_entry_quantity_shares"], 10.0)
        self.assertEqual(row["expected_realized_exit_quantity_shares"], 4.0)

    def test_partial_exit_quantity_mismatch_is_not_hidden_by_remaining_volume(self):
        trade = {
            "id": "LIVE_PARTIAL", "ticker": "SBER", "side": "BUY", "status": "OPEN",
            "volume": 6, "original_volume": 10, "entry_price": 100.0,
            "entry_commission_rub": 0.6, "realized_entry_commission_rub": 0.4,
            "realized_exit_quantity_shares": 4, "realized_exit_notional_rub": 404.0,
            "realized_exit_commission_rub": 0.404,
            "entry_broker_order_id": "BR-ENTRY-1",
            "exit_broker_order_ids": ["BR-EXIT-1"],
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
            broker_row("X1", "BR-EXIT-1", "EXIT", "SELL", 3, 101.0, 0.303),
        ])
        result = reconcile_broker_executions([trade], report)
        self.assertIn(
            "EXIT_QUANTITY_DELTA_SHARES_MISMATCH",
            result["trades"][0]["reasons"],
        )


    def test_open_trade_derives_realized_exit_quantity_from_remaining_volume(self):
        trade = {
            "id": "LIVE_PARTIAL_LEGACY", "ticker": "SBER", "side": "BUY", "status": "OPEN",
            "volume": 6, "original_volume": 10, "entry_price": 100.0,
            "entry_commission_rub": 0.6, "realized_entry_commission_rub": 0.4,
            "realized_exit_notional_rub": 404.0, "realized_exit_commission_rub": 0.404,
            "entry_broker_order_id": "BR-ENTRY-1",
            "exit_broker_order_ids": ["BR-EXIT-1"],
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
            broker_row("X1", "BR-EXIT-1", "EXIT", "SELL", 4, 101.0, 0.404),
        ])
        result = reconcile_broker_executions([trade], report)
        self.assertEqual(result["status"], "VERIFIED")
        self.assertEqual(result["trades"][0]["expected_realized_exit_quantity_shares"], 4.0)

    def test_legacy_open_trade_without_original_volume_or_exit_quantity_requires_review(self):
        trade = {
            "id": "LIVE_LEGACY_UNKNOWN_SIZE", "ticker": "SBER", "side": "BUY",
            "status": "OPEN", "volume": 6, "entry_price": 100.0,
            "entry_broker_order_id": "BR-ENTRY-1",
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
        ])
        result = reconcile_broker_executions([trade], report)
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn("TRADE_ENTRY_QUANTITY_MISSING", result["trades"][0]["reasons"])
        self.assertIn("TRADE_EXIT_QUANTITY_MISSING", result["trades"][0]["reasons"])

    def test_open_trade_rejects_inconsistent_remaining_and_realized_exit_quantities(self):
        trade = {
            "id": "LIVE_BAD_GEOMETRY", "ticker": "SBER", "side": "BUY",
            "status": "OPEN", "volume": 6, "original_volume": 10,
            "realized_exit_quantity_shares": 3, "entry_price": 100.0,
            "entry_broker_order_id": "BR-ENTRY-1",
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
        ])
        result = reconcile_broker_executions([trade], report)
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn(
            "OPEN_TRADE_EXIT_QUANTITY_GEOMETRY_MISMATCH",
            result["trades"][0]["reasons"],
        )

    def test_open_trade_with_exit_order_but_no_fill_requires_review(self):
        trade = {
            "id": "LIVE_PENDING", "ticker": "SBER", "side": "BUY", "status": "OPEN",
            "volume": 10, "original_volume": 10, "entry_price": 100.0,
            "entry_commission_rub": 1.0, "entry_broker_order_id": "BR-ENTRY-1",
            "exit_broker_order_ids": ["BR-EXIT-PENDING"],
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
        ])
        result = reconcile_broker_executions([trade], report)
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertIn(
            "UNFILLED_OR_PENDING_EXIT_ORDER_REQUIRES_REVIEW",
            result["trades"][0]["reasons"],
        )



    def test_partial_realized_net_pnl_uses_allocated_entry_fee_and_broker_exit_fee(self):
        trade = {
            "id": "LIVE_PARTIAL_NET", "ticker": "SBER", "side": "BUY", "status": "OPEN",
            "volume": 6, "original_volume": 10, "entry_price": 100.0,
            "entry_commission_rub": 0.6, "realized_entry_commission_rub": 0.4,
            "realized_exit_quantity_shares": 4, "realized_exit_notional_rub": 404.0,
            "realized_exit_commission_rub": 0.404, "realized_gross_pnl_rub": 4.0,
            "realized_net_pnl_rub": 3.196,
            "entry_broker_order_id": "BR-ENTRY-1",
            "exit_broker_order_ids": ["BR-EXIT-1"],
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
            broker_row("X1", "BR-EXIT-1", "EXIT", "SELL", 4, 101.0, 0.404),
        ])
        result = reconcile_broker_executions([trade], report)
        row = result["trades"][0]
        self.assertEqual(row["status"], "VERIFIED")
        self.assertAlmostEqual(row["broker_realized_net_pnl_rub"], 3.196)
        self.assertAlmostEqual(row["comparisons"]["realized_net_pnl_delta_rub"], 0.0)

    def test_partial_realized_net_pnl_mismatch_requires_review(self):
        trade = {
            "id": "LIVE_PARTIAL_NET_BAD", "ticker": "SBER", "side": "BUY", "status": "OPEN",
            "volume": 6, "original_volume": 10, "entry_price": 100.0,
            "entry_commission_rub": 0.6, "realized_entry_commission_rub": 0.4,
            "realized_exit_quantity_shares": 4, "realized_exit_notional_rub": 404.0,
            "realized_exit_commission_rub": 0.404, "realized_gross_pnl_rub": 4.0,
            "realized_net_pnl_rub": 3.5,
            "entry_broker_order_id": "BR-ENTRY-1",
            "exit_broker_order_ids": ["BR-EXIT-1"],
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
            broker_row("X1", "BR-EXIT-1", "EXIT", "SELL", 4, 101.0, 0.404),
        ])
        result = reconcile_broker_executions([trade], report)
        row = result["trades"][0]
        self.assertEqual(row["status"], "REVIEW_REQUIRED")
        self.assertIn("BROKER_REALIZED_NET_PNL_MISMATCH", row["reasons"])
        self.assertAlmostEqual(row["comparisons"]["realized_net_pnl_delta_rub"], -0.304)

    def test_open_net_pnl_audit_does_not_subtract_unrealized_entry_fee_allocation(self):
        trade = {
            "id": "LIVE_PARTIAL_NET_ALLOCATION", "ticker": "SBER", "side": "BUY",
            "status": "OPEN", "volume": 6, "original_volume": 10,
            "entry_price": 100.0, "entry_commission_rub": 0.6,
            "realized_entry_commission_rub": 0.4,
            "realized_exit_quantity_shares": 4, "realized_exit_notional_rub": 404.0,
            "realized_exit_commission_rub": 0.404, "realized_gross_pnl_rub": 4.0,
            "realized_net_pnl_rub": 3.196,
            "entry_broker_order_id": "BR-ENTRY-1",
            "exit_broker_order_ids": ["BR-EXIT-1"],
        }
        report = normalize_broker_execution_report([
            broker_row("E1", "BR-ENTRY-1", "ENTRY", "BUY", 10, 100.0, 1.0),
            broker_row("X1", "BR-EXIT-1", "EXIT", "SELL", 4, 101.0, 0.404),
        ])
        result = reconcile_broker_executions([trade], report)
        self.assertEqual(result["status"], "VERIFIED")
        self.assertAlmostEqual(result["trades"][0]["broker_realized_net_pnl_rub"], 3.196)

if __name__ == "__main__":
    unittest.main()
