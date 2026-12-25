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
        report = self.report()
        result = reconcile_broker_executions([closed_trade()], report)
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

    def test_commission_mismatch_is_reported(self):
        trade = closed_trade(total_commission_rub=1.0)
        result = reconcile_broker_executions([trade], self.report())
        self.assertIn("BROKER_COMMISSION_MISMATCH", result["trades"][0]["reasons"])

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
        result = reconcile_broker_executions(
            [first, second],
            self.report(),
        )
        self.assertEqual(result["status"], "REVIEW_REQUIRED")
        self.assertEqual(result["reused_broker_order_ids"], ["BR-ENTRY-1"])
        for row in result["trades"]:
            self.assertIn("BROKER_ORDER_ID_REUSED_ACROSS_TRADES", row["reasons"])


if __name__ == "__main__":
    unittest.main()
