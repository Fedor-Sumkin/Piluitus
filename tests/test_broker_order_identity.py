from __future__ import annotations

import unittest

from execution.broker_order_identity import attach_broker_order_identity


class BrokerOrderIdentityTests(unittest.TestCase):
    def test_entry_identity_is_explicit_and_versioned(self):
        result = attach_broker_order_identity(
            {"id": "T1"}, leg="ENTRY", order_id="ORDER-1", client_id="CLIENT-1"
        )
        self.assertEqual(result["broker_identity_version"], 1)
        self.assertEqual(result["entry_broker_order_id"], "ORDER-1")
        self.assertEqual(result["entry_broker_client_id"], "CLIENT-1")

    def test_paper_identity_does_not_promote_synthetic_trade_id(self):
        result = attach_broker_order_identity(
            {"id": "PAPER_123"}, leg="ENTRY", order_id=None, client_id=None
        )
        self.assertIsNone(result["entry_broker_order_id"])
        self.assertNotEqual(result.get("entry_broker_order_id"), result["id"])

    def test_exit_order_ids_accumulate_idempotently_for_partial_close_orders(self):
        trade = {"entry_broker_order_id": "ENTRY-1"}
        trade = attach_broker_order_identity(trade, leg="EXIT", order_id="EXIT-1")
        trade = attach_broker_order_identity(trade, leg="EXIT", order_id="EXIT-1")
        trade = attach_broker_order_identity(trade, leg="EXIT", order_id="EXIT-2")
        self.assertEqual(trade["exit_broker_order_ids"], ["EXIT-1", "EXIT-2"])
        self.assertIsNone(trade["exit_broker_order_id"])

    def test_order_id_cannot_be_reused_across_entry_and_exit(self):
        trade = attach_broker_order_identity(
            {"id": "T1"}, leg="ENTRY", order_id="SAME-ID"
        )
        with self.assertRaisesRegex(ValueError, "both ENTRY and EXIT"):
            attach_broker_order_identity(trade, leg="EXIT", order_id="SAME-ID")

    def test_conflicting_entry_order_id_is_rejected(self):
        trade = attach_broker_order_identity(
            {"id": "T1"}, leg="ENTRY", order_id="ENTRY-1"
        )
        with self.assertRaisesRegex(ValueError, "conflicting ENTRY"):
            attach_broker_order_identity(trade, leg="ENTRY", order_id="ENTRY-2")

    def test_blank_or_unknown_identity_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "non-empty"):
            attach_broker_order_identity({}, leg="ENTRY", order_id="  ")
        with self.assertRaisesRegex(ValueError, "ENTRY or EXIT"):
            attach_broker_order_identity({}, leg="CLOSE", order_id="X")


if __name__ == "__main__":
    unittest.main()
